//! Connections, topics, fan-out. Sharded locks; no lock is ever held across an await.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use bytes::Bytes;
use tokio::sync::{mpsc, Notify};
use wsx_core::template::Spec;
use wsx_core::topic::TopicState;

const SHARDS: usize = 64;

/// What the connection task should do next.
#[derive(Debug)]
pub enum Out {
    Frame(Bytes),
    /// A binary stream frame, delivered as one binary WebSocket message on every codec.
    Binary(Bytes),
    Close(u16, String),
    Authed,
}

/// A record headed to a worker. Encoding is the transport's job (packed bytes or a ring slot).
#[derive(Debug)]
pub struct Outgoing {
    pub kind: u8,
    pub conn: u64,
    pub payload: Bytes,
}

impl Outgoing {
    pub fn new(kind: u8, conn: u64, payload: impl Into<Bytes>) -> Self {
        Self {
            kind,
            conn,
            payload: payload.into(),
        }
    }
}

/// A worker link as seen by connections.
pub struct Worker {
    pub id: u64,
    pub tx: mpsc::Sender<Outgoing>,
    pub conns: AtomicUsize,
}

/// Everything other tasks need to reach one client connection.
pub struct ConnCore {
    pub id: u64,
    pub worker: u64,
    tx: mpsc::Sender<Out>,
    kill_code: AtomicU16,
    kill: Notify,
    topics: Mutex<HashSet<String>>,
}

impl ConnCore {
    pub fn new(id: u64, worker: u64, tx: mpsc::Sender<Out>) -> Arc<Self> {
        Arc::new(Self {
            id,
            worker,
            tx,
            kill_code: AtomicU16::new(0),
            kill: Notify::new(),
            topics: Mutex::new(HashSet::new()),
        })
    }

    /// Queue for the client without ever blocking. A full queue means a slow consumer: drop it.
    pub fn push(&self, out: Out) {
        match self.tx.try_send(out) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => self.kill(1008),
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    pub fn kill(&self, code: u16) {
        self.kill_code.store(code, Ordering::Release);
        self.kill.notify_one();
    }

    pub fn killed(&self) -> u16 {
        self.kill_code.load(Ordering::Acquire)
    }

    pub async fn killed_signal(&self) {
        self.kill.notified().await
    }
}

/// A connection slot; released on drop.
pub struct Admission {
    reg: Arc<Registry>,
    ip: IpAddr,
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut g = self.reg.admitted.lock().unwrap();
        g.0 = g.0.saturating_sub(1);
        if let Some(n) = g.1.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                g.1.remove(&self.ip);
            }
        }
    }
}

struct Topic {
    subs: HashMap<u64, Arc<ConnCore>>,
    /// Workers that asked to be told when this topic is published to (live-query invalidation).
    listeners: HashMap<u64, Arc<Worker>>,
    state: TopicState,
}

pub struct Registry {
    conns: Vec<RwLock<HashMap<u64, Arc<ConnCore>>>>,
    topics: Vec<Mutex<HashMap<String, Topic>>>,
    workers: Mutex<Vec<Arc<Worker>>>,
    hasher: RandomState,
    replay: usize,
    max_topics: usize,
    next_conn: AtomicU64,
    next_worker: AtomicU64,
    hello: RwLock<Option<(Bytes, bool)>>, // (sys.hello frame, auth required)
    spec: RwLock<Arc<Spec>>,
    cluster: std::sync::OnceLock<Arc<crate::cluster::Cluster>>,
    admitted: Mutex<(usize, HashMap<IpAddr, usize>)>, // (total, per ip)
}

impl Registry {
    pub fn new(replay: usize, max_topics: usize) -> Arc<Self> {
        Arc::new(Self {
            conns: (0..SHARDS).map(|_| RwLock::new(HashMap::new())).collect(),
            topics: (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
            workers: Mutex::new(Vec::new()),
            hasher: RandomState::new(),
            replay,
            max_topics: (max_topics / SHARDS).max(1),
            next_conn: AtomicU64::new(1),
            next_worker: AtomicU64::new(1),
            hello: RwLock::new(None),
            spec: RwLock::new(Arc::new(Spec::default())),
            cluster: std::sync::OnceLock::new(),
            admitted: Mutex::new((0, HashMap::new())),
        })
    }

    /// Admission control: refuse the connection if a limit is hit. Dropping the guard releases the slot.
    pub fn admit(
        self: &Arc<Self>,
        ip: IpAddr,
        max_total: usize,
        max_per_ip: usize,
    ) -> Option<Admission> {
        let mut g = self.admitted.lock().unwrap();
        if g.0 >= max_total {
            return None;
        }
        let per = g.1.entry(ip).or_insert(0);
        if max_per_ip > 0 && *per >= max_per_ip {
            return None;
        }
        *per += 1;
        g.0 += 1;
        Some(Admission {
            reg: self.clone(),
            ip,
        })
    }

    fn topic_shard(&self, topic: &str) -> &Mutex<HashMap<String, Topic>> {
        &self.topics[(self.hasher.hash_one(topic) as usize) % SHARDS]
    }

    fn conn_shard(&self, id: u64) -> &RwLock<HashMap<u64, Arc<ConnCore>>> {
        &self.conns[(id as usize) % SHARDS]
    }

    pub fn new_conn_id(&self) -> u64 {
        self.next_conn.fetch_add(1, Ordering::Relaxed)
    }

    // ---- workers ----
    pub fn add_worker(&self, tx: mpsc::Sender<Outgoing>) -> Arc<Worker> {
        let w = Arc::new(Worker {
            id: self.next_worker.fetch_add(1, Ordering::Relaxed),
            tx,
            conns: AtomicUsize::new(0),
        });
        self.workers.lock().unwrap().push(w.clone());
        w
    }

    pub fn remove_worker(&self, id: u64) {
        self.workers.lock().unwrap().retain(|w| w.id != id);
    }

    /// Least-loaded live worker.
    pub fn pick_worker(&self) -> Option<Arc<Worker>> {
        self.workers
            .lock()
            .unwrap()
            .iter()
            .filter(|w| !w.tx.is_closed())
            .min_by_key(|w| w.conns.load(Ordering::Relaxed))
            .cloned()
    }

    pub fn worker_count(&self) -> usize {
        self.workers.lock().unwrap().len()
    }

    pub fn set_cluster(&self, c: Arc<crate::cluster::Cluster>) {
        let _ = self.cluster.set(c);
    }

    pub fn cluster(&self) -> Option<&Arc<crate::cluster::Cluster>> {
        self.cluster.get()
    }

    /// Publish through the cluster when there is one (the topic's home node sequences it).
    pub async fn publish_routed(
        &self,
        topic: &str,
        event: &str,
        data: &[u8],
        log: bool,
        exclude: Option<u64>,
    ) {
        match self.cluster() {
            Some(c) => c.publish(self, topic, event, data, log, exclude).await,
            None => {
                self.publish(topic, event, data, log, exclude);
            }
        }
    }

    pub fn set_hello(&self, frame: Bytes, auth_required: bool) {
        *self.hello.write().unwrap() = Some((frame, auth_required));
    }

    pub fn set_spec(&self, spec: Spec) {
        *self.spec.write().unwrap() = Arc::new(spec);
    }

    /// The wire-format rules announced by the connected worker (built-in JSON-RPC until one connects).
    pub fn spec(&self) -> Arc<Spec> {
        self.spec.read().unwrap().clone()
    }

    pub fn hello(&self) -> Option<(Bytes, bool)> {
        self.hello.read().unwrap().clone()
    }

    // ---- connections ----
    pub fn add_conn(&self, core: Arc<ConnCore>) {
        self.conn_shard(core.id)
            .write()
            .unwrap()
            .insert(core.id, core);
    }

    pub fn conn(&self, id: u64) -> Option<Arc<ConnCore>> {
        self.conn_shard(id).read().unwrap().get(&id).cloned()
    }

    /// Remove a connection and all its subscriptions.
    pub fn remove_conn(&self, id: u64) {
        let core = self.conn_shard(id).write().unwrap().remove(&id);
        if let Some(core) = core {
            let topics: Vec<String> = core.topics.lock().unwrap().drain().collect();
            for t in topics {
                self.unsub_inner(&t, id);
            }
        }
    }

    /// Close every connection pinned to `worker` (its link died).
    pub fn close_worker_conns(&self, worker: u64, code: u16) {
        for shard in &self.conns {
            for c in shard.read().unwrap().values() {
                if c.worker == worker {
                    c.kill(code);
                }
            }
        }
    }

    pub fn close_all(&self, code: u16) {
        for shard in &self.conns {
            for c in shard.read().unwrap().values() {
                c.kill(code);
            }
        }
    }

    pub fn has_topic(core: &ConnCore, topic: &str) -> bool {
        core.topics.lock().unwrap().contains(topic)
    }

    pub fn conn_count(&self) -> usize {
        self.conns.iter().map(|s| s.read().unwrap().len()).sum()
    }

    // ---- topics ----
    pub fn subscribe(&self, core: &Arc<ConnCore>, topic: &str) -> u64 {
        core.topics.lock().unwrap().insert(topic.to_owned());
        let mut shard = self.topic_shard(topic).lock().unwrap();
        let t = shard.entry(topic.to_owned()).or_insert_with(|| Topic {
            subs: HashMap::new(),
            listeners: HashMap::new(),
            state: TopicState::new(self.replay),
        });
        t.subs.insert(core.id, core.clone());
        t.state.seq()
    }

    pub fn unsubscribe(&self, core: &ConnCore, topic: &str) {
        core.topics.lock().unwrap().remove(topic);
        self.unsub_inner(topic, core.id);
    }

    fn unsub_inner(&self, topic: &str, id: u64) {
        let mut shard = self.topic_shard(topic).lock().unwrap();
        if let Some(t) = shard.get_mut(topic) {
            t.subs.remove(&id);
        }
    }

    /// A worker (not a client connection) wants a notification whenever `topic` is published to.
    pub fn listen(&self, worker: &Arc<Worker>, topic: &str) {
        let mut shard = self.topic_shard(topic).lock().unwrap();
        let t = shard.entry(topic.to_owned()).or_insert_with(|| Topic {
            subs: HashMap::new(),
            listeners: HashMap::new(),
            state: TopicState::new(self.replay),
        });
        t.listeners.insert(worker.id, worker.clone());
    }

    pub fn unlisten(&self, worker_id: u64, topic: &str) {
        if let Some(t) = self.topic_shard(topic).lock().unwrap().get_mut(topic) {
            t.listeners.remove(&worker_id);
        }
    }

    /// Forget every listener belonging to a worker that went away.
    pub fn drop_listeners(&self, worker_id: u64) {
        for shard in &self.topics {
            for t in shard.lock().unwrap().values_mut() {
                t.listeners.remove(&worker_id);
            }
        }
    }

    pub fn count(&self, topic: &str) -> u64 {
        self.topic_shard(topic)
            .lock()
            .unwrap()
            .get(topic)
            .map_or(0, |t| t.subs.len() as u64)
    }

    pub fn seq(&self, topic: &str) -> u64 {
        self.topic_shard(topic)
            .lock()
            .unwrap()
            .get(topic)
            .map_or(0, |t| t.state.seq())
    }

    fn prune_if_full(&self, shard: &mut HashMap<String, Topic>) {
        if shard.len() > self.max_topics {
            // Bound memory: forget some idle topics (no subscribers) to make room.
            let idle: Vec<String> = shard
                .iter()
                .filter(|(_, t)| t.subs.is_empty())
                .map(|(k, _)| k.clone())
                .take(16)
                .collect();
            for k in idle {
                shard.remove(&k);
            }
        }
    }

    fn topic_entry<'a>(&self, shard: &'a mut HashMap<String, Topic>, topic: &str) -> &'a mut Topic {
        shard.entry(topic.to_owned()).or_insert_with(|| Topic {
            subs: HashMap::new(),
            listeners: HashMap::new(),
            state: TopicState::new(self.replay),
        })
    }

    /// Fan a rendered frame out to local subscribers and tell listening workers.
    fn deliver(t: &Topic, topic: &str, frame: &Bytes, exclude: Option<u64>) {
        for (id, c) in &t.subs {
            if Some(*id) != exclude {
                c.push(Out::Frame(frame.clone()));
            }
        }
        if !t.listeners.is_empty() {
            let mut note = Vec::with_capacity(2 + topic.len());
            note.extend_from_slice(&(topic.len() as u16).to_ne_bytes());
            note.extend_from_slice(topic.as_bytes());
            let note = Bytes::from(note);
            for w in t.listeners.values() {
                // best effort: a full link queue means the worker is behind; it refreshes on a timer anyway
                let _ = w.tx.try_send(Outgoing::new(
                    wsx_core::record::kind::EVENT,
                    0,
                    note.clone(),
                ));
            }
        }
    }

    /// Assign a seq, encode once, fan out the same `Bytes` to every local subscriber.
    /// `data` must already be validated JSON. Returns `(seq, frame)`; seq is 0 for ephemeral events.
    pub fn publish_homed(
        &self,
        topic: &str,
        event: &str,
        data: &[u8],
        log: bool,
        exclude: Option<u64>,
    ) -> (u64, Bytes) {
        self.publish_homed_then(topic, event, data, log, exclude, |_, _| {})
    }

    /// Like [`publish_homed`], but runs `then(seq, frame)` while the topic is still locked. The cluster uses it
    /// to enqueue the broadcast in sequence order: if it ran after the lock was released, two concurrent
    /// publishes could reach a peer swapped. `then` must not block.
    pub fn publish_homed_then(
        &self,
        topic: &str,
        event: &str,
        data: &[u8],
        log: bool,
        exclude: Option<u64>,
        then: impl FnOnce(u64, &Bytes),
    ) -> (u64, Bytes) {
        let spec = self.spec();
        let mut shard = self.topic_shard(topic).lock().unwrap();
        self.prune_if_full(&mut shard);
        let t = self.topic_entry(&mut shard, topic);
        let seq = t.state.next(log);
        let frame = spec.event(topic, event, seq, data);
        t.state.record(seq, frame.clone());
        Self::deliver(t, topic, &frame, exclude);
        then(seq, &frame);
        (seq, frame)
    }

    /// Sequence, record and deliver locally. Returns the seq (0 for ephemeral events).
    pub fn publish(
        &self,
        topic: &str,
        event: &str,
        data: &[u8],
        log: bool,
        exclude: Option<u64>,
    ) -> u64 {
        self.publish_homed(topic, event, data, log, exclude).0
    }

    /// An event another node already sequenced and rendered: remember it (so `sys.resume` works here too)
    /// and deliver it to local subscribers and listeners.
    pub fn deliver_remote(
        &self,
        topic: &str,
        seq: u64,
        frame: Bytes,
        log: bool,
        exclude_local: Option<u64>,
    ) {
        let mut shard = self.topic_shard(topic).lock().unwrap();
        self.prune_if_full(&mut shard);
        let t = self.topic_entry(&mut shard, topic);
        if log {
            t.state.observe(seq, frame.clone());
        }
        Self::deliver(t, topic, &frame, exclude_local);
    }

    /// Frames to re-send for `topic` after `after`, or `None` for a gap.
    pub fn replay(&self, topic: &str, after: u64) -> Option<Vec<Bytes>> {
        match self.topic_shard(topic).lock().unwrap().get(topic) {
            Some(t) => t.state.replay(after),
            None => Some(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn(reg: &Registry, queue: usize) -> (Arc<ConnCore>, mpsc::Receiver<Out>) {
        let (tx, rx) = mpsc::channel(queue);
        let c = ConnCore::new(reg.new_conn_id(), 1, tx);
        reg.add_conn(c.clone());
        (c, rx)
    }

    fn frame(o: Out) -> serde_json::Value {
        match o {
            Out::Frame(b) => serde_json::from_slice(&b).unwrap(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn fanout_shares_one_encoding_and_sequences() {
        let reg = Registry::new(8, 100);
        let (a, mut ra) = conn(&reg, 8);
        let (b, mut rb) = conn(&reg, 8);
        reg.subscribe(&a, "t");
        reg.subscribe(&b, "t");
        assert_eq!(reg.count("t"), 2);
        assert_eq!(reg.publish("t", "e", br#"{"n":1}"#, true, None), 1);
        assert_eq!(reg.publish("t", "e", br#"{"n":2}"#, true, Some(b.id)), 2);
        assert_eq!(frame(ra.try_recv().unwrap())["seq"], 1);
        assert_eq!(frame(ra.try_recv().unwrap())["seq"], 2);
        assert_eq!(frame(rb.try_recv().unwrap())["seq"], 1);
        assert!(rb.try_recv().is_err()); // excluded from the second
        assert_eq!(reg.publish("t", "typing", b"{}", false, None), 0); // ephemeral
        assert_eq!(reg.seq("t"), 2);
    }

    #[test]
    fn slow_consumer_is_killed_not_buffered() {
        let reg = Registry::new(8, 100);
        let (a, _ra) = conn(&reg, 2);
        reg.subscribe(&a, "t");
        for _ in 0..5 {
            reg.publish("t", "e", b"1", true, None);
        }
        assert_eq!(a.killed(), 1008);
    }

    #[test]
    fn admission_limits_total_and_per_ip_and_release_on_drop() {
        let reg = Registry::new(8, 100);
        let (a, b): (IpAddr, IpAddr) = ("10.0.0.1".parse().unwrap(), "10.0.0.2".parse().unwrap());
        let g1 = reg.admit(a, 3, 2).unwrap();
        let _g2 = reg.admit(a, 3, 2).unwrap();
        assert!(reg.admit(a, 3, 2).is_none(), "per-ip limit");
        let _g3 = reg.admit(b, 3, 2).unwrap();
        assert!(reg.admit(b, 3, 2).is_none(), "total limit");
        drop(g1);
        assert!(reg.admit(b, 3, 2).is_some(), "slot released");
        assert!(reg.admit(a, 100, 0).is_some(), "0 means no per-ip limit");
    }

    #[test]
    fn listening_workers_are_notified_of_publishes_without_the_frame() {
        let reg = Registry::new(8, 100);
        let (tx, mut rx) = mpsc::channel(8);
        let w = reg.add_worker(tx);
        reg.listen(&w, "lq.rooms");
        reg.publish("lq.rooms", "changed", b"{}", false, None);
        let note = rx.try_recv().expect("notification");
        assert_eq!(note.kind, wsx_core::record::kind::EVENT);
        assert_eq!(&note.payload[2..], b"lq.rooms");
        reg.publish("other", "x", b"{}", false, None);
        assert!(rx.try_recv().is_err(), "other topics are not forwarded");
        reg.unlisten(w.id, "lq.rooms");
        reg.publish("lq.rooms", "changed", b"{}", false, None);
        assert!(rx.try_recv().is_err());
        reg.listen(&w, "lq.rooms");
        reg.drop_listeners(w.id);
        reg.publish("lq.rooms", "changed", b"{}", false, None);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn remove_conn_drops_subscriptions() {
        let reg = Registry::new(8, 100);
        let (a, _ra) = conn(&reg, 4);
        reg.subscribe(&a, "x");
        reg.subscribe(&a, "y");
        reg.remove_conn(a.id);
        assert_eq!(
            (reg.count("x"), reg.count("y"), reg.conn_count()),
            (0, 0, 0)
        );
    }

    #[test]
    fn resume_replays_or_reports_gap() {
        let reg = Registry::new(2, 100);
        for _ in 0..4 {
            reg.publish("t", "e", b"1", true, None);
        }
        assert_eq!(reg.replay("t", 2).unwrap().len(), 2);
        assert!(reg.replay("t", 1).is_none());
        assert_eq!(reg.replay("never-seen", 5).unwrap().len(), 0);
    }

    #[test]
    fn idle_topics_are_bounded() {
        let reg = Registry::new(1, 4);
        for i in 0..2000 {
            reg.publish(&format!("t{i}"), "e", b"1", true, None);
        }
        let total: usize = reg.topics.iter().map(|s| s.lock().unwrap().len()).sum();
        assert!(total < 2000, "topics should be pruned, have {total}");
    }
}
