//! Per-topic sequence numbers and bounded replay log (pure logic).

use bytes::Bytes;
use std::collections::VecDeque;

pub struct TopicState {
    seq: u64,
    log: VecDeque<(u64, Bytes)>,
    cap: usize,
}

impl TopicState {
    pub fn new(cap: usize) -> Self {
        Self {
            seq: 0,
            log: VecDeque::new(),
            cap,
        }
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Reserve the next sequence number. Ephemeral events get 0 and never create resume gaps.
    pub fn next(&mut self, log: bool) -> u64 {
        if !log {
            return 0;
        }
        self.seq += 1;
        self.seq
    }

    /// Adopt an event sequenced elsewhere (a cluster peer). Keeps `seq` monotonic and logs the frame.
    pub fn observe(&mut self, seq: u64, frame: Bytes) {
        if seq == 0 {
            return;
        }
        if seq > self.seq {
            self.seq = seq;
        }
        self.record(seq, frame);
    }

    /// Remember an encoded frame for `sys.resume`.
    pub fn record(&mut self, seq: u64, frame: Bytes) {
        if self.cap == 0 || seq == 0 {
            return;
        }
        if self.log.len() == self.cap {
            self.log.pop_front();
        }
        self.log.push_back((seq, frame));
    }

    /// Frames with seq > `after`; `None` if that range is no longer buffered (a gap).
    pub fn replay(&self, after: u64) -> Option<Vec<Bytes>> {
        if after >= self.seq {
            return Some(Vec::new());
        }
        match self.log.front() {
            Some((first, _)) if *first <= after + 1 => Some(
                self.log
                    .iter()
                    .filter(|(s, _)| *s > after)
                    .map(|(_, f)| f.clone())
                    .collect(),
            ),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push(t: &mut TopicState, n: u64) {
        for _ in 0..n {
            let s = t.next(true);
            t.record(s, Bytes::from(format!("f{s}")));
        }
    }

    #[test]
    fn replay_window_and_gaps() {
        let mut t = TopicState::new(3);
        push(&mut t, 5); // seq 1..5, log keeps 3,4,5
        assert_eq!(t.replay(5), Some(vec![]));
        assert_eq!(t.replay(9), Some(vec![]));
        assert_eq!(
            t.replay(2).unwrap(),
            vec![Bytes::from("f3"), Bytes::from("f4"), Bytes::from("f5")]
        );
        assert_eq!(t.replay(4).unwrap(), vec![Bytes::from("f5")]);
        assert_eq!(t.replay(1), None); // seq 2 fell out of the buffer
        assert_eq!(t.replay(0), None);
    }

    #[test]
    fn observed_remote_events_advance_seq_and_are_replayable() {
        let mut t = TopicState::new(8);
        for s in 1..=3 {
            t.observe(s, Bytes::from(format!("f{s}")));
        }
        assert_eq!(t.seq(), 3);
        assert_eq!(
            t.replay(1).unwrap(),
            vec![Bytes::from("f2"), Bytes::from("f3")]
        );
        t.observe(2, Bytes::from("late")); // an old/duplicate event never moves seq backwards
        assert_eq!(t.seq(), 3);
        t.observe(0, Bytes::from("ephemeral"));
        assert_eq!(t.seq(), 3);
    }

    #[test]
    fn ephemeral_events_do_not_consume_seq() {
        let mut t = TopicState::new(8);
        push(&mut t, 2);
        assert_eq!(t.next(false), 0);
        t.record(0, Bytes::from("x"));
        assert_eq!(t.seq(), 2);
        assert_eq!(t.replay(2), Some(vec![]));
    }

    #[test]
    fn no_log_means_any_missed_event_is_a_gap() {
        let mut t = TopicState::new(0);
        let s = t.next(true);
        t.record(s, Bytes::from("x"));
        assert_eq!(t.replay(0), None);
    }
}
