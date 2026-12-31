use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use wsx_core::limits::Rate;

#[derive(Debug, Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub worker_socket: PathBuf,
    pub link_token: String,
    pub origins: Option<Vec<String>>,
    pub require_origin: bool,
    pub path: Option<String>,
    pub max_frame: usize,
    pub auth_timeout: Duration,
    pub conn_rate: Option<Rate>,
    pub queue: usize,
    pub replay: usize,
    pub max_topics: usize,
    pub write_timeout: Duration,
    pub idle_timeout: Duration,
    pub link_queue: usize,
    pub handshake_timeout: Duration,
    pub max_handshake_bytes: usize,
    pub max_conns: usize,
    pub max_conns_per_ip: usize,
    pub tls: Option<crate::tls::TlsSettings>,
    pub cluster: Option<crate::cluster::ClusterConfig>,
    pub compress: bool,
    pub compress_level: u8,
    pub compress_context_takeover: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8000".parse().unwrap(),
            worker_socket: PathBuf::from("/tmp/wsx-gateway.sock"),
            link_token: String::new(),
            origins: None,
            require_origin: false,
            path: None,
            max_frame: 64 * 1024,
            auth_timeout: Duration::from_secs(20),
            conn_rate: Rate::parse("100/sec"),
            queue: 1024,
            replay: 256,
            max_topics: 10_000,
            write_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(90),
            link_queue: 4096,
            handshake_timeout: Duration::from_secs(10),
            max_handshake_bytes: 16 * 1024,
            max_conns: 100_000,
            max_conns_per_ip: 0,
            tls: None,
            cluster: None,
            compress: false,
            compress_level: 1,
            compress_context_takeover: false,
        }
    }
}

pub const USAGE: &str = "\
wsx-gateway [options]
  --listen ADDR          client WebSocket address            (127.0.0.1:8000)
  --worker-socket PATH   Unix socket workers connect to      (/tmp/wsx-gateway.sock)
  --link-token TOKEN     shared secret workers must present  (or env WSX_LINK_TOKEN, required)
  --origins A,B          allowed Origin values               (any)
  --require-origin       reject connections without Origin
  --path PATH            only accept WebSocket upgrades on this URL path, e.g. /ws/ (any)
  --max-frame BYTES      max client frame                    (65536)
  --auth-timeout SECS    close unauthenticated sockets       (20)
  --conn-rate N/UNIT     per-connection call rate, or 'off'  (100/sec)
  --queue N              per-connection outbound queue       (1024)
  --replay N             events kept per topic for resume    (256)
  --write-timeout SECS   close peers that stop reading       (10)
  --idle-timeout SECS    close silent peers                  (90)
  --handshake-timeout S  drop clients that never finish the upgrade (10)
  --max-conns N          total connections accepted          (100000)
  --max-conns-per-ip N   connections per client address, 0=off (0)
  --tls-cert PATH        serve wss:// with this PEM certificate chain (SIGHUP reloads it)
  --tls-key PATH         the matching PEM private key
  --tls-min-13           refuse TLS 1.2
  --compress             negotiate permessage-deflate with clients that offer it
  --compress-level N     deflate level 1 (fast) .. 9 (small)               (1)
  --compress-context-takeover  keep the compression window between messages (smaller, riskier)
  --node N               this gateway's id in a cluster (0-based)
  --cluster A0,A1,...    peer addresses indexed by node id; gateways then act as one
  --cluster-listen ADDR  where peers connect (default: this node's entry in --cluster)
  --cluster-token TOKEN  shared secret between gateways (or env WSX_CLUSTER_TOKEN)
  --cluster-degrade M    local|drop when a topic's home node is down (local)
  --cluster-cert/--cluster-key/--cluster-ca PATH   encrypt peer links (TLS) and verify peers against this CA
  --cluster-name NAME    name peers' certificates must carry (wsx-cluster)";

impl Config {
    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<Config, String> {
        let mut c = Config {
            link_token: std::env::var("WSX_LINK_TOKEN").unwrap_or_default(),
            ..Config::default()
        };
        let (mut tls_cert, mut tls_key, mut tls_min13) = (None, None, false);
        let (mut cl_cert, mut cl_key, mut cl_ca, mut cl_name) = (
            None::<String>,
            None::<String>,
            None::<String>,
            String::from("wsx-cluster"),
        );
        let (mut node, mut cluster_addrs, mut cluster_listen, mut cluster_token, mut degrade_local) = (
            None::<u16>,
            None::<Vec<String>>,
            None::<SocketAddr>,
            std::env::var("WSX_CLUSTER_TOKEN").ok(),
            true,
        );
        let mut it = args.into_iter();
        while let Some(a) = it.next() {
            let mut val = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
            match a.as_str() {
                "--listen" => c.listen = val(&a)?.parse().map_err(|e| format!("--listen: {e}"))?,
                "--worker-socket" => c.worker_socket = val(&a)?.into(),
                "--link-token" => c.link_token = val(&a)?,
                "--origins" => {
                    c.origins = Some(val(&a)?.split(',').map(|s| s.trim().to_owned()).collect())
                }
                "--require-origin" => c.require_origin = true,
                "--path" => {
                    let p = val(&a)?;
                    if !p.starts_with('/') || p.contains(['?', '#']) {
                        return Err("--path: must start with / and have no query".into());
                    }
                    c.path = Some(p);
                }
                "--max-frame" => {
                    c.max_frame = val(&a)?.parse().map_err(|e| format!("--max-frame: {e}"))?
                }
                "--auth-timeout" => c.auth_timeout = secs(&val(&a)?)?,
                "--conn-rate" => {
                    let v = val(&a)?;
                    c.conn_rate = if v == "off" {
                        None
                    } else {
                        Some(Rate::parse(&v).ok_or("--conn-rate: use N/sec|min|hour|day")?)
                    };
                }
                "--queue" => c.queue = val(&a)?.parse().map_err(|e| format!("--queue: {e}"))?,
                "--replay" => c.replay = val(&a)?.parse().map_err(|e| format!("--replay: {e}"))?,
                "--write-timeout" => c.write_timeout = secs(&val(&a)?)?,
                "--idle-timeout" => c.idle_timeout = secs(&val(&a)?)?,
                "--compress" => c.compress = true,
                "--compress-level" => {
                    c.compress_level = val(&a)?
                        .parse()
                        .ok()
                        .filter(|n| (1..=9).contains(n))
                        .ok_or("--compress-level: use 1..9")?
                }
                "--compress-context-takeover" => c.compress_context_takeover = true,
                "--tls-cert" => tls_cert = Some(val(&a)?),
                "--tls-key" => tls_key = Some(val(&a)?),
                "--tls-min-13" => tls_min13 = true,
                "--node" => node = Some(val(&a)?.parse().map_err(|e| format!("--node: {e}"))?),
                "--cluster" => {
                    cluster_addrs = Some(val(&a)?.split(',').map(|s| s.trim().to_owned()).collect())
                }
                "--cluster-listen" => {
                    cluster_listen = Some(
                        val(&a)?
                            .parse()
                            .map_err(|e| format!("--cluster-listen: {e}"))?,
                    )
                }
                "--cluster-token" => cluster_token = Some(val(&a)?),
                "--cluster-cert" => cl_cert = Some(val(&a)?),
                "--cluster-key" => cl_key = Some(val(&a)?),
                "--cluster-ca" => cl_ca = Some(val(&a)?),
                "--cluster-name" => cl_name = val(&a)?,
                "--cluster-degrade" => {
                    degrade_local = match val(&a)?.as_str() {
                        "local" => true,
                        "drop" => false,
                        other => {
                            return Err(format!(
                                "--cluster-degrade: expected local|drop, got {other}"
                            ))
                        }
                    }
                }
                "--handshake-timeout" => c.handshake_timeout = secs(&val(&a)?)?,
                "--max-conns" => {
                    c.max_conns = val(&a)?.parse().map_err(|e| format!("--max-conns: {e}"))?
                }
                "--max-conns-per-ip" => {
                    c.max_conns_per_ip = val(&a)?
                        .parse()
                        .map_err(|e| format!("--max-conns-per-ip: {e}"))?
                }
                "-h" | "--help" => return Err(USAGE.to_owned()),
                other => return Err(format!("unknown option {other}\n{USAGE}")),
            }
        }
        match (tls_cert, tls_key) {
            (Some(cert), Some(key)) => {
                c.tls = Some(crate::tls::TlsSettings {
                    cert,
                    key,
                    min_tls13: tls_min13,
                })
            }
            (None, None) => {}
            _ => return Err("--tls-cert and --tls-key must be given together".into()),
        }
        match (node, cluster_addrs) {
            (Some(node), Some(addrs)) => {
                if addrs.len() < 2 || node as usize >= addrs.len() {
                    return Err(
                        "--cluster needs at least two addresses and --node must index into them"
                            .into(),
                    );
                }
                let token = cluster_token.unwrap_or_default();
                if token.len() < 16 {
                    return Err("a cluster token of at least 16 characters is required (--cluster-token or WSX_CLUSTER_TOKEN)".into());
                }
                let listen = match cluster_listen {
                    Some(l) => l,
                    None => addrs[node as usize].parse().map_err(|e| format!("--cluster entry {node} is not a socket address ({e}); pass --cluster-listen"))?,
                };
                let tls =
                    match (cl_cert, cl_key, cl_ca) {
                        (Some(cert), Some(key), Some(ca)) => Some(crate::cluster::ClusterTls {
                            cert,
                            key,
                            ca,
                            name: cl_name,
                        }),
                        (None, None, None) => None,
                        _ => return Err(
                            "--cluster-cert, --cluster-key and --cluster-ca must be given together"
                                .into(),
                        ),
                    };
                c.cluster = Some(crate::cluster::ClusterConfig {
                    node,
                    addrs,
                    listen,
                    token,
                    degrade_local,
                    tls,
                });
            }
            (None, None) => {}
            _ => return Err("--node and --cluster must be given together".into()),
        }
        if c.link_token.len() < 16 {
            return Err("a link token of at least 16 characters is required (--link-token or WSX_LINK_TOKEN)".into());
        }
        if c.max_frame < 64 || c.queue == 0 {
            return Err("--max-frame must be >= 64 and --queue >= 1".into());
        }
        Ok(c)
    }
}

fn secs(s: &str) -> Result<Duration, String> {
    s.parse::<f64>()
        .ok()
        .filter(|v| *v > 0.0)
        .map(Duration::from_secs_f64)
        .ok_or_else(|| format!("bad duration {s:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_and_validates() {
        let c = Config::from_args(args(&[
            "--link-token",
            "0123456789abcdef",
            "--listen",
            "127.0.0.1:0",
            "--origins",
            "a, b",
            "--conn-rate",
            "off",
        ]))
        .unwrap();
        assert_eq!(c.origins, Some(vec!["a".into(), "b".into()]));
        assert!(c.conn_rate.is_none());
        assert!(Config::from_args(args(&["--link-token", "short"])).is_err());
        assert!(Config::from_args(args(&["--link-token", "0123456789abcdef", "--nope"])).is_err());
        assert!(Config::from_args(args(&[
            "--link-token",
            "0123456789abcdef",
            "--auth-timeout",
            "0"
        ]))
        .is_err());
    }
}
