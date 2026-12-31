use wsx_gateway::{config::Config, server};

#[tokio::main]
async fn main() {
    let cfg = match Config::from_args(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(2);
        }
    };
    let sock = cfg.worker_socket.clone();
    let handle = match server::start(cfg).await {
        Ok(h) => h,
        Err(e) => {
            eprintln!("wsx-gateway: cannot start: {e}");
            std::process::exit(1);
        }
    };
    // Supervisors and tests wait for this line.
    let extra = match (
        handle.tls.is_some(),
        handle.reg.cluster().map(|c| c.cfg.node),
    ) {
        (true, Some(n)) => format!(" tls=on node={n}"),
        (true, None) => " tls=on".to_owned(),
        (false, Some(n)) => format!(" node={n}"),
        (false, None) => String::new(),
    };
    println!(
        "wsx-gateway ready ws={} link={}{extra}",
        handle.ws_addr,
        sock.display()
    );

    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
    let mut hup =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).expect("signal");
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = term.recv() => break,
            _ = hup.recv() => {
                if let Some(tls) = &handle.tls {
                    match tls.reload() {
                        Ok(()) => eprintln!("wsx-gateway: reloaded TLS certificate"),
                        Err(e) => eprintln!(
                            "wsx-gateway: TLS reload failed, keeping the old certificate: {e}"
                        ),
                    }
                }
            }
        }
    }
    handle.reg.close_all(1001);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let _ = std::fs::remove_file(sock);
}
