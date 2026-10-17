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
    println!(
        "wsx-gateway ready ws={} link={}",
        handle.ws_addr,
        sock.display()
    );

    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    handle.reg.close_all(1001);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let _ = std::fs::remove_file(sock);
}
