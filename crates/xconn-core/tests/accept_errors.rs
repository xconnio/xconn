//! Listeners keep accepting after errors that leave their socket working.
#![cfg(unix)]
use std::{
    fs::File,
    io::{Error, ErrorKind},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpSocket, UnixSocket},
};
use xconn_core::{
    router::Router,
    server::{Server, UnixServer, accept_next},
};

const CHILD: &str = "XCONN_TEST_FEW_DESCRIPTORS";

/// Runs `name` again in a process of its own, because the descriptor limit is shared by all tests.
fn run_with_few_descriptors(name: &str) {
    let output = std::process::Command::new("sh")
        .args(["-c", "ulimit -n 64 && exec \"$0\" --exact \"$1\" --nocapture"])
        .arg(std::env::current_exe().unwrap())
        .arg(name)
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

/// Connects while no descriptor is left for the server, then frees them and expects an answer.
async fn connect_while_exhausted<S: AsyncRead + AsyncWrite + Unpin>(
    connecting: impl Future<Output = std::io::Result<S>>,
    stopped: impl Future<Output = ()>,
) {
    let files: Vec<File> = std::iter::from_fn(|| File::open("/dev/null").ok()).collect();
    let mut client = connecting.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stopped).await.is_err(),
        "the listener stopped"
    );
    drop(files);

    client.write_all(&[0x7f, 0xf1, 0, 0]).await.unwrap();
    let mut answer = [0; 4];
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer[0], 0x7f);
}

#[tokio::test]
async fn tcp_listener_survives_descriptor_exhaustion() {
    if std::env::var_os(CHILD).is_none() {
        return run_with_few_descriptors("tcp_listener_survives_descriptor_exhaustion");
    }
    let server = Server::rawsocket(Router::new(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    connect_while_exhausted(socket.connect(server.local_addr), server.stopped()).await;
}

#[tokio::test]
async fn unix_listener_survives_descriptor_exhaustion() {
    if std::env::var_os(CHILD).is_none() {
        return run_with_few_descriptors("unix_listener_survives_descriptor_exhaustion");
    }
    let path = std::env::temp_dir().join(format!("xconn-accept-{}.sock", std::process::id()));
    let server = UnixServer::listen(Router::new(), path.to_str().unwrap(), false)
        .await
        .unwrap();
    let socket = UnixSocket::new_stream().unwrap();
    connect_while_exhausted(socket.connect(&path), server.stopped()).await;
}

/// Calls `accept_next` with an accept that fails with `error` once and then succeeds.
async fn accept_after(error: Error) -> std::io::Result<()> {
    let mut results = [Err(error), Ok(())].into_iter();
    accept_next(|| std::future::ready(results.next().unwrap())).await
}

#[tokio::test]
async fn errors_of_one_connection_do_not_stop_the_listener() {
    for kind in [
        ErrorKind::ConnectionAborted,
        ErrorKind::HostUnreachable,
        ErrorKind::NetworkDown,
        ErrorKind::NetworkUnreachable,
    ] {
        assert!(accept_after(kind.into()).await.is_ok(), "{kind}");
    }
    // The rest of the network errors that accept(2) lists.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    for code in [64, 71, 92, 95, 112] {
        let error = Error::from_raw_os_error(code);
        let message = error.to_string();
        assert!(accept_after(error).await.is_ok(), "{message}");
    }
}

#[tokio::test]
async fn errors_of_the_listening_socket_are_returned() {
    // EBADF and EINVAL.
    for code in [9, 22] {
        let error = accept_after(Error::from_raw_os_error(code)).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(code));
    }
}
