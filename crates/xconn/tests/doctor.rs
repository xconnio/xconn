use std::net::{IpAddr, SocketAddr};
use tokio::net::UdpSocket;

const MAGIC: [u8; 4] = [0x21, 0x12, 0xA4, 0x42];

async fn stun_server() -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buffer = [0; 1500];
        while let Ok((size, source)) = socket.recv_from(&mut buffer).await {
            if size < 20 || buffer[..2] != [0, 1] {
                continue;
            }
            let IpAddr::V4(ip) = source.ip() else { continue };
            let mut reply = vec![0x01, 0x01, 0, 12];
            reply.extend_from_slice(&buffer[4..20]);
            reply.extend_from_slice(&[0, 0x20, 0, 8, 0, 1]);
            reply.extend_from_slice(&(source.port() ^ 0x2112).to_be_bytes());
            reply.extend(ip.octets().iter().zip(MAGIC).map(|(byte, mask)| byte ^ mask));
            let _ = socket.send_to(&reply, source).await;
        }
    });
    address
}

async fn doctor(args: &[&str]) -> std::process::Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .arg("doctor")
        .args(args.iter().flat_map(|arg| {
            if arg.starts_with("--") {
                vec![*arg]
            } else {
                vec!["--stun", arg]
            }
        }))
        .output()
        .await
        .unwrap()
}

#[tokio::test]
async fn doctor_compares_the_answers_of_two_servers() {
    let (first, second) = (stun_server().await, stun_server().await);
    let output = doctor(&[&first.to_string(), &second.to_string(), "--json"]).await;
    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["udp"], true);
    assert_eq!(report["nat"], "none");
    assert_eq!(report["direct"], "likely");
    assert_eq!(report["public"], report["local"]);
    assert_eq!(report["second"], second.to_string());
    assert_eq!(report["second_public"], report["local"]);

    let output = doctor(&[&format!("stun:{first}?transport=udp"), "--json"]).await;
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["udp"], true);
    assert!(report.get("second").is_none(), "{report}");

    let output = doctor(&[&first.to_string(), &first.to_string()]).await;
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("both servers resolve to"));

    let output = doctor(&[&first.to_string(), "[::1]:3478"]).await;
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("same IP family"));

    let output = doctor(&["stun.example.com:99999"]).await;
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid port in stun.example.com:99999"));

    let output = doctor(&[&first.to_string(), &second.to_string(), &second.to_string()]).await;
    assert!(String::from_utf8_lossy(&output.stderr).contains("at most two"));
}

#[tokio::test]
async fn doctor_reports_blocked_udp_when_nothing_answers() {
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let output = doctor(&[&silent.local_addr().unwrap().to_string()]).await;
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("UDP to the server seems blocked"));
}
