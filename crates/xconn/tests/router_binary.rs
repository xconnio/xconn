use std::{
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use wampproto::serializers::codec::Codec;
use xconn::Result as RpcResult;
use xconn::{client::Client, *};
static NEXT: AtomicUsize = AtomicUsize::new(0);
struct Files(PathBuf);
impl Files {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "xconn-binary-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }

    fn config(&self, kind: &str, serializers: &str) -> PathBuf {
        let listener = |kind: &str, address: &str| {
            format!("  {kind}:\n    address: {address}\n    serializers: [{serializers}]\n")
        };
        let listen = if kind == "universal" || kind == "shared" {
            // WebSocket, RawSocket and yamux share a port when they name it; port 0 never shares.
            let port = std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let address = format!("127.0.0.1:{port}");
            let shared = listener("websocket", &address) + &listener("rawsocket", &address);
            if kind == "shared" {
                shared + &listener("yamux", &address)
            } else {
                shared
            }
        } else {
            listener(kind, "127.0.0.1:0")
        };
        let text = format!("version: '1'\nloglevel: info\nlisten:\n{listen}{REALM}");
        let path = self.0.join("config.yaml");
        std::fs::write(&path, text).unwrap();
        path
    }
}

const REALM: &str = "realms:
  realm:
    anonymous_role: anonymous
    roles:
      anonymous:
        - uri: ''
          allow: [call, register, publish, subscribe]
";
impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn start(file: &std::path::Path) -> (tokio::process::Child, String) {
    let (child, listeners) = start_listeners(file).await;
    let (_, endpoint) = listeners.into_iter().next().unwrap();
    let (_, address) = endpoint.split_once("://").unwrap();
    (child, address.into())
}

type RouterLogs = tokio::io::Lines<BufReader<tokio::process::ChildStderr>>;

/// A desired file holding `config` as a nested mapping.
fn desired(revision: u64, config: &str) -> String {
    let body: String = config.lines().map(|line| format!("  {line}\n")).collect();
    format!("revision: {revision}\nconfig:\n{body}")
}

fn spawn_router(file: &std::path::Path) -> (tokio::process::Child, RouterLogs) {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"));
    spawn_logged(command.args(["serve", "--config"]).arg(file))
}

fn spawn_logged(command: &mut tokio::process::Command) -> (tokio::process::Child, RouterLogs) {
    let mut child = command
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stderr.take().unwrap()).lines();
    (child, lines)
}

fn listener_address(line: &str) -> Option<(&str, &str)> {
    if let Some((_, endpoint)) = line.split_once(" INFO Serving WebTransport certificate fingerprint at ") {
        return Some(("cert-hash", endpoint));
    }
    let (_, listener) = line.split_once(" INFO Listening on ")?;
    let (endpoint, transport) = listener.split_once(" (")?;
    let (transport, _) = transport.split_once(')')?;
    // A generated WebTransport certificate adds ", --cert-hash <hash>".
    let transport = transport.split_once(',').map_or(transport, |(transport, _)| transport);
    Some((transport, endpoint))
}

async fn next_router_log(logs: &mut RouterLogs) -> String {
    tokio::time::timeout(Duration::from_secs(10), logs.next_line())
        .await
        .expect("timed out waiting for router startup")
        .unwrap()
        .expect("router exited before becoming ready")
}

async fn start_listeners(file: &std::path::Path) -> (tokio::process::Child, Vec<(String, String)>) {
    let (child, mut lines) = spawn_router(file);
    let mut listeners = Vec::new();
    loop {
        let line = next_router_log(&mut lines).await;
        if line.contains(" INFO Router ready (config ") {
            break;
        }
        if let Some((kind, address)) = listener_address(&line) {
            listeners.push((kind.into(), address.into()));
        }
    }
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    (child, listeners)
}

fn client(serializer: Box<dyn Serializer>) -> Client {
    Client::new(serializer, Box::new(AnonymousAuthenticator::default()))
}

#[tokio::test]
#[ignore = "requires more than 2,000 open file descriptors per process"]
async fn router_keeps_two_thousand_sessions_open() {
    let files = Files::new();
    let (mut child, address) = start(&files.config("rawsocket", "json")).await;
    let uri = format!("rs://{address}");
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut sessions = Vec::new();
        for _ in 0..2000 {
            sessions.push(client(Box::new(Codec::Json)).connect(&uri, "realm").await.unwrap());
        }
        for session in &sessions {
            session.ping(Duration::from_secs(1)).await.unwrap();
        }
    })
    .await
    .unwrap();
    child.kill().await.unwrap();
}

#[tokio::test]
async fn executable_routes_and_enforces_serializer_policy() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for kind in ["websocket", "rawsocket", "universal", "yamux", "shared"] {
            let files = Files::new();
            let path = files.config(kind, "json");
            let (mut child, address) = start(&path).await;
            for scheme in match kind {
                "websocket" => vec!["ws"],
                "rawsocket" => vec!["rs"],
                "yamux" => vec!["yamux"],
                "shared" => vec!["ws", "rs", "yamux"],
                _ => vec!["ws", "rs"],
            } {
                let uri = format!("{scheme}://{address}");
                if scheme == "ws" {
                    let request = tungstenite::ClientRequestBuilder::new(uri.parse().unwrap())
                        .with_sub_protocol("io.xconn.1")
                        .with_sub_protocol("wamp.2.json");
                    let (mut ws, response) = tokio_tungstenite::connect_async(request).await.unwrap();
                    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "io.xconn.1");
                    ws.close(None).await.unwrap();
                }
                let callee = client(Box::new(Codec::Json)).connect(&uri, "realm").await.unwrap();
                assert!(
                    callee
                        .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                        .send()
                        .await
                        .unwrap()
                        .error
                        .is_none()
                );
                let caller = client(Box::new(Codec::Json)).connect(&uri, "realm").await.unwrap();
                assert_eq!(
                    caller.call("echo").arg("binary").send().await.unwrap().args,
                    Some(vec![Value::Str("binary".into())])
                );
                // Exercise frames spanning multiple reads on dedicated and shared ports.
                let payload = "x".repeat(64 * 1024);
                assert_eq!(
                    caller.call("echo").arg(payload.clone()).await.unwrap().args,
                    Some(vec![Value::Str(payload)])
                );
                assert!(client(Box::new(Codec::Cbor)).connect(&uri, "realm").await.is_err());
                assert!(client(Box::new(Codec::Json)).connect(&uri, "missing").await.is_err());
                caller.leave().await.unwrap();
                callee.leave().await.unwrap();
            }
            child.kill().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[test]
fn init_never_overwrites_and_validate_rejects_unknown_settings() {
    let files = Files::new();
    let bin = env!("CARGO_BIN_EXE_xconn");
    let run = |command: &str| {
        std::process::Command::new(bin)
            .args(command.split(' '))
            .current_dir(&files.0)
            .output()
            .unwrap()
    };
    let help = run("init");
    assert!(!help.status.success());
    assert!(String::from_utf8_lossy(&help.stderr).contains("xconn init agent"));
    assert!(run("init router").status.success());
    let again = run("init router");
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("Pass --force to replace it."));
    assert!(run("validate").status.success());
    let path = files.0.join("xconn/xconn.yaml");
    let instance = path.parent().unwrap();
    for name in ["router.key", "router.pub"] {
        let key = std::fs::read_to_string(instance.join(name)).unwrap();
        assert_eq!(key.trim_end().len(), 64);
        assert!(key.trim_end().bytes().all(|byte| byte.is_ascii_hexdigit()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(instance.join("router.key"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    let certificate = instance.join("tls-cert.pem");
    let tls_key = instance.join("tls-key.pem");
    let original_certificate = std::fs::read_to_string(&certificate).unwrap();
    assert!(original_certificate.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(
        std::fs::read_to_string(&tls_key)
            .unwrap()
            .starts_with("-----BEGIN PRIVATE KEY-----")
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&tls_key).unwrap().permissions().mode() & 0o777, 0o600);
    }

    for name in ["xconn.yaml", "router.key", "router.pub", "tls-key.pem"] {
        std::fs::remove_file(instance.join(name)).unwrap();
    }
    assert!(!run("init router").status.success());
    assert!(!path.exists());
    assert!(!instance.join("router.key").exists());
    assert!(!instance.join("router.pub").exists());
    assert!(!tls_key.exists());
    assert_eq!(std::fs::read_to_string(&certificate).unwrap(), original_certificate);
    std::fs::remove_file(certificate).unwrap();
    assert!(run("init router").status.success());
    assert!(run("init router --force").status.success());
    assert_ne!(
        std::fs::read_to_string(instance.join("tls-cert.pem")).unwrap(),
        original_certificate
    );

    std::fs::write(instance.join("xconn"), "").unwrap();
    let inside = std::process::Command::new(bin)
        .arg("validate")
        .current_dir(instance)
        .output()
        .unwrap();
    assert!(inside.status.success());

    let local = files.0.join("xconn.yaml");
    std::fs::copy(&path, &local).unwrap();
    let ambiguous = run("validate");
    assert!(!ambiguous.status.success());
    assert!(String::from_utf8_lossy(&ambiguous.stderr).contains("Use --config to choose one."));
    let explicit = std::process::Command::new(bin)
        .args(["validate", "-c", "xconn/xconn.yaml"])
        .current_dir(&files.0)
        .output()
        .unwrap();
    assert!(explicit.status.success());
    std::fs::remove_file(local).unwrap();

    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str("typo: true\n");
    std::fs::write(path, text).unwrap();
    assert!(!run("validate").status.success());
}

#[tokio::test]
async fn xconn_router_initializes_validates_and_starts() {
    let files = Files::new();
    let bin = env!("CARGO_BIN_EXE_xconn");
    let run = |args: &[&str]| {
        std::process::Command::new(bin)
            .args(args)
            .current_dir(&files.0)
            .output()
            .unwrap()
    };
    assert!(run(&["init", "router"]).status.success());
    assert!(!run(&["init", "router"]).status.success());
    assert!(run(&["validate"]).status.success());

    // Every transport shares one port; move it off 8080 so the test runs beside a router.
    let port = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let path = files.0.join("xconn/xconn.yaml");
    let text = std::fs::read_to_string(&path)
        .unwrap()
        .replace("127.0.0.1:8080", &format!("127.0.0.1:{port}"));
    std::fs::write(&path, text).unwrap();
    let (mut child, listeners) = start_listeners(&path).await;
    let kinds: Vec<_> = listeners.iter().map(|(kind, _)| kind.as_str()).collect();
    assert_eq!(kinds, ["WebSocket", "RawSocket", "Yamux", "QUIC", "WebTransport"]);
    for (_, endpoint) in &listeners {
        assert!(endpoint.contains(&format!("127.0.0.1:{port}")), "{endpoint}");
    }
    let session = client(Box::new(Codec::Json))
        .connect(&format!("xconn://127.0.0.1:{port}"), "realm1")
        .await
        .unwrap();
    session
        .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
        .send()
        .await
        .unwrap();
    let caller = client(Box::new(Codec::Json))
        .connect(&format!("ws://127.0.0.1:{port}"), "realm1")
        .await
        .unwrap();
    assert_eq!(
        caller.call("echo").arg(1).send().await.unwrap().args.unwrap(),
        vec![Value::Int(1)]
    );
    // An address without a scheme is an xconn:// URL.
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .args([
            "call",
            "echo",
            "-v",
            "2",
            "--realm",
            "realm1",
            "--url",
            &format!("localhost:{port}"),
        ])
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Joined realm1 over quic in "), "{stderr}");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    child.kill().await.unwrap();
}

#[tokio::test]
async fn xconn_url_to_a_websocket_router_suggests_ws() {
    let files = Files::new();
    let path = files.config("websocket", "json");
    let (mut child, address) = start(&path).await;
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .args([
            "call",
            "echo",
            "--realm",
            "realm",
            "--url",
            &format!("xconn://{address}"),
        ])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains(&format!(
            "for a router that serves only WebSocket, use --url ws://{address}"
        )),
        "{error}"
    );
    child.kill().await.unwrap();
}

#[cfg(unix)]
fn quota_config(files: &Files, limit: u64, store: &str) -> PathBuf {
    let path = files.config("websocket", "json");
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str(&format!(
        "clients: {{user_daily_bytes: {limit}, quota_store: {store}}}\n"
    ));
    std::fs::write(&path, text).unwrap();
    path
}

/// Calls a missing procedure with 3,000 bytes and returns the error.
#[cfg(unix)]
async fn call_missing(address: &str) -> String {
    let url = format!("ws://{address}");
    let session = client(Box::new(Codec::Json)).connect(&url, "realm").await.unwrap();
    let reply = session.call("missing").arg("x".repeat(3000)).send().await.unwrap();
    let _ = session.close().await;
    reply.error.unwrap().uri
}

#[cfg(unix)]
async fn quotas_survive_restarts_and_crashes(path: &std::path::Path, in_use: &str) {
    for (stop, expected) in [
        ("-TERM", "wamp.error.no_such_procedure"),
        ("-KILL", "wamp.error.no_such_procedure"),
        ("-TERM", "wamp.error.no_such_procedure"),
        ("-TERM", "io.xconn.error.quota_exceeded"),
    ] {
        let (mut child, address) = start(path).await;
        assert_eq!(call_missing(&address).await, expected);
        if stop == "-KILL" {
            // Only one router can use the store. This also gives the first one time to save.
            let (mut second, mut logs) = spawn_router(path);
            let status = tokio::time::timeout(Duration::from_secs(20), second.wait());
            assert!(!status.await.unwrap().unwrap().success());
            let mut output = String::new();
            while let Ok(Some(line)) = logs.next_line().await {
                output.push_str(&line);
            }
            assert!(output.contains(in_use), "{output}");
        }
        let pid = child.id().unwrap().to_string();
        assert!(
            std::process::Command::new("kill")
                .args([stop, &pid])
                .status()
                .unwrap()
                .success()
        );
        child.wait().await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn transfer_quotas_survive_in_sqlite() {
    use std::os::unix::fs::PermissionsExt;
    let files = Files::new();
    let path = quota_config(&files, 10_000, "{sqlite: quotas.db}");
    quotas_survive_restarts_and_crashes(&path, "database is locked").await;
    let file = std::fs::metadata(path.with_file_name("quotas.db")).unwrap();
    assert_eq!(file.permissions().mode() & 0o777, 0o600);
}

/// A fresh PostgreSQL schema. None unless `XCONN_IAM_POSTGRES_URL` is set.
#[cfg(unix)]
async fn postgres_schema() -> Option<(sqlx::PgPool, String, String)> {
    let url = std::env::var("XCONN_IAM_POSTGRES_URL").ok()?;
    let schema = format!("quota_test_{}", uuid::Uuid::new_v4().simple());
    let store = format!("{{postgres: {{url: '{url}', schema: {schema}}}}}");
    Some((sqlx::PgPool::connect(&url).await.unwrap(), schema, store))
}

#[cfg(unix)]
async fn run_sql(db: &sqlx::PgPool, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(db).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn transfer_quotas_survive_in_postgres() {
    let Some((db, schema, store)) = postgres_schema().await else {
        return;
    };
    let files = Files::new();
    let path = quota_config(&files, 10_000, &store);
    quotas_survive_restarts_and_crashes(&path, "another router uses it").await;
    run_sql(&db, format!("DROP SCHEMA {schema} CASCADE")).await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_router_that_lost_its_quota_schema_does_not_write_to_it() {
    let Some((db, schema, store)) = postgres_schema().await else {
        return;
    };
    let files = Files::new();
    let path = quota_config(&files, 100_000, &store);
    let used = async || -> i64 {
        let sql = format!("SELECT coalesce(max(daily_used), 0) FROM {schema}.quotas WHERE kind = 'anonymous'");
        let used = sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).fetch_one(&db).await;
        used.unwrap()
    };
    let wait_until_used = async |bytes: i64| {
        let saved = async {
            while used().await < bytes {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), saved).await.unwrap();
    };
    let disconnect = format!(
        "SELECT pg_terminate_backend(pid) FROM pg_locks
         WHERE locktype = 'advisory' AND objid = '{schema}.quotas'::regclass"
    );

    let (mut first, address) = start(&path).await;
    call_missing(&address).await;
    wait_until_used(3000).await;
    // The router connects again when it has something to save.
    run_sql(&db, disconnect.clone()).await;
    call_missing(&address).await;
    wait_until_used(6000).await;

    run_sql(&db, disconnect).await;
    let (mut second, _) = start(&path).await;
    let before = used().await;
    let refused = async {
        while call_missing(&address).await != "io.xconn.error.quota_unavailable" {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), refused).await.unwrap();
    // The same is true once the second router has stopped.
    second.kill().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(call_missing(&address).await, "io.xconn.error.quota_unavailable");
    assert_eq!(used().await, before);
    first.kill().await.unwrap();
    run_sql(&db, format!("DROP SCHEMA {schema} CASCADE")).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_sends_goodbye_and_releases_listener() {
    let files = Files::new();
    let path = files.config("websocket", "json");
    let (mut child, address) = start(&path).await;
    let session = client(Box::new(Codec::Json))
        .connect(&format!("ws://{address}"), "realm")
        .await
        .unwrap();
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    tokio::time::timeout(Duration::from_secs(5), session.wait_disconnect())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(tokio::net::TcpListener::bind(&address).await.is_ok());
}

#[tokio::test]
#[ignore = "requires XCONN_REFERENCE_GO_BIN built from original Go sources"]
async fn original_go_client_against_executable() {
    let binary = std::env::var("XCONN_REFERENCE_GO_BIN").unwrap();
    let provenance = tokio::process::Command::new(&binary)
        .arg("provenance")
        .output()
        .await
        .unwrap();
    assert!(
        String::from_utf8(provenance.stdout)
            .unwrap()
            .contains("independent-pure-go")
    );
    for kind in ["websocket", "rawsocket"] {
        let files = Files::new();
        let path = files.config(kind, "json, cbor, msgpack");
        let mut text = std::fs::read_to_string(&path).unwrap();
        // Public key for the fixture's deterministic test-only seed.
        let auth = wampproto::authenticators::cryptosign::CryptoSignAuthenticator::try_new(
            "interop",
            &"11".repeat(32),
            std::collections::HashMap::new(),
        )
        .unwrap();
        use wampproto::authenticators::authenticator::ClientAuthenticator;
        let extra = auth.auth_extra();
        let key = match &extra["pubkey"] {
            Value::Str(v) => v,
            _ => panic!(),
        };
        text.push_str(&format!(
            "    users:
      - {{authid: interop, role: anonymous, ticket: secret, secret: secret, authorized_keys: ['{key}']}}
      - {{authid: salted, role: anonymous, secret: secret, derive_secret: true, salt: interop-salt, iterations: 1000, keylen: 32}}
"
        ));
        std::fs::write(&path, text).unwrap();
        let (mut child, address) = start(&path).await;
        let scheme = if kind == "websocket" { "ws" } else { "rs" };
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&binary)
                .args(["router-client", &format!("{scheme}://{address}")])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "router-ok");
        child.kill().await.unwrap();
    }
}

#[tokio::test]
async fn role_permissions_are_enforced_by_executable() {
    let files = Files::new();
    let path = files.config("websocket", "json");
    let text = std::fs::read_to_string(&path).unwrap().replace(
        "allow: [call, register, publish, subscribe]",
        "allow: [call, publish, subscribe]",
    );
    std::fs::write(&path, text).unwrap();
    let (mut child, address) = start(&path).await;
    let session = client(Box::new(Codec::Json))
        .connect(&format!("ws://{address}"), "realm")
        .await
        .unwrap();
    let response = session
        .register("forbidden", |_| async { RpcResult::args(vec![]) })
        .send()
        .await
        .unwrap();
    assert_eq!(response.error.unwrap().uri, "wamp.error.not_authorized");
    assert!(session.call("absent").send().await.unwrap().error.is_some());
    session.leave().await.unwrap();
    child.kill().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn unix_listener_routes_and_removes_its_socket() {
    let files = Files::new();
    let path = files.config("rawsocket", "json");
    let socket = files.0.join("router.sock");
    let text = std::fs::read_to_string(&path)
        .unwrap()
        .replace("127.0.0.1:0", socket.to_str().unwrap());
    std::fs::write(&path, text).unwrap();
    let (mut child, _) = start(&path).await;
    let session = client(Box::new(Codec::Json))
        .connect(&format!("unix://{}", socket.display()), "realm")
        .await
        .unwrap();
    assert!(
        session
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap()
            .error
            .is_none()
    );
    assert_eq!(
        session.call("echo").arg("unix").send().await.unwrap().args,
        Some(vec![Value::Str("unix".into())])
    );
    session.leave().await.unwrap();
    std::process::Command::new("kill")
        .args(["-TERM", &child.id().unwrap().to_string()])
        .status()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!socket.exists());
}

#[tokio::test]
async fn calls_in_flight_are_shared_by_every_register_of_a_procedure() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let files = Files::new();
        let path = files.config("rawsocket", "msgpack");
        let (mut router, address) = start(&path).await;
        let url = format!("rs://{address}");
        let xconn = || tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"));

        // Two commands, one with two sessions: all three sessions share the procedure.
        let mut callees = Vec::new();
        for sessions in ["1", "2"] {
            let mut callee = xconn()
                .args([
                    "register",
                    "echo",
                    "--sessions",
                    sessions,
                    "--realm",
                    "realm",
                    "--url",
                    &url,
                ])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut lines = BufReader::new(callee.stderr.take().unwrap()).lines();
            for _ in 0..sessions.parse().unwrap() {
                let line = lines.next_line().await.unwrap().unwrap();
                assert!(line.starts_with("Registered procedure 'echo'"), "{line}");
            }
            callees.push(callee);
        }

        let output = xconn()
            .args([
                "call",
                "echo",
                "7",
                "--in-flight",
                "8",
                "--repeat",
                "30",
                "--sessions",
                "2",
            ])
            .args([
                "--max-concurrent-sessions",
                "2",
                "--quiet",
                "--time",
                "--realm",
                "realm",
                "--url",
                &url,
            ])
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));

        assert!(output.stdout.is_empty());
        let summary = String::from_utf8(output.stderr).unwrap();
        let mut lines = summary.lines();
        let mut field = |label: &str| {
            let (name, value) = lines.next().unwrap().split_once(':').unwrap();
            assert_eq!(name, label);
            value.trim()
        };
        assert_eq!(field("Sessions"), "2");
        assert_eq!(field("Calls"), "60");
        let seconds = |value: &str| value.strip_suffix(" s").unwrap().parse::<f64>().unwrap();
        let connect = seconds(field("Connect time"));
        let calls = seconds(field("Call time"));
        let disconnect = seconds(field("Disconnect time"));
        let total = seconds(field("Total time"));
        let rate = field("RPC/s").parse::<f64>().unwrap();
        assert!(calls > 0.0 && total >= calls && total >= connect && total >= disconnect);
        // Durations round to microseconds and throughput rounds to whole RPC/s.
        assert!((rate * calls - 60.0).abs() <= 0.5 * calls + 0.0000005 * rate + 0.000001);

        // In turn, the single-session command gets about one call in three.
        let mut invoked = Vec::new();
        for mut callee in callees {
            callee.kill().await.unwrap();
            let mut printed = String::new();
            tokio::io::AsyncReadExt::read_to_string(&mut callee.stdout.take().unwrap(), &mut printed)
                .await
                .unwrap();
            invoked.push(printed.matches("\"args\"").count());
        }
        assert_eq!(invoked.iter().sum::<usize>(), 60, "{invoked:?}");
        assert!((15..=25).contains(&invoked[0]), "{invoked:?}");
        router.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn client_names_the_tls_scheme_for_a_plaintext_url_to_a_tls_listener() {
    let files = Files::new();
    let path = files.config("websocket", "json");
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(files.0.join("cert.pem"), generated.cert.pem()).unwrap();
    std::fs::write(files.0.join("key.pem"), generated.signing_key.serialize_pem()).unwrap();
    let text = std::fs::read_to_string(&path).unwrap().replace(
        "    serializers: [json]",
        "    serializers: [json]\n    cert: cert.pem\n    key: key.pem",
    );
    std::fs::write(&path, text).unwrap();
    let (mut child, address) = start(&path).await;
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .args(["call", "echo", "--realm", "realm", "--url", &format!("ws://{address}")])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains(&format!("uses TLS: try wss://{address} (or rss://, yamuxs://)")),
        "{error}"
    );
    child.kill().await.unwrap();
}

#[tokio::test]
async fn tls_listeners_require_trust_and_route_with_valid_certificate() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for kind in ["websocket", "rawsocket"] {
            let files = Files::new();
            let path = files.config(kind, "json");
            let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            std::fs::write(files.0.join("cert.pem"), generated.cert.pem()).unwrap();
            std::fs::write(files.0.join("key.pem"), generated.signing_key.serialize_pem()).unwrap();
            let text = std::fs::read_to_string(&path).unwrap().replace(
                "    serializers: [json]",
                "    serializers: [json]\n    cert: cert.pem\n    key: key.pem",
            );
            std::fs::write(&path, text).unwrap();
            let (mut child, address) = start(&path).await;
            for trusted in [false, true] {
                let mut roots = rustls::RootCertStore::empty();
                if trusted {
                    roots.add(generated.cert.der().clone()).unwrap();
                }
                let tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
                let result = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls))
                    .connect(
                        rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                        tokio::net::TcpStream::connect(&address).await.unwrap(),
                    )
                    .await;
                if !trusted {
                    assert!(result.is_err());
                    continue;
                }
                let stream = result.unwrap();
                let peer = if kind == "rawsocket" {
                    xconn::rawsocket::client_handshake(Box::new(stream), Codec::Json)
                        .await
                        .unwrap()
                } else {
                    use futures_util::StreamExt;
                    let request = tungstenite::ClientRequestBuilder::new(format!("wss://{address}").parse().unwrap())
                        .with_sub_protocol("wamp.2.json");
                    let (ws, _) = tokio_tungstenite::client_async(request, stream).await.unwrap();
                    let (writer, reader) = ws.split();
                    xconn::websocket::WebSocketPeer::new(reader, writer, false)
                };
                let (peer, details) = xconn::joiner::join(
                    peer,
                    "realm",
                    Box::new(Codec::Json),
                    Box::new(AnonymousAuthenticator::default()),
                )
                .await
                .unwrap();
                let session = xconn::session::Session::new(details, peer, Box::new(Codec::Json));
                assert!(
                    session
                        .register("tls.echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                        .send()
                        .await
                        .unwrap()
                        .error
                        .is_none()
                );
                assert_eq!(
                    session.call("tls.echo").arg("trusted").send().await.unwrap().args,
                    Some(vec![Value::Str("trusted".into())])
                );
                session.leave().await.unwrap();
            }
            if kind == "websocket" {
                // Run with isolated native-root settings instead of mutating the
                // environment while other tests may be establishing connections.
                assert!(
                    client(Box::new(Codec::Json))
                        .connect(&format!("wss://{address}"), "realm")
                        .await
                        .is_err()
                );
                let output = tokio::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "websocket_client_uses_native_certificate_roots",
                        "--nocapture",
                    ])
                    .env("XCONN_TEST_WSS_ADDRESS", &address)
                    .env("SSL_CERT_FILE", files.0.join("cert.pem"))
                    .output()
                    .await
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }

            child.kill().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_client_uses_native_certificate_roots() {
    let Ok(address) = std::env::var("XCONN_TEST_WSS_ADDRESS") else {
        return;
    };

    // The trusted certificate is for localhost, not its numeric address.
    assert!(
        client(Box::new(Codec::Json))
            .connect(&format!("wss://{address}"), "realm")
            .await
            .is_err()
    );
    let port = address.rsplit(':').next().unwrap();
    let session = client(Box::new(Codec::Json))
        .connect(&format!("wss://localhost:{port}"), "realm")
        .await
        .unwrap();
    session
        .register(
            "tls.client.echo",
            |inv| async move { RpcResult::new(inv.args, inv.kwargs) },
        )
        .send()
        .await
        .unwrap();
    let result = session.call("tls.client.echo").arg("trusted").send().await.unwrap();
    assert_eq!(result.args, Some(vec![Value::Str("trusted".into())]));
    session.leave().await.unwrap();
}

async fn assert_rpc_stream(caller: &xconn::session::Session, callee: &xconn::session::Session) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let provider = callee.clone();
    let registered = callee
        .register_context("stream", Default::default(), move |_| {
            let provider = provider.clone();
            async move {
                let (reference, mut stream) = provider.offer_stream().await.unwrap();
                tokio::spawn(async move {
                    stream.write_all(b"router stream").await.unwrap();
                    stream.shutdown().await.unwrap();
                    tokio::io::copy(&mut stream, &mut tokio::io::sink()).await.unwrap();
                });
                RpcResult::args(vec![reference])
            }
        })
        .await
        .unwrap();
    assert!(registered.error.is_none());
    let result = caller.call("stream").send().await.unwrap();
    let mut stream = caller.open_stream_argument(&result.args.unwrap()[0]).await.unwrap();
    let mut received = Vec::new();
    stream.read_to_end(&mut received).await.unwrap();
    assert_eq!(received, b"router stream");
}

async fn assert_unassociated_stream_rejected(mut stream: xconn::rawsocket::BoxStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    stream.write_all(b"unassociated").await.unwrap();
    let mut byte = [0];
    assert!(!matches!(
        tokio::time::timeout(Duration::from_secs(1), stream.read(&mut byte))
            .await
            .expect("unassociated stream was not closed"),
        Ok(1)
    ));
}

#[cfg(unix)]
async fn assert_udp_shutdown(mut child: tokio::process::Child, stream: xconn::rawsocket::BoxStream) {
    use tokio::io::AsyncWriteExt;
    use wampproto::messages::goodbye::Goodbye;
    use wampproto::transports::rawsocket::MAX_MESSAGE_LENGTH;
    use xconn::{joiner::join, rawsocket::RawSocketPeer};

    let mut stream = stream;
    stream.write_all(&[0, Codec::Cbor.id()]).await.unwrap();
    let peer = RawSocketPeer::from_stream(stream, MAX_MESSAGE_LENGTH, MAX_MESSAGE_LENGTH);
    let serializer = Box::new(Codec::Cbor);
    let (peer, _) = join(
        peer,
        "realm",
        serializer.clone(),
        Box::new(AnonymousAuthenticator::default()),
    )
    .await
    .unwrap();
    // A completed RPC confirms the router attached the session before shutdown.
    peer.write(
        serializer
            .serialize(&wampproto::messages::call::Call {
                request_id: 1,
                options: Default::default(),
                procedure: "missing".into(),
                payload: wampproto::messages::payload::Payload::default(),
            })
            .unwrap(),
    )
    .await
    .unwrap();
    peer.read().await.unwrap();
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let message = serializer.deserialize(peer.read().await.unwrap()).unwrap();
    let goodbye = message.as_any().downcast_ref::<Goodbye>().unwrap();
    assert_eq!(goodbye.reason, "wamp.close.system_shutdown");
    assert!(child.wait().await.unwrap().success());
}

fn test_client(codec: Codec) -> Client {
    Client::new(Box::new(codec), Box::new(AnonymousAuthenticator::default()))
}

fn quic_test_identity(files: &Files) -> rustls::ClientConfig {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(files.0.join("cert.pem"), generated.cert.pem()).unwrap();
    std::fs::write(files.0.join("key.pem"), generated.signing_key.serialize_pem()).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(generated.cert.der().clone()).unwrap();
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

#[tokio::test]
async fn quic_listener_routes_rpc_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let files = Files::new();
        let path = files.config("quic", "json");
        let config = quic_test_identity(&files);
        let text = std::fs::read_to_string(&path).unwrap().replace(
            "serializers: [json]",
            "serializers: [cbor]\n    cert: cert.pem\n    key: key.pem",
        );
        std::fs::write(&path, text).unwrap();
        let (child, address) = start(&path).await;
        let address: std::net::SocketAddr = address.parse().unwrap();
        let url = format!("quic://localhost:{}", address.port());
        let client = |codec| test_client(codec).with_tls(config.clone());
        let caller = client(Codec::Cbor).connect(&url, "realm").await.unwrap();
        let callee = client(Codec::Cbor).connect(&url, "realm").await.unwrap();
        assert_rpc_stream(&caller, &callee).await;
        assert!(client(Codec::Json).connect(&url, "realm").await.is_err());

        // Use the protocol directly to send invalid stream prefixes and inspect GOODBYE.
        let mut tls = config;
        tls.alpn_protocols = vec![xconn::quic::ALPN.to_vec()];
        let config = quinn::ClientConfig::new(std::sync::Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
        ));
        let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        let connection = endpoint
            .connect_with(config, address, "localhost")
            .unwrap()
            .await
            .unwrap();
        let raw = || async {
            let (send, recv) = connection.open_bi().await.unwrap();
            Box::new(tokio::io::join(recv, send)) as xconn::rawsocket::BoxStream
        };
        assert_unassociated_stream_rejected(raw().await).await;
        #[cfg(unix)]
        assert_udp_shutdown(child, raw().await).await;
        #[cfg(not(unix))]
        {
            let mut child = child;
            child.kill().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn webtransport_routes_rpc_streams_to_quic_using_the_published_certificate_hash() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(15), async {
        let files = Files::new();
        let path = files.config("webtransport", "json");
        let quic_config = quic_test_identity(&files);
        let text = std::fs::read_to_string(&path)
            .unwrap()
            .replace(
                "serializers: [json]",
                "serializers: [cbor]\n    path: /terminal\n    cert_hash_address: 127.0.0.1:0",
            )
            .replace(
                "realms:",
                "  quic:\n    address: 127.0.0.1:0\n    cert: cert.pem\n    key: key.pem\nrealms:",
            );
        std::fs::write(&path, text).unwrap();
        let (child, listeners) = start_listeners(&path).await;
        assert_eq!(listeners.len(), 3);
        assert_eq!(listeners[0].0, "WebTransport");
        assert_eq!(listeners[1].0, "cert-hash");
        assert_eq!(listeners[2].0, "QUIC");
        let endpoint = url::Url::parse(&listeners[0].1).unwrap();
        assert_eq!(endpoint.scheme(), "https");
        assert_eq!(endpoint.path(), "/terminal");
        // The client trusts any certificate from a loopback host, so the call reaches the router.
        let loopback = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args([
                "call",
                "missing",
                "--url",
                endpoint.as_str(),
                "--realm",
                "realm",
                "--serializer",
                "cbor",
            ])
            .env("SSL_CERT_FILE", files.0.join("cert.pem"))
            .output()
            .await
            .unwrap();
        assert_eq!(loopback.status.code(), Some(1));
        let error = String::from_utf8_lossy(&loopback.stderr);
        assert!(error.contains("wamp.error.no_such_procedure"), "{error}");
        let hash_url = url::Url::parse(&listeners[1].1).unwrap();
        let request = |path: &'static str| {
            let addr = (hash_url.host_str().unwrap().to_owned(), hash_url.port().unwrap());
            async move {
                let mut stream = tokio::net::TcpStream::connect((addr.0.as_str(), addr.1)).await.unwrap();
                stream
                    .write_all(
                        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes(),
                    )
                    .await
                    .unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).await.unwrap();
                response
            }
        };
        let response = request("/wt-cert-hash").await;
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"));
        assert!(headers.contains("access-control-allow-origin: *"));
        assert!(headers.contains("cache-control: no-store"));
        assert!(request("/unknown").await.starts_with("HTTP/1.1 404"));
        let encoded = body
            .strip_prefix(r#"{"hash":""#)
            .unwrap()
            .strip_suffix(r#""}"#)
            .unwrap();
        let hash: [u8; 32] = STANDARD.decode(encoded).unwrap().try_into().unwrap();
        let client = |codec| test_client(codec).with_certificate_hashes([hash]);
        assert!(
            client(Codec::Cbor)
                .connect(endpoint.join("/wrong").unwrap().as_str(), "realm")
                .await
                .is_err()
        );
        let caller = client(Codec::Cbor).connect(endpoint.as_str(), "realm").await.unwrap();
        let port = url::Url::parse(&listeners[2].1).unwrap().port().unwrap();
        let callee = test_client(Codec::Json)
            .with_tls(quic_config)
            .connect(&format!("quic://localhost:{port}"), "realm")
            .await
            .unwrap();
        assert_rpc_stream(&caller, &callee).await;
        assert!(client(Codec::Json).connect(endpoint.as_str(), "realm").await.is_err());

        let config = wtransport::ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([wtransport::tls::Sha256Digest::new(hash)])
            .build();
        let client = wtransport::Endpoint::client(config).unwrap();
        let connection = client.connect(endpoint.as_str()).await.unwrap();
        let raw = || async {
            let (send, recv) = connection.open_bi().await.unwrap().await.unwrap();
            Box::new(tokio::io::join(recv, send)) as xconn::rawsocket::BoxStream
        };
        assert_unassociated_stream_rejected(raw().await).await;
        #[cfg(unix)]
        assert_udp_shutdown(child, raw().await).await;
        #[cfg(not(unix))]
        {
            let mut child = child;
            child.kill().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn quic_and_webtransport_listed_on_one_address_share_the_udp_port() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(15), async {
        let files = Files::new();
        let quic_config = quic_test_identity(&files);
        // QUIC and WebTransport share a port when both name it; port 0 never shares.
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let path = files.0.join("config.yaml");
        std::fs::write(
            &path,
            format!(
                "version: '1'\nloglevel: info\nlisten:
  quic:
    address: 127.0.0.1:{port}
    cert: cert.pem
    key: key.pem
  webtransport:
    address: 127.0.0.1:{port}
    cert_hash_address: 127.0.0.1:0
{REALM}"
            ),
        )
        .unwrap();
        let (mut child, listeners) = start_listeners(&path).await;
        let kinds: Vec<_> = listeners.iter().map(|(kind, _)| kind.as_str()).collect();
        assert_eq!(kinds, ["QUIC", "WebTransport", "cert-hash"]);
        assert_eq!(listeners[0].1, format!("quic://127.0.0.1:{port}"));
        assert_eq!(listeners[1].1, format!("https://127.0.0.1:{port}"));

        let hash_url = url::Url::parse(&listeners[2].1).unwrap();
        let mut stream = tokio::net::TcpStream::connect((hash_url.host_str().unwrap(), hash_url.port().unwrap()))
            .await
            .unwrap();
        stream
            .write_all(b"GET /wt-cert-hash HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let (_, body) = response.split_once("\r\n\r\n").unwrap();
        let encoded = body
            .strip_prefix(r#"{"hash":""#)
            .unwrap()
            .strip_suffix(r#""}"#)
            .unwrap();
        let hash: [u8; 32] = STANDARD.decode(encoded).unwrap().try_into().unwrap();

        let callee = test_client(Codec::Json)
            .with_tls(quic_config)
            .connect(&format!("quic://localhost:{port}"), "realm")
            .await
            .unwrap();
        callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let caller = test_client(Codec::Json)
            .with_certificate_hashes([hash])
            .connect(&listeners[1].1, "realm")
            .await
            .unwrap();
        assert_eq!(
            caller.call("echo").arg(5).send().await.unwrap().args.unwrap(),
            vec![Value::Int(5)]
        );
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_on_the_webtransport_address_serves_the_certificate_hash() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(15), async {
        let files = Files::new();
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let path = files.0.join("config.yaml");
        std::fs::write(
            &path,
            format!(
                "version: '1'\nloglevel: info\nlisten:
  websocket: 127.0.0.1:{port}
  webtransport: 127.0.0.1:{port}
{REALM}"
            ),
        )
        .unwrap();
        let (mut child, listeners) = start_listeners(&path).await;
        let kinds: Vec<_> = listeners.iter().map(|(kind, _)| kind.as_str()).collect();
        assert_eq!(kinds, ["WebSocket", "WebTransport"]);

        let request = |request: &'static str| async move {
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        };
        let response = request("GET /wt-cert-hash HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
        assert!(headers.contains("access-control-allow-origin: *"));
        let encoded = body
            .strip_prefix(r#"{"hash":""#)
            .unwrap()
            .strip_suffix(r#""}"#)
            .unwrap();
        let hash: [u8; 32] = STANDARD.decode(encoded).unwrap().try_into().unwrap();

        // WebSocket still answers on the port, and WebTransport presents the certificate.
        let callee = Client::default()
            .connect(&format!("ws://127.0.0.1:{port}"), "realm")
            .await
            .unwrap();
        callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let caller = test_client(Codec::Json)
            .with_certificate_hashes([hash])
            .connect(&listeners[1].1, "realm")
            .await
            .unwrap();
        assert_eq!(
            caller.call("echo").arg(5).send().await.unwrap().args.unwrap(),
            vec![Value::Int(5)]
        );
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

fn management_config(files: &Files) -> PathBuf {
    let path = files.config("websocket", "json");
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{text}{MANAGEMENT}")).unwrap();
    path
}

const MANAGEMENT: &str = "management:
  roles:
    admin:
      - uri: io.xconn.mgmt.
        allow: [call]
    viewer:
      - uri: io.xconn.mgmt.realm.list
        match: exact
        allow: [call]
  users:
    - {authid: admin, role: admin, ticket: admin-secret}
    - {authid: viewer, role: viewer, ticket: viewer-secret}
";

#[test]
fn management_configuration_rejects_anonymous_and_reserved_roles() {
    let files = Files::new();
    let path = management_config(&files);
    let text = std::fs::read_to_string(&path).unwrap().replace("\r\n", "\n");
    let validate = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(["validate", "--config"])
            .arg(&path)
            .output()
            .unwrap()
    };
    assert!(validate().status.success());
    std::fs::write(
        &path,
        text.replace(
            "management:\n  roles:",
            "management:\n  anonymous_role: admin\n  roles:",
        ),
    )
    .unwrap();
    let rejected = validate();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unknown field `anonymous_role`"));

    std::fs::write(
        &path,
        text.replace("    admin:\n", "    trusted:\n")
            .replace("role: admin", "role: trusted"),
    )
    .unwrap();
    let rejected = validate();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("reserved for the internal management session"));
}

#[tokio::test]
async fn executable_exposes_management_only_to_authorized_roles() {
    use wampproto::authenticators::ticket::TicketAuthenticator;
    use xconn::management::{KILL_SESSION, LIST_REALMS, LIST_SESSIONS, REALM};

    tokio::time::timeout(Duration::from_secs(10), async {
        let files = Files::new();
        let path = management_config(&files);
        let (mut child, address) = start(&path).await;
        let url = format!("ws://{address}");
        let ticket_client = |authid, ticket| {
            Client::new(
                Box::new(Codec::Json),
                Box::new(TicketAuthenticator::new(authid, ticket, Default::default())),
            )
        };
        assert!(client(Box::new(Codec::Json)).connect(&url, REALM).await.is_err());
        assert!(ticket_client("admin", "wrong").connect(&url, REALM).await.is_err());

        // The client proposes anonymous first. Only ticket is configured for this realm.
        {
            use futures_util::{SinkExt, StreamExt};
            use wampproto::messages::{challenge::Challenge, welcome::Welcome};

            let request = tungstenite::ClientRequestBuilder::new(url.parse().unwrap())
                .with_sub_protocol("wamp.2.json");
            let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
            socket
                .send(tungstenite::Message::Text(
                    r#"[1,"io.xconn.mgmt",{"authid":"admin","authmethods":["anonymous","ticket"],"roles":{"caller":{}}}]"#
                        .into(),
                ))
                .await
                .unwrap();
            let serializer = Box::new(Codec::Json);
            let reply = socket.next().await.unwrap().unwrap().into_data().to_vec();
            let challenge = serializer.deserialize(reply).unwrap();
            assert_eq!(challenge.as_any().downcast_ref::<Challenge>().unwrap().auth_method, "ticket");
            socket
                .send(tungstenite::Message::Text(r#"[5,"admin-secret",{}]"#.into()))
                .await
                .unwrap();
            let reply = socket.next().await.unwrap().unwrap().into_data().to_vec();
            assert!(serializer.deserialize(reply).unwrap().as_any().is::<Welcome>());
            socket.close(None).await.unwrap();
        }

        let viewer = ticket_client("viewer", "viewer-secret")
            .connect(&url, REALM)
            .await
            .unwrap();
        let listed = viewer.call(LIST_REALMS).send().await.unwrap();
        let realms = listed.args.unwrap();
        let Value::List(realms) = &realms[0] else {
            panic!("expected a realm list");
        };
        assert!(realms.contains(&Value::Str("realm".into())));
        assert!(realms.contains(&Value::Str(REALM.into())));

        let user = client(Box::new(Codec::Json))
            .connect(&url, "realm")
            .await
            .unwrap();
        let user_id = user.details().id();
        let denied = viewer.call(KILL_SESSION).arg("realm").arg(user_id).send().await.unwrap();
        assert_eq!(denied.error.unwrap().uri, "wamp.error.not_authorized");

        let admin = ticket_client("admin", "admin-secret")
            .connect(&url, REALM)
            .await
            .unwrap();
        let listed = admin
            .call(LIST_SESSIONS).arg("realm").send()
            .await
            .unwrap();
        assert_eq!(listed.kwargs.unwrap()["total"], Value::Int(1));
        let self_kill = admin.call(KILL_SESSION).arg(REALM).arg(admin.details().id());
        assert_eq!(
            self_kill.send().await.unwrap().error.unwrap().uri,
            "wamp.error.invalid_argument"
        );
        assert!(admin.call(KILL_SESSION).arg("realm").arg(user_id).send().await.unwrap().error.is_none());
        user.wait_disconnect().await;
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn management_procedures_are_absent_when_disabled() {
    use wampproto::authenticators::ticket::TicketAuthenticator;
    use xconn::management::REALM;

    tokio::time::timeout(Duration::from_secs(10), async {
        let files = Files::new();
        let path = files.config("websocket", "json");
        let (mut child, address) = start(&path).await;
        let admin = Client::new(
            Box::new(Codec::Json),
            Box::new(TicketAuthenticator::new("admin", "admin-secret", Default::default())),
        );
        assert!(admin.connect(&format!("ws://{address}"), REALM).await.is_err());
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn management_provisions_and_removes_realms() {
    use futures_util::{SinkExt, StreamExt};
    use wampproto::{
        authenticators::ticket::TicketAuthenticator,
        messages::{abort::Abort, challenge::Challenge},
    };
    use xconn::management::{CREATE_REALM, REALM, REMOVE_REALM};

    tokio::time::timeout(Duration::from_secs(10), async {
        let files = Files::new();
        let path = management_config(&files);
        let (mut child, address) = start(&path).await;
        let url = format!("ws://{address}");
        let ticket_client = |authid, ticket| {
            Client::new(
                Box::new(Codec::Json),
                Box::new(TicketAuthenticator::new(authid, ticket, Default::default())),
            )
        };
        let admin = ticket_client("admin", "admin-secret")
            .connect(&url, REALM)
            .await
            .unwrap();
        let viewer = ticket_client("viewer", "viewer-secret")
            .connect(&url, REALM)
            .await
            .unwrap();
        let realm = "test.created";
        let spec: Value = serde_saphyr::from_str(
            r#"
roles:
  member:
    - uri: echo
      match: exact
      allow: [call, register]
users:
  - authid: member
    role: member
    ticket: member-secret
"#,
        )
        .unwrap();

        assert_eq!(
            viewer
                .call(CREATE_REALM)
                .arg(realm)
                .arg(spec.clone())
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.not_authorized"
        );
        assert_eq!(
            admin
                .call(REMOVE_REALM)
                .arg("realm")
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.no_such_realm"
        );
        for invalid in [REALM, "", ".realm", "realm.", "a..b", "a b", "a#b"] {
            assert_eq!(
                admin
                    .call(REMOVE_REALM)
                    .arg(invalid)
                    .send()
                    .await
                    .unwrap()
                    .error
                    .unwrap()
                    .uri,
                "wamp.error.invalid_argument"
            );
        }
        assert_eq!(
            admin
                .call(CREATE_REALM)
                .arg(realm)
                .arg(Value::Null)
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.invalid_argument"
        );
        assert!(
            admin
                .call(CREATE_REALM)
                .arg(realm)
                .arg(spec.clone())
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        assert_eq!(
            admin
                .call(CREATE_REALM)
                .arg(realm)
                .arg(spec.clone())
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.already_exists"
        );
        assert!(ticket_client("member", "wrong").connect(&url, realm).await.is_err());
        let member = ticket_client("member", "member-secret")
            .connect(&url, realm)
            .await
            .unwrap();
        assert!(
            member
                .register("echo", |_| async { RpcResult::arg("ok") })
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        assert_eq!(
            member.call("echo").send().await.unwrap().args,
            Some(vec![Value::Str("ok".into())])
        );
        assert_eq!(
            viewer
                .call(REMOVE_REALM)
                .arg(realm)
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.not_authorized"
        );
        let request = tungstenite::ClientRequestBuilder::new(url.parse().unwrap()).with_sub_protocol("wamp.2.json");
        let (mut pending, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        pending
            .send(tungstenite::Message::Text(
                r#"[1,"test.created",{"authid":"member","authmethods":["ticket"],"roles":{"caller":{}}}]"#.into(),
            ))
            .await
            .unwrap();
        let serializer = Box::new(Codec::Json);
        let reply = pending.next().await.unwrap().unwrap().into_data().to_vec();
        assert!(serializer.deserialize(reply).unwrap().as_any().is::<Challenge>());

        assert!(
            admin
                .call(REMOVE_REALM)
                .arg(realm)
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        member.wait_disconnect().await;
        assert!(
            ticket_client("member", "member-secret")
                .connect(&url, realm)
                .await
                .is_err()
        );
        assert_eq!(
            admin
                .call(REMOVE_REALM)
                .arg(realm)
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.no_such_realm"
        );
        assert!(
            admin
                .call(CREATE_REALM)
                .arg(realm)
                .arg(spec.clone())
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        pending
            .send(tungstenite::Message::Text(r#"[5,"member-secret",{}]"#.into()))
            .await
            .unwrap();
        let reply = pending.next().await.unwrap().unwrap().into_data().to_vec();
        let message = serializer.deserialize(reply).unwrap();
        let abort = message
            .as_any()
            .downcast_ref::<Abort>()
            .expect("stale handshake must abort");
        assert_eq!(abort.reason, "wamp.error.no_such_realm");

        assert!(
            ticket_client("member", "member-secret")
                .connect(&url, realm)
                .await
                .is_ok()
        );
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn iam_accounts_sign_up_and_sign_in_with_a_key_or_password() {
    use std::collections::HashMap;
    use wampproto::authenticators::{
        authenticator::ClientAuthenticator, cryptosign::CryptoSignAuthenticator, wampcra::WAMPCRAAuthenticator,
    };

    tokio::time::timeout(Duration::from_secs(30), async {
        let files = Files::new();
        let path = files.0.join("config.yaml");
        std::fs::write(
            &path,
            "version: '1'
listen:
  websocket: {address: '127.0.0.1:0', serializers: [json]}
realms:
  realm:
    disclose_caller: true
    anonymous_role: anonymous
    roles:
      anonymous:
        - {uri: io.xconn.iam.account.create, match: exact, allow: [call]}
        - {uri: io.xconn.iam.account.verify, match: exact, allow: [call]}
        - {uri: test.email.send, match: exact, allow: [register]}
      user:
        - {uri: io.xconn.iam., allow: [call]}
      password:
        - {uri: io.xconn.iam.account.login, match: exact, allow: [call]}
        - {uri: io.xconn.iam.account.login.verify, match: exact, allow: [call]}
        - {uri: io.xconn.iam.account.get, match: exact, allow: [call]}
iam:
  realm: realm
  role: user
  password_role: password
  store: {sqlite: iam.db}
  sender: {procedure: test.email.send}
",
        )
        .unwrap();
        let (_child, address) = start(&path).await;
        let url = format!("ws://{address}");
        let connect = |authenticator: Box<dyn ClientAuthenticator>| {
            let url = url.clone();
            async move {
                Client::new(Box::new(Codec::Json), authenticator)
                    .connect(&url, "realm")
                    .await
            }
        };

        let mailer = connect(Box::<AnonymousAuthenticator>::default()).await.unwrap();
        let (codes, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        let registration = mailer
            .register("test.email.send", move |invocation| {
                let _ = codes.send(invocation.args);
                async { RpcResult::default() }
            })
            .send()
            .await
            .unwrap();
        assert!(registration.error.is_none());

        let email = "alice@example.com";
        let password = "Correct-horse1";
        let created = mailer
            .call("io.xconn.iam.account.create")
            .args(vec![email.into(), "Alice".into(), password.into()])
            .send()
            .await
            .unwrap();
        assert!(created.error.is_none(), "{:?}", created.error);
        let message = inbox.recv().await.unwrap();
        let [Value::Str(to), Value::Str(code), Value::Str(purpose)] = message.as_slice() else {
            panic!("expected to, code and purpose");
        };
        assert_eq!((to.as_str(), purpose.as_str()), (email, "verify"));

        let signer = || Box::new(CryptoSignAuthenticator::try_new("", &"42".repeat(32), HashMap::new()).unwrap());
        let Value::Str(key) = signer().auth_extra()["pubkey"].clone() else {
            panic!("expected a public key");
        };
        assert!(connect(signer()).await.is_err(), "a key works only once verified");
        let verified = mailer
            .call("io.xconn.iam.account.verify")
            .args(vec![email.into(), code.clone().into(), key.into()])
            .send()
            .await
            .unwrap();
        assert!(verified.error.is_none(), "{:?}", verified.error);

        let by_key = connect(signer()).await.unwrap();
        assert_eq!(by_key.details().authid(), email);
        assert_eq!(by_key.details().auth_role(), "user");
        let account = by_key.call("io.xconn.iam.account.get").send().await.unwrap();
        assert!(account.error.is_none(), "{:?}", account.error);

        let cra = |secret: &str| Box::new(WAMPCRAAuthenticator::new("Alice@Example.com", secret, HashMap::new()));
        let by_password = connect(cra(password)).await.unwrap();
        assert_eq!(by_password.details().authid(), email);
        assert_eq!(by_password.details().auth_role(), "password");
        let denied = by_password.call("io.xconn.iam.account.get").send().await.unwrap();
        assert!(denied.error.is_some(), "a password alone reaches no account data");
        let login = by_password
            .call("io.xconn.iam.account.login")
            .args(vec![email.into()])
            .send()
            .await
            .unwrap();
        assert!(login.error.is_none(), "{:?}", login.error);
        let Value::Str(code) = inbox.recv().await.unwrap()[1].clone() else {
            panic!("expected a login code");
        };
        let second = || Box::new(CryptoSignAuthenticator::try_new("", &"44".repeat(32), HashMap::new()).unwrap());
        let Value::Str(second_key) = second().auth_extra()["pubkey"].clone() else {
            panic!("expected a public key");
        };
        let issued = by_password
            .call("io.xconn.iam.account.login.verify")
            .args(vec![email.into(), code.into(), second_key.into()])
            .send()
            .await
            .unwrap();
        assert!(issued.error.is_none(), "{:?}", issued.error);
        assert_eq!(connect(second()).await.unwrap().details().auth_role(), "user");
        assert!(connect(cra("Wrong-horse1")).await.is_err());
        let stranger = Box::new(CryptoSignAuthenticator::try_new("", &"43".repeat(32), HashMap::new()).unwrap());
        assert!(connect(stranger).await.is_err());
        assert!(files.0.join("iam.db").exists());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn iam_services_look_up_grant_role_keys_and_hear_deletions() {
    use std::collections::HashMap;
    use wampproto::authenticators::{
        authenticator::ClientAuthenticator, cryptosign::CryptoSignAuthenticator, ticket::TicketAuthenticator,
    };

    tokio::time::timeout(Duration::from_secs(30), async {
        let files = Files::new();
        let path = files.0.join("config.yaml");
        std::fs::write(
            &path,
            "version: '1'
listen:
  websocket: {address: '127.0.0.1:0', serializers: [json]}
realms:
  realm:
    disclose_caller: true
    anonymous_role: anonymous
    roles:
      anonymous:
        - {uri: io.xconn.iam.account.create, match: exact, allow: [call]}
        - {uri: io.xconn.iam.account.verify, match: exact, allow: [call]}
        - {uri: test.email.send, match: exact, allow: [register]}
      user:
        - {uri: io.xconn.iam., allow: [call]}
      backend:
        - {uri: io.xconn.iam., allow: [call, subscribe]}
      share:
        - {uri: io.xconn.iam., allow: [call]}
      files:
        - {uri: io.xconn.iam.principal., allow: [call]}
    users:
      - {authid: backend, role: backend, ticket: backend-secret}
iam:
  realm: realm
  role: user
  service_role: backend
  key_roles: [share, files]
  sender: {procedure: test.email.send}
  resources:
    key_roles: [files]
    roles:
      owner: []
      admin: []
      member: []
      resource: [{uri: io.xconn.iam.resource.access.keys, match: exact, allow: [call]}]
      files: []
",
        )
        .unwrap();
        let (_child, address) = start(&path).await;
        let url = format!("ws://{address}");
        let connect = |authenticator: Box<dyn ClientAuthenticator>, realm: String| {
            let url = url.clone();
            async move {
                Client::new(Box::new(Codec::Json), authenticator)
                    .connect(&url, &realm)
                    .await
            }
        };
        let signer =
            |byte: &str| Box::new(CryptoSignAuthenticator::try_new("", &byte.repeat(32), HashMap::new()).unwrap());
        let public_key = |byte: &str| match signer(byte).auth_extra()["pubkey"].clone() {
            Value::Str(key) => key,
            _ => panic!("expected a public key"),
        };
        async fn call(
            session: &xconn::session::Session,
            uri: &str,
            args: Vec<Value>,
        ) -> std::result::Result<Value, String> {
            let reply = session.call(uri).args(args).send().await.unwrap();
            match reply.error {
                Some(error) => Err(error.uri),
                None => Ok(reply.args.unwrap_or_default().into_iter().next().unwrap_or(Value::Null)),
            }
        }
        let field = |value: &Value, name: &str| match value {
            Value::Dict(fields) => fields[name].clone(),
            _ => panic!("expected a dict"),
        };

        let mailer = connect(Box::<AnonymousAuthenticator>::default(), "realm".into())
            .await
            .unwrap();
        let (codes, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        mailer
            .register("test.email.send", move |invocation| {
                let _ = codes.send(invocation.args);
                async { RpcResult::default() }
            })
            .send()
            .await
            .unwrap();
        let email = "alice@example.com";
        call(
            &mailer,
            "io.xconn.iam.account.create",
            vec![email.into(), "Alice".into()],
        )
        .await
        .unwrap();
        let Value::Str(code) = inbox.recv().await.unwrap()[1].clone() else {
            panic!("expected a code");
        };
        call(
            &mailer,
            "io.xconn.iam.account.verify",
            vec![email.into(), code.into(), public_key("41").into()],
        )
        .await
        .unwrap();
        let alice = connect(signer("41"), "realm".into()).await.unwrap();
        let machine = call(
            &alice,
            "io.xconn.iam.resource.create",
            vec!["laptop".into(), "machine-1".into(), public_key("51").into()],
        )
        .await
        .unwrap();
        let realm = match field(&machine, "realm") {
            Value::Str(realm) => realm,
            _ => panic!("expected a realm"),
        };

        let backend = connect(
            Box::new(TicketAuthenticator::new("backend", "backend-secret", HashMap::new())),
            "realm".into(),
        )
        .await
        .unwrap();
        let found = call(
            &backend,
            "io.xconn.iam.resource.lookup",
            vec![Value::Null, "machine-1".into()],
        )
        .await
        .unwrap();
        assert_eq!(field(&found, "realm"), Value::Str(realm.clone()));
        assert_eq!(
            call(
                &alice,
                "io.xconn.iam.resource.lookup",
                vec![Value::Null, "machine-1".into()]
            )
            .await,
            Err("io.xconn.error.user_not_authorized".into())
        );
        let key = call(&backend, "io.xconn.iam.principal.lookup", vec![public_key("41").into()])
            .await
            .unwrap();
        assert_eq!(field(&field(&key, "account"), "email"), Value::Str(email.into()));
        let resources = call(&backend, "io.xconn.iam.resource.list", vec![email.into()])
            .await
            .unwrap();
        assert!(matches!(resources, Value::List(list) if list.len() == 1));

        let grant = |role: &'static str, byte: &'static str| {
            call(
                &backend,
                "io.xconn.iam.principal.grant",
                vec![email.into(), public_key(byte).into(), Value::Null, role.into()],
            )
        };
        assert_eq!(
            grant("user", "61").await,
            Err("io.xconn.error.user_not_authorized".into())
        );
        let granted = grant("share", "62").await.unwrap();
        assert_eq!(field(&granted, "role"), Value::Str("share".into()));
        grant("share", "63").await.unwrap();

        let share = connect(signer("62"), "realm".into()).await.unwrap();
        assert_eq!(share.details().authid(), email);
        assert_eq!(share.details().auth_role(), "share");
        assert!(
            call(&share, "io.xconn.iam.account.get", vec![]).await.is_ok(),
            "it reads its own account, as its role's permissions allow"
        );
        assert_eq!(
            call(&share, "io.xconn.iam.account.update", vec!["Mallory".into()]).await,
            Err("io.xconn.error.user_not_authorized".into()),
            "but changing it needs the account role"
        );
        assert_eq!(
            call(&share, "io.xconn.iam.principal.delete", vec![public_key("63").into()]).await,
            Err("io.xconn.error.user_not_authorized".into()),
            "only its own key"
        );
        let refused = connect(signer("62"), realm.clone()).await.unwrap_err().to_string();
        assert!(
            !refused.contains("resource_offline"),
            "denied before the realm: {refused}"
        );
        let offline = connect(signer("41"), realm.clone()).await.unwrap_err().to_string();
        assert!(offline.contains("resource_offline"), "{offline}");

        // A key role let into resources joins its account's, with its own role.
        grant("files", "65").await.unwrap();
        let machine_signer =
            Box::new(CryptoSignAuthenticator::try_new("machine-1", &"51".repeat(32), HashMap::new()).unwrap());
        let laptop = connect(machine_signer, realm.clone()).await.unwrap();
        let files = connect(signer("65"), realm.clone()).await.unwrap();
        assert_eq!(files.details().authid(), email);
        assert_eq!(files.details().auth_role(), "files");
        let listed = |with_key_roles: bool| {
            let kwargs = HashMap::from([("key_roles".to_owned(), Value::Bool(with_key_roles))]);
            let laptop = laptop.clone();
            async move {
                let reply = laptop
                    .call("io.xconn.iam.resource.access.keys")
                    .kwargs(kwargs)
                    .send()
                    .await
                    .unwrap();
                match reply.args.unwrap_or_default().into_iter().next() {
                    Some(Value::List(entries)) => entries,
                    other => panic!("expected a list: {other:?}"),
                }
            }
        };
        let roles = |entries: &[Value]| entries.iter().map(|entry| field(entry, "authrole")).collect::<Vec<_>>();
        assert_eq!(
            roles(&listed(false).await),
            [Value::Str("owner".into())],
            "left out for a resource that doesn't ask"
        );
        let entries = listed(true).await;
        assert_eq!(
            roles(&entries),
            [Value::Str("owner".into()), Value::Str("files".into())]
        );
        assert_eq!(
            field(&entries[1], "authorized_keys"),
            Value::List(vec![public_key("65").into()]),
            "only the files key, not the share keys"
        );
        files.leave().await.unwrap();
        laptop.leave().await.unwrap();
        // Replacing or removing a key ends its sessions, this one included, so the reply may not arrive.
        let rotate = vec![public_key("62").into(), public_key("64").into()];
        let _ = share.call("io.xconn.iam.principal.rotate").args(rotate).send().await;
        assert!(connect(signer("62"), "realm".into()).await.is_err());
        let rotated = connect(signer("64"), "realm".into()).await.unwrap();
        assert_eq!(rotated.details().auth_role(), "share", "rotation keeps the role");
        let own_key = public_key("64").to_uppercase();
        let _ = rotated
            .call("io.xconn.iam.principal.delete")
            .args(vec![own_key.into()])
            .send()
            .await;
        assert!(connect(signer("64"), "realm".into()).await.is_err());

        let (deleted, mut deletions) = tokio::sync::mpsc::unbounded_channel();
        backend
            .subscribe("io.xconn.iam.resource.on_delete", move |event| {
                let _ = deleted.send(event.args);
                async {}
            })
            .send()
            .await
            .unwrap();
        call(&alice, "io.xconn.iam.resource.delete", vec![field(&machine, "id")])
            .await
            .unwrap();
        let event = deletions.recv().await.unwrap();
        assert_eq!(field(&event[0], "authid"), Value::Str("machine-1".into()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn resource_realms_open_while_their_machine_is_connected() {
    use std::collections::HashMap;
    use wampproto::authenticators::{
        authenticator::ClientAuthenticator, cryptosign::CryptoSignAuthenticator, ticket::TicketAuthenticator,
    };

    tokio::time::timeout(Duration::from_secs(40), async {
        let files = Files::new();
        let path = files.0.join("config.yaml");
        std::fs::write(
            &path,
            "version: '1'
listen:
  websocket: {address: '127.0.0.1:0', serializers: [json]}
realms:
  realm:
    disclose_caller: true
    anonymous_role: anonymous
    roles:
      anonymous:
        - {uri: io.xconn.iam.account.create, match: exact, allow: [call]}
        - {uri: io.xconn.iam.account.verify, match: exact, allow: [call]}
        - {uri: test.email.send, match: exact, allow: [register]}
        - {uri: test.ticket.check, match: exact, allow: [register]}
        - {uri: test.share.authorize, match: exact, allow: [register]}
      user:
        - {uri: io.xconn.iam., allow: [call]}
      files: []
      backend: []
iam:
  realm: realm
  role: user
  service_role: backend
  key_roles: [files]
  sender: {procedure: test.email.send}
  resources:
    grace: 1
    ticket: test.ticket.check
    forward: [test.share.authorize]
    meta_api: true
    key_roles: [files]
    roles:
      owner: [{uri: app., allow: [call]}]
      admin: [{uri: app., allow: [call]}]
      member: [{uri: app., allow: [call]}]
      resource:
        - {uri: app., allow: [register]}
        - {uri: io.xconn.iam.resource.access.keys, match: exact, allow: [call]}
        - {uri: test.share.authorize, match: exact, allow: [call]}
        - {uri: wamp.session.on_leave, match: exact, allow: [subscribe]}
      guest: [{uri: app.echo, match: exact, allow: [call]}]
      files: [{uri: app.echo, match: exact, allow: [call]}]
",
        )
        .unwrap();
        let (_child, address) = start(&path).await;
        let url = format!("ws://{address}");
        let connect = |authenticator: Box<dyn ClientAuthenticator>, realm: String| {
            let url = url.clone();
            async move {
                Client::new(Box::new(Codec::Json), authenticator)
                    .connect(&url, &realm)
                    .await
            }
        };
        let signer = |authid: &str, byte: &str| {
            Box::new(CryptoSignAuthenticator::try_new(authid, &byte.repeat(32), HashMap::new()).unwrap())
        };
        let public_key = |byte: &str| match signer("", byte).auth_extra()["pubkey"].clone() {
            Value::Str(key) => key,
            _ => panic!("expected a public key"),
        };
        let call = |session: xconn::session::Session, uri: &'static str, args: Vec<Value>| async move {
            let reply = session.call(uri).args(args).send().await.unwrap();
            match reply.error {
                Some(error) => Err(error.uri),
                None => Ok(reply.args.unwrap_or_default().into_iter().next().unwrap_or(Value::Null)),
            }
        };

        let mailer = connect(Box::<AnonymousAuthenticator>::default(), "realm".into())
            .await
            .unwrap();
        let (codes, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        mailer
            .register("test.email.send", move |invocation| {
                let _ = codes.send(invocation.args);
                async { RpcResult::default() }
            })
            .send()
            .await
            .unwrap();
        mailer
            .register("test.ticket.check", |invocation| async move {
                let [Value::Str(authid), Value::Str(ticket), _realm] = invocation.args.as_slice() else {
                    return RpcResult::error("test.error.args");
                };
                let role = match ticket.as_str() {
                    "guest" | "owner" | "files" => ticket.clone(),
                    _ => return RpcResult::error("test.error.ticket"),
                };
                RpcResult::arg(Value::Dict(HashMap::from([
                    ("authid".into(), Value::Str(authid.clone())),
                    ("authrole".into(), Value::Str(role)),
                ])))
            })
            .send()
            .await
            .unwrap();
        mailer
            .register("test.share.authorize", |invocation| async move {
                RpcResult::arg(invocation.details.get("forward_for").cloned().unwrap_or(Value::Null))
            })
            .send()
            .await
            .unwrap();
        let ticket = |ticket: &str| Box::new(TicketAuthenticator::new("link-1", ticket, HashMap::new()));
        for (email, byte) in [("alice@example.com", "a1"), ("bob@example.com", "b1")] {
            call(
                mailer.clone(),
                "io.xconn.iam.account.create",
                vec![email.into(), "User".into()],
            )
            .await
            .unwrap();
            let Value::Str(code) = inbox.recv().await.unwrap()[1].clone() else {
                panic!("expected a code");
            };
            let args = vec![email.into(), code.into(), public_key(byte).into()];
            call(mailer.clone(), "io.xconn.iam.account.verify", args).await.unwrap();
        }

        let alice = connect(signer("", "a1"), "realm".into()).await.unwrap();
        let args = vec!["laptop".into(), "machine-1".into(), public_key("c1").into()];
        let Value::Dict(laptop) = call(alice.clone(), "io.xconn.iam.resource.create", args).await.unwrap() else {
            panic!("expected a resource");
        };
        let (Value::Str(realm), Value::Str(id)) = (laptop["realm"].clone(), laptop["id"].clone()) else {
            panic!("expected a realm and ID");
        };

        let offline = connect(signer("", "a1"), realm.clone()).await.unwrap_err();
        assert!(offline.to_string().contains("resource_offline"), "{offline}");
        assert!(connect(signer("intruder", "d1"), realm.clone()).await.is_err());
        let typo = connect(signer("", "a1"), "not-a-resource".into()).await.unwrap_err();
        assert!(typo.to_string().contains("no_such_realm"), "{typo}");

        let early = connect(ticket("guest"), realm.clone()).await.unwrap_err();
        assert!(early.to_string().contains("resource_offline"), "{early}");
        let machine = connect(signer("machine-1", "c1"), realm.clone()).await.unwrap();
        assert_eq!(machine.details().auth_role(), "resource");
        machine
            .register("app.echo", |invocation| async move { RpcResult::args(invocation.args) })
            .send()
            .await
            .unwrap();
        let Value::List(forward_for) = call(machine.clone(), "test.share.authorize", vec![]).await.unwrap() else {
            panic!("expected forward_for");
        };
        let Value::Dict(caller) = &forward_for[0] else {
            panic!("expected the caller");
        };
        assert_eq!(caller["authid"], "machine-1".into());
        assert_eq!(caller["authrole"], "resource".into());
        assert_eq!(caller["realm"], realm.clone().into());
        let keys = call(machine.clone(), "io.xconn.iam.resource.access.keys", vec![])
            .await
            .unwrap();
        assert!(format!("{keys:?}").contains("alice@example.com"), "{keys:?}");

        let (left, mut leaves) = tokio::sync::mpsc::unbounded_channel();
        machine
            .subscribe("wamp.session.on_leave", move |event| {
                let _ = left.send(event.args);
                async {}
            })
            .send()
            .await
            .unwrap();
        let guest = connect(ticket("guest"), realm.clone()).await.unwrap();
        assert_eq!(guest.details().auth_role(), "guest");
        let guest_id = guest.details().id();
        assert_eq!(
            call(guest.clone(), "app.echo", vec!["hi".into()]).await,
            Ok("hi".into())
        );
        guest.leave().await.unwrap();
        let left = leaves.recv().await.unwrap();
        assert_eq!(left.first(), Some(&Value::Int(guest_id)), "{left:?}");
        assert!(connect(ticket("wrong"), realm.clone()).await.is_err());
        let posing = Box::new(TicketAuthenticator::new("alice@example.com", "guest", HashMap::new()));
        assert!(
            connect(posing, realm.clone()).await.is_err(),
            "a guest can't pose as an account"
        );
        assert!(
            connect(ticket("owner"), realm.clone()).await.is_err(),
            "a ticket gives no account role"
        );
        assert!(connect(ticket("files"), realm.clone()).await.is_err(), "nor a key role");

        let owner = connect(signer("", "a1"), realm.clone()).await.unwrap();
        assert_eq!(owner.details().auth_role(), "owner");
        assert_eq!(
            call(owner.clone(), "app.echo", vec!["hi".into()]).await,
            Ok("hi".into())
        );
        let outsider = connect(signer("", "b1"), realm.clone()).await.unwrap_err();
        assert!(!outsider.to_string().contains("resource_offline"), "{outsider}");

        let args = vec![id.clone().into(), "bob@example.com".into(), "member".into()];
        call(alice.clone(), "io.xconn.iam.resource.access.set", args)
            .await
            .unwrap();
        let bob = connect(signer("", "b1"), realm.clone()).await.unwrap();
        assert_eq!(bob.details().auth_role(), "member");
        let args = vec![id.clone().into(), "bob@example.com".into()];
        call(alice.clone(), "io.xconn.iam.resource.access.revoke", args)
            .await
            .unwrap();
        bob.wait_disconnect().await;
        assert!(connect(signer("", "b1"), realm.clone()).await.is_err());

        let args = vec![id.clone().into(), "bob@example.com".into(), "admin".into()];
        call(alice.clone(), "io.xconn.iam.resource.invite.create", args)
            .await
            .unwrap();
        let mail = inbox.recv().await.unwrap();
        assert_eq!(mail, vec!["bob@example.com".into(), Value::Null, "invite".into()]);
        let bob = connect(signer("", "b1"), "realm".into()).await.unwrap();
        let Value::List(received) = call(bob.clone(), "io.xconn.iam.resource.invite.received", vec![])
            .await
            .unwrap()
        else {
            panic!("expected invites");
        };
        let Value::Dict(invite) = &received[0] else {
            panic!("expected an invite");
        };
        assert_eq!(invite["inviter_email"], "alice@example.com".into());
        let args = vec![invite["id"].clone(), true.into()];
        call(bob.clone(), "io.xconn.iam.resource.invite.respond", args)
            .await
            .unwrap();
        let bob = connect(signer("", "b1"), realm.clone()).await.unwrap();
        assert_eq!(bob.details().auth_role(), "admin");

        machine.leave().await.unwrap();
        owner.wait_disconnect().await;
        let closed = connect(signer("", "a1"), realm.clone()).await.unwrap_err();
        assert!(closed.to_string().contains("resource_offline"), "{closed}");
        let machine = connect(signer("machine-1", "c1"), realm.clone()).await;
        assert!(machine.is_ok(), "the machine reopens it");

        // Distinguish a deleted realm from an authentication failure.
        call(alice.clone(), "io.xconn.iam.resource.delete", vec![id.into()])
            .await
            .unwrap();
        machine.unwrap().wait_disconnect().await;
        let deleted = connect(signer("machine-1", "c1"), realm.clone()).await.unwrap_err();
        assert!(deleted.to_string().contains("resource_not_found"), "{deleted}");
        let owner = connect(signer("", "a1"), realm).await.unwrap_err();
        assert!(owner.to_string().contains("resource_not_found"), "{owner}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn call_output_respects_quiet_and_omits_timing_on_failure() {
    let files = Files::new();
    let (mut child, address) = start(&files.config("websocket", "msgpack")).await;
    let url = format!("ws://{address}");
    let callee = Client::default().connect(&url, "realm").await.unwrap();
    callee
        .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
        .send()
        .await
        .unwrap();

    for (flags, printed) in [
        (&[][..], true),
        (&["--quiet"][..], false),
        (&["--quiet", "--in-flight", "2"][..], false),
    ] {
        let mut args = vec![
            "call", "echo", "hello", "--repeat", "3", "--realm", "realm", "--url", &url,
        ];
        args.extend_from_slice(flags);
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(args)
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(!output.stdout.is_empty(), printed);
        assert!(output.stderr.is_empty());
    }

    let failed = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .args(["call", "missing", "--time", "--realm", "realm", "--url", &url])
        .output()
        .await
        .unwrap();
    assert!(!failed.status.success());
    let error = String::from_utf8_lossy(&failed.stderr);
    assert!(error.contains("no_such_procedure"), "{error}");
    assert!(!error.contains("RPC/s"), "{error}");

    callee.leave().await.unwrap();
    child.kill().await.unwrap();
}

#[tokio::test]
async fn publish_reports_throughput_with_and_without_acknowledgements() {
    let files = Files::new();
    let (mut router, address) = start(&files.config("websocket", "msgpack")).await;
    let url = format!("ws://{address}");
    let subscriber = Client::default().connect(&url, "realm").await.unwrap();
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    subscriber
        .subscribe("events", move |event| {
            tx.send(event.args).unwrap();
            std::future::ready(())
        })
        .await
        .unwrap();

    let publish = || {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"));
        command.args(["publish", "events", "7", "--realm", "realm", "--url", &url]);
        command
    };
    for flags in [&["--in-flight", "4"][..], &["--no-ack"]] {
        let output = publish()
            .args([
                "--time",
                "--sessions",
                "2",
                "--max-concurrent-sessions",
                "2",
                "--repeat",
                "11",
            ])
            .args(flags)
            .output()
            .await
            .unwrap();
        let summary = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{summary}");
        assert!(output.stdout.is_empty());
        assert!(summary.contains("Publications:    22\n"), "{summary}");
        assert!(summary.contains("Publish time:"));
        assert!(summary.contains("Publications/s:"));
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..22 {
                assert_eq!(events.recv().await.unwrap(), [Value::Int(7)]);
            }
        })
        .await
        .unwrap();
    }

    let output = publish().output().await.unwrap();
    assert!(output.status.success());
    assert!(output.stdout.is_empty() && output.stderr.is_empty());
    let invalid = publish().args(["--no-ack", "--in-flight", "2"]).output().await.unwrap();
    assert_eq!(invalid.status.code(), Some(2));
    subscriber.leave().await.unwrap();
    router.kill().await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "release RSS experiment with 10,000 TCP sessions. See docs/idle-memory.md"]
async fn idle_router_rss() {
    for (kind, scheme) in [("websocket", "ws"), ("rawsocket", "rs")] {
        let files = Files::new();
        let (mut child, address) = start(&files.config(kind, "json")).await;
        let status = format!("/proc/{}/status", child.id().unwrap());
        let rss = || {
            let status = std::fs::read_to_string(&status).unwrap();
            let line = status.lines().find(|line| line.starts_with("VmRSS:")).unwrap();
            line.split_whitespace().nth(1).unwrap().parse::<usize>().unwrap()
        };
        let uri = format!("{scheme}://{address}");
        let base = rss();
        let mut sessions = Vec::new();
        for _ in 0..10_000 {
            sessions.push(client(Box::new(Codec::Json)).connect(&uri, "realm").await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let idle = rss();
        println!("{kind} RSS grew from {base} to {idle} KiB");
        for session in sessions {
            session.close().await.unwrap();
        }
        child.kill().await.unwrap();
    }
}

#[tokio::test]
async fn two_router_processes_share_a_procedure() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let files = Files::new();
        std::fs::write(files.0.join("cluster.key"), [17; 32]).unwrap();
        let write = |node: u16, peers: &str| {
            let path = files.0.join(format!("node-{node}.yaml"));
            std::fs::write(
                &path,
                format!(
                    "version: '1'
listen:
  rawsocket: 127.0.0.1:0
cluster:
  node: {node}
  name: test
  listen: 127.0.0.1:0
  secret_file: cluster.key
  peers: {peers}
{REALM}"
                ),
            )
            .unwrap();
            path
        };
        let (mut second, mut logs) = spawn_router(&write(2, "[]"));
        let mut cluster = None;
        let mut endpoint = None;
        loop {
            let line = next_router_log(&mut logs).await;
            if let Some((_, address)) = line.split_once(" INFO Cluster listening on ") {
                cluster = Some(address.to_owned());
            }
            if let Some((_, address)) = listener_address(&line) {
                endpoint = Some(address.to_owned());
            }
            if line.contains(" INFO Router ready (config ") {
                break;
            }
        }
        let callee = client(Box::new(Codec::Json))
            .connect(&endpoint.unwrap(), "realm")
            .await
            .unwrap();
        let registration = callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        assert!(registration.error.is_none());
        let file = write(1, &format!("[{{node: 2, address: '{}'}}]", cluster.unwrap()));
        let (mut first, address) = start(&file).await;
        let caller = client(Box::new(Codec::MsgPack))
            .connect(&format!("rs://{address}"), "realm")
            .await
            .unwrap();
        loop {
            let reply = caller.call("echo").arg("hello").send().await.unwrap();
            if let Some(error) = reply.error {
                assert_eq!(error.uri, "wamp.error.no_such_procedure");
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            assert_eq!(reply.args.unwrap(), [Value::Str("hello".into())]);
            break;
        }
        first.kill().await.unwrap();
        second.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn validate_checks_cluster_settings_without_binding() {
    let files = Files::new();
    let file = files.config("rawsocket", "json");
    let base = std::fs::read_to_string(&file).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let check = |node: u16| {
        std::fs::write(
            &file,
            format!(
                "{base}\ncluster:\n  node: {node}\n  name: test\n  listen: {address}\n  secret_file: cluster.key\n  peers:\n    - address: 127.0.0.1:1\n"
            ),
        )
        .unwrap();
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(["validate", "--config"])
            .arg(&file)
            .output()
            .unwrap()
    };
    std::fs::write(files.0.join("cluster.key"), [1; 12]).unwrap();
    assert!(!check(1).status.success());
    std::fs::write(files.0.join("cluster.key"), [2; 32]).unwrap();
    assert!(!check(0).status.success());
    let result = check(1);
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
}

#[cfg(unix)]
#[tokio::test]
async fn reload_preserves_unmodified_sessions_and_rejects_a_busy_listener() {
    let files = Files::new();
    let path = files.config("rawsocket", "json");
    let initial = std::fs::read_to_string(&path).unwrap();
    let (mut child, mut lines) = spawn_router(&path);
    let mut endpoint = None;
    loop {
        let line = next_router_log(&mut lines).await;
        if let Some((_, address)) = listener_address(&line) {
            endpoint = Some(address.to_owned());
        }
        if line.contains("Router ready") {
            break;
        }
    }
    let url = endpoint.unwrap();
    let session = client(Box::new(Codec::Json)).connect(&url, "realm").await.unwrap();
    let reload = |text: &str| {
        std::fs::write(&path, text).unwrap();
        assert!(
            std::process::Command::new("kill")
                .args(["-HUP", &child.id().unwrap().to_string()])
                .status()
                .unwrap()
                .success()
        );
    };
    let busy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    reload(
        &initial
            .replace(
                "listen:",
                &format!("listen:\n  websocket: {}", busy.local_addr().unwrap()),
            )
            .replace("  realm:", "  other:"),
    );
    while !next_router_log(&mut lines).await.contains("reload rejected") {}
    session.ping(Duration::from_secs(2)).await.unwrap();
    let updated = initial.clone() + &REALM.replace("realms:\n", "").replace("  realm:", "  other:");
    reload(&updated);
    while !next_router_log(&mut lines).await.contains("Applied router revision 2") {}
    session.ping(Duration::from_secs(2)).await.unwrap();
    let other = client(Box::new(Codec::Json)).connect(&url, "other").await.unwrap();
    reload(&initial);
    while !next_router_log(&mut lines).await.contains("Applied router revision 3") {}
    tokio::time::timeout(Duration::from_secs(3), other.wait_disconnect())
        .await
        .unwrap();
    session.ping(Duration::from_secs(2)).await.unwrap();
    child.kill().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn reload_logs_listeners_it_starts_and_stops() {
    let files = Files::new();
    let path = files.config("rawsocket", "json");
    let initial = std::fs::read_to_string(&path).unwrap();
    let (mut child, mut lines) = spawn_router(&path);
    let mut old = None;
    loop {
        let line = next_router_log(&mut lines).await;
        if let Some((_, address)) = listener_address(&line) {
            old = Some(address.to_owned());
        }
        if line.contains("Router ready") {
            break;
        }
    }
    let old = old.unwrap();
    std::fs::write(&path, initial.replace("  rawsocket:", "  websocket:")).unwrap();
    assert!(
        std::process::Command::new("kill")
            .args(["-HUP", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let (mut new, mut stopped) = (None, false);
    loop {
        let line = next_router_log(&mut lines).await;
        if let Some((_, address)) = listener_address(&line) {
            new = Some(address.to_owned());
        }
        stopped |= line.contains(&format!("Stopped listening on {old}"));
        if line.contains("Applied router revision 2") {
            break;
        }
    }
    assert!(stopped);
    let session = client(Box::new(Codec::Json))
        .connect(&new.unwrap(), "realm")
        .await
        .unwrap();
    session.ping(Duration::from_secs(2)).await.unwrap();
    child.kill().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn reload_keeps_unchanged_tls_listeners_with_a_relative_config_path() {
    let files = Files::new();
    let command = |name: &str| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"));
        command.arg(name).current_dir(&files.0);
        command
    };
    assert!(command("init").arg("router").output().await.unwrap().status.success());
    let path = files.0.join("xconn/xconn.yaml");
    let text = std::fs::read_to_string(&path)
        .unwrap()
        .replace("127.0.0.1:8080", "127.0.0.1:0");
    std::fs::write(&path, &text).unwrap();

    // Without --config, the router finds the file at a relative path.
    let (mut child, mut lines) = spawn_logged(&mut command("serve"));
    while !next_router_log(&mut lines).await.contains("Router ready") {}
    std::fs::write(&path, text.replace("  realm1:", "  realm2:")).unwrap();
    assert!(
        std::process::Command::new("kill")
            .args(["-HUP", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    loop {
        let line = next_router_log(&mut lines).await;
        assert!(!line.contains("istening on"), "a listener was replaced: {line}");
        assert!(!line.contains("rejected"), "{line}");
        if line.contains("Applied router revision 2") {
            break;
        }
    }
    child.kill().await.unwrap();
}

#[tokio::test]
async fn management_config_calls_require_permission_and_a_new_revision() {
    use wampproto::authenticators::ticket::TicketAuthenticator;
    let files = Files::new();
    let path = management_config(&files);
    let text = std::fs::read_to_string(&path)
        .unwrap()
        .replace("management:\n", "management:\n  runtime_config: true\n");
    std::fs::write(&path, &text).unwrap();
    let (mut child, address) = start(&path).await;
    let url = format!("ws://{address}");
    let login = |id: &str| {
        Client::new(
            Box::new(Codec::Json),
            Box::new(TicketAuthenticator::new(
                id,
                &format!("{id}-secret"),
                Default::default(),
            )),
        )
    };
    let viewer = login("viewer").connect(&url, management::REALM).await.unwrap();
    let admin = login("admin").connect(&url, management::REALM).await.unwrap();
    let apply = "io.xconn.mgmt.config.apply";
    let next = text.replace("  realm:\n", "  newrealm:\n");
    let denied = viewer.call(apply).arg(2).arg(next.clone()).send().await.unwrap();
    assert_eq!(denied.error.unwrap().uri, "wamp.error.not_authorized");
    let status = admin.call("io.xconn.mgmt.config.status").send().await.unwrap();
    assert!(!format!("{status:?}").contains("secret"));
    let diff = admin
        .call("io.xconn.mgmt.config.diff")
        .arg(2)
        .arg(next.clone())
        .send()
        .await
        .unwrap();
    assert!(diff.error.is_none());
    assert!(client(Box::new(Codec::Json)).connect(&url, "realm").await.is_ok());
    for _ in 0..2 {
        let reply = admin.call(apply).arg(2).arg(next.clone()).send().await.unwrap();
        assert!(reply.error.is_none(), "{reply:?}");
    }
    assert!(client(Box::new(Codec::Json)).connect(&url, "newrealm").await.is_ok());
    for n in [1, 2] {
        let response = admin.call(apply).arg(n).arg(text.clone()).send().await.unwrap();
        let error = response.error.unwrap();
        assert_eq!(error.uri, "io.xconn.error.config_rejected");
        assert!(
            matches!(error.args.as_deref(), Some([xconn::Value::Str(_)])),
            "{error:?}"
        );
    }
    child.kill().await.unwrap();
}

#[test]
fn managed_bootstrap_requires_verified_tls_and_exclusive_configuration() {
    let files = Files::new();
    let path = files.0.join("agent.yaml");
    let (_, private) = wampproto::authenticators::cryptosign::generate_cryptosign_keypair().unwrap();
    std::fs::write(files.0.join("agent.key"), private).unwrap();
    let validate = |text: &str| {
        std::fs::write(&path, text).unwrap();
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(["validate", "-c"])
            .arg(&path)
            .output()
            .unwrap()
            .status
            .success()
    };
    let config = "version: '1'\nagent:\n  url: wss://localhost:8000/ws\n  realm: infra\n  key: agent.key\n";
    assert!(validate(config));
    assert!(!validate(&config.replace("agent:", "controller:")));
    assert!(!validate(&config.replace("wss:", "ws:")));
    assert!(!validate(&format!("{config}listen: {{}}\n")));
    assert!(!validate(&format!("{config}  id: other.router\n")));
}

#[tokio::test]
async fn outbound_agent_checks_the_disclosed_role_and_survives_disconnect() {
    use wampproto::authenticators::ticket::TicketAuthenticator;
    let files = Files::new();
    let dir = &files.0;
    let path = dir.join("infra.yaml");
    assert!(
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(["init", "router", "-d"])
            .arg(dir)
            .output()
            .unwrap()
            .status
            .success()
    );
    let public = std::fs::read_to_string(dir.join("router.pub")).unwrap();
    std::fs::write(
        &path,
        format!(
            "version: '1'
listen:
  websocket:
    address: 127.0.0.1:0
    cert: tls-cert.pem
    key: tls-key.pem
  rawsocket: 127.0.0.1:0
realms:
  infra:
    disclose_caller: true
    roles:
      agent:
        - {{uri: io.xconn.router.edge., allow: [register]}}
      xconn.controller:
        - {{uri: io.xconn.router., allow: [call]}}
      guest:
        - {{uri: io.xconn.router., allow: [call]}}
    users:
      - {{authid: edge, role: agent, authorized_keys: ['{}']}}
      - {{authid: ops, role: xconn.controller, ticket: ops}}
      - {{authid: guest, role: guest, ticket: guest}}
",
            public.trim()
        ),
    )
    .unwrap();
    let (mut infra, listeners) = start_listeners(&path).await;
    let find = |scheme: &str| {
        listeners
            .iter()
            .find(|(_, url)| url.starts_with(scheme))
            .unwrap()
            .1
            .clone()
    };
    let bootstrap = dir.join("agent.yaml");
    std::fs::write(
        &bootstrap,
        format!(
            "version: '1'
agent:
  id: edge
  url: {}
  realm: infra
  key: router.key
  ca_cert: tls-cert.pem
",
            find("wss:")
        ),
    )
    .unwrap();
    let (mut agent, mut logs) = spawn_router(&bootstrap);
    while !next_router_log(&mut logs).await.contains("Router agent registered") {}
    let login = |id: &str| {
        Client::new(
            Box::new(Codec::Json),
            Box::new(TicketAuthenticator::new(id, id, Default::default())),
        )
    };
    let caller = login("ops").connect(&find("rs:"), "infra").await.unwrap();
    let guest = login("guest").connect(&find("rs:"), "infra").await.unwrap();
    let apply = "io.xconn.router.edge.config.apply";
    let text = format!("version: '1'\nlisten:\n  rawsocket: 127.0.0.1:0\n{REALM}");
    assert_eq!(
        guest
            .call(apply)
            .arg(1)
            .arg(text.clone())
            .send()
            .await
            .unwrap()
            .error
            .unwrap()
            .uri,
        "wamp.error.not_authorized"
    );
    let reply = caller.call(apply).arg(1).arg(text).send().await.unwrap();
    assert!(reply.error.is_none(), "{reply:?}");
    let endpoint = loop {
        let line = next_router_log(&mut logs).await;
        if let Some((_, url)) = listener_address(&line) {
            break url.to_owned();
        }
    };
    infra.kill().await.unwrap();
    let session = client(Box::new(Codec::Json)).connect(&endpoint, "realm").await.unwrap();
    session.ping(Duration::from_secs(2)).await.unwrap();
    agent.kill().await.unwrap();
}

#[tokio::test]
async fn controller_reconciles_after_restart_while_xcl_keeps_routing() {
    tokio::time::timeout(Duration::from_secs(40), async {
        let files = Files::new();
        let dir = &files.0;
        let path = dir.join("controller.yaml");
        assert!(
            std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
                .args(["init", "router", "-d"])
                .arg(dir)
                .output()
                .unwrap()
                .status
                .success()
        );
        let first_key = std::fs::read_to_string(dir.join("router.pub")).unwrap();
        let (second_key, private) = wampproto::authenticators::cryptosign::generate_cryptosign_keypair().unwrap();
        std::fs::write(dir.join("second.key"), private).unwrap();
        std::fs::write(dir.join("cluster.key"), [17; 32]).unwrap();
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        std::fs::write(
            &path,
            format!(
                "version: '1'
controller:
  listen: {addr}
  realm: infra
  tls: {{cert: tls-cert.pem, key: tls-key.pem}}
  clusters:
    workers: {{desired: first.yaml}}
  routers:
    first: {{public_key: '{}', cluster: workers}}
    second: {{public_key: '{second_key}', desired: second.yaml}}
",
                first_key.trim()
            ),
        )
        .unwrap();
        drop(socket);
        let (mut controller, mut logs) = spawn_router(&path);
        while !next_router_log(&mut logs).await.contains("Controller ready") {}
        let spawn = |id: &str, key: &str| {
            let file = dir.join(format!("{id}-agent.yaml"));
            std::fs::write(
                &file,
                format!(
                    "version: '1'
agent:
  url: wss://{addr}/ws
  realm: infra
  id: {id}
  key: {key}
  ca_cert: tls-cert.pem
"
                ),
            )
            .unwrap();
            spawn_router(&file)
        };
        let provision = |id: &str, node: u16, peers: &str, revision: u64| {
            let yaml = format!(
                "version: '1'
listen:
  rawsocket: 127.0.0.1:0
cluster:
  node: {node}
  name: test
  listen: 127.0.0.1:0
  secret_file: cluster.key
  peers: {peers}
{REALM}"
            );
            std::fs::write(dir.join(format!("{id}.yaml")), desired(revision, &yaml)).unwrap();
        };
        provision("second", 2, "[]", 1);
        let (mut impostor, mut denied) = spawn("second", "router.key");
        let failure = next_router_log(&mut denied).await;
        assert!(failure.contains("Controller connection failed"), "{failure}");
        impostor.kill().await.unwrap();
        let (mut second, mut logs) = spawn("second", "second.key");
        let mut cluster = None;
        let mut endpoint = None;
        loop {
            let line = next_router_log(&mut logs).await;
            if let Some((_, address)) = line.split_once(" INFO Cluster listening on ") {
                cluster = Some(address.to_owned());
            }
            if let Some((_, address)) = listener_address(&line) {
                endpoint = Some(address.to_owned());
            }
            if line.contains("Applied router revision 1") {
                break;
            }
        }
        let callee = client(Box::new(Codec::Json))
            .connect(&endpoint.unwrap(), "realm")
            .await
            .unwrap();
        assert!(
            callee
                .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        let peers = format!("[{{node: 2, address: '{}'}}]", cluster.unwrap());
        provision("first", 1, &peers, 1);
        let (mut first, mut logs) = spawn("first", "router.key");
        let url = loop {
            let line = next_router_log(&mut logs).await;
            if let Some((_, address)) = listener_address(&line) {
                break address.to_owned();
            }
        };
        let caller = client(Box::new(Codec::Json)).connect(&url, "realm").await.unwrap();
        let echo = || async {
            let reply = caller.call("echo").arg("hello").send().await.unwrap();
            if let Some(error) = reply.error {
                assert_eq!(error.uri, "wamp.error.no_such_procedure");
                return false;
            }
            assert_eq!(reply.args.unwrap(), [Value::Str("hello".into())]);
            true
        };
        while !echo().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        controller.kill().await.unwrap();
        assert!(echo().await);
        provision("first", 1, &peers, 2);
        let (mut restarted, _controller_logs) = spawn_router(&path);
        while !next_router_log(&mut logs).await.contains("Applied router revision 2") {}
        assert!(echo().await);
        first.kill().await.unwrap();
        second.kill().await.unwrap();
        restarted.kill().await.unwrap();
    })
    .await
    .unwrap();
}

async fn cluster_fixture(settings: &str) -> (Files, tokio::process::Child, RouterLogs) {
    let files = Files::new();
    let dir = &files.0;
    let path = dir.join("controller.yaml");
    assert!(
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .args(["init", "router", "-d"])
            .arg(dir)
            .output()
            .unwrap()
            .status
            .success()
    );
    std::fs::write(dir.join("token"), "a".repeat(64)).unwrap();
    let public = std::fs::read_to_string(dir.join("router.pub")).unwrap();
    let settings = settings
        .replace("ADMIN_KEY", public.trim())
        .lines()
        .map(|line| format!("  {line}\n"))
        .collect::<String>();
    std::fs::write(
        &path,
        format!(
            "version: '1'
controller:
  listen: 127.0.0.1:0
  realm: infra
  tls: {{cert: tls-cert.pem, key: tls-key.pem}}
{settings}"
        ),
    )
    .unwrap();
    let validation = std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
        .args(["validate", "-c"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        validation.status.success(),
        "{}",
        String::from_utf8_lossy(&validation.stderr)
    );
    assert!(!dir.join("control.db").exists());
    assert!(!dir.join("controller-state").exists());
    let (controller, mut logs) = spawn_router(&path);
    let url = loop {
        let line = next_router_log(&mut logs).await;
        if let Some((_, url)) = line.split_once("Controller ready at ") {
            break url.to_string();
        }
    };
    std::fs::write(
        dir.join("agent.yaml"),
        format!(
            "version: '1'
agent:
  url: {url}
  realm: infra
  cluster: workers
  enrollment_token_file: token
  ca_cert: tls-cert.pem
"
        ),
    )
    .unwrap();
    (files, controller, logs)
}

const CLUSTERS: &str = "clusters:
  workers:
    enrollment_token_file: token
    desired: workers.yaml
";

#[tokio::test]
async fn cluster_enrollment_requires_the_cluster_token() {
    let (files, _controller, _logs) = cluster_fixture(CLUSTERS).await;
    let dir = &files.0;
    let bootstrap = dir.join("agent.yaml");
    std::fs::write(dir.join("token"), "b".repeat(64)).unwrap();
    let (mut wrong, mut denied) = spawn_router(&bootstrap);
    let line = next_router_log(&mut denied).await;
    assert!(line.contains("Controller connection failed"), "{line}");
    wrong.kill().await.unwrap();
    std::fs::write(dir.join("token"), "a".repeat(64)).unwrap();
    let config = format!("version: '1'\nlisten: {{rawsocket: '127.0.0.1:0'}}\n{REALM}");
    std::fs::write(dir.join("workers.yaml"), desired(1, &config)).unwrap();
    let (_agent, mut logs) = spawn_router(&bootstrap);
    assert!(next_router_log(&mut logs).await.contains("registered as workers."));
    let line = next_router_log(&mut logs).await;
    assert!(listener_address(&line).is_some(), "{line}");
    assert!(next_router_log(&mut logs).await.contains("Applied router revision 1"));
}

#[tokio::test]
async fn identical_cluster_replicas_route_without_a_peer_list() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (files, _controller, _logs) = cluster_fixture(CLUSTERS).await;
        let dir = &files.0;
        std::fs::write(dir.join("cluster.key"), [17; 32]).unwrap();
        let config = format!(
            "version: '1'\nlisten: {{rawsocket: '127.0.0.1:0'}}\ncluster: {{secret_file: cluster.key}}\n{REALM}"
        );
        std::fs::write(dir.join("workers.yaml"), desired(1, &config)).unwrap();
        async fn start_member(dir: &std::path::Path) -> (tokio::process::Child, RouterLogs, String) {
            let address = std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap();
            let (child, mut logs) = spawn_logged(
                tokio::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
                    .args(["serve", "-c"])
                    .arg(dir.join("agent.yaml"))
                    .env("XCONN_CLUSTER_ADDRESS", address.to_string()),
            );
            loop {
                let line = next_router_log(&mut logs).await;
                if let Some((_, url)) = listener_address(&line) {
                    return (child, logs, url.to_owned());
                }
            }
        }
        let (_first, _logs1, a) = start_member(dir).await;
        let caller = client(Box::new(Codec::Json)).connect(&a, "realm").await.unwrap();
        let (_second, _logs2, b) = start_member(dir).await;
        let callee = client(Box::new(Codec::Json)).connect(&b, "realm").await.unwrap();
        assert!(
            callee
                .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        loop {
            let reply = caller.call("echo").arg("hello").send().await.unwrap();
            if reply.error.is_none() {
                assert_eq!(reply.args.unwrap(), [Value::Str("hello".into())]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        #[cfg(unix)]
        {
            let count = || std::fs::read_dir(dir.join("controller-state/workers")).unwrap().count();
            assert_eq!(count(), 2);
            let mut first = _first;
            let mut second = _second;
            second.kill().await.unwrap();
            assert_eq!(count(), 2);
            assert!(
                std::process::Command::new("kill")
                    .arg("-TERM")
                    .arg(first.id().unwrap().to_string())
                    .status()
                    .unwrap()
                    .success()
            );
            assert!(first.wait().await.unwrap().success());
            assert_eq!(count(), 1);
        }
    })
    .await
    .unwrap();
}

const DATABASE: &str = "database: control.db
administrators:
  ops: {public_key: 'ADMIN_KEY'}
";

#[tokio::test]
async fn database_cluster_keeps_history_and_enrolls_after_restart() {
    use serde_json::json;
    let (files, mut controller, _logs) = cluster_fixture(DATABASE).await;
    let dir = &files.0;
    let bootstrap = dir.join("agent.yaml");
    let agent = std::fs::read_to_string(&bootstrap).unwrap();
    let url = agent.lines().find_map(|line| line.strip_prefix("  url: ")).unwrap();
    let call = |operation: &str, args: serde_json::Value| {
        let reply = std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .current_dir(dir)
            .args([
                "call",
                &format!("io.xconn.controller.cluster.{operation}"),
                "--url",
                url,
                "--realm",
                "infra",
                "--authid",
                "ops",
                "--private-key-file",
                "router.key",
                "--ca-cert",
                "tls-cert.pem",
                "--payload",
                &json!({"args":args}).to_string(),
            ])
            .output()
            .unwrap();
        if !reply.status.success() {
            let msg = String::from_utf8_lossy(&reply.stderr);
            let uri = msg.split_whitespace().find(|word| word.starts_with("io.xconn.error."));
            return json!({ "error": uri.expect(&msg) });
        }
        serde_json::from_slice::<serde_json::Value>(&reply.stdout).unwrap()["args"][0].clone()
    };
    let config = format!("version: '1'\nlisten: {{rawsocket: '127.0.0.1:0'}}\n{REALM}");
    let bad_transport = config.replace("rawsocket", "bogus");
    assert_eq!(
        call("create", json!(["workers", "a".repeat(64), bad_transport]))["error"],
        "io.xconn.error.cluster_rejected"
    );
    assert_eq!(call("list", json!([])), json!([]));
    assert_eq!(call("create", json!(["workers", "a".repeat(64), config])), 1);
    assert_eq!(call("list", json!([])), json!(["workers"]));
    assert_eq!(call("status", json!(["workers"])), json!({"revision":1,"members":[]}));
    assert_eq!(
        call("create", json!(["other", "a".repeat(64), config]))["error"],
        "io.xconn.error.cluster_rejected"
    );
    for invalid in [
        bad_transport,
        config.replace("127.0.0.1:0", "missing_port"),
        config.replace("anonymous_role: anonymous", "anonymous_role: unknown"),
        format!("{config}cluster: {{secret_file: remote.key, max_queued_bytes: 0}}"),
    ] {
        assert_eq!(
            call("apply", json!(["workers", 1, invalid]))["error"],
            "io.xconn.error.cluster_rejected"
        );
    }
    assert_eq!(call("history", json!(["workers"])).as_array().unwrap().len(), 1);
    let clustered = format!("{config}cluster: {{secret_file: /agent/only.key}}");
    assert_eq!(call("create", json!(["other", "b".repeat(64), clustered])), 1);
    assert_eq!(
        call("apply", json!(["workers", 1, "broken"]))["error"],
        "io.xconn.error.cluster_rejected"
    );
    assert_eq!(
        call("apply", json!(["workers", 1, config.replace("realm:", "changed:")])),
        2
    );
    assert_eq!(
        call("apply", json!(["workers", 1, config]))["error"],
        "io.xconn.error.revision_conflict"
    );
    assert_eq!(call("rollback", json!(["workers", 2, 1])), 3);
    let history = call("history", json!(["workers"]));
    assert_eq!(history[0]["author"], "ops");
    assert_eq!(history[0]["restored_from"], 1);
    assert_eq!(call("get", json!(["workers"]))["config"], config);
    controller.kill().await.unwrap();
    let (_restarted, mut logs) = spawn_router(&dir.join("controller.yaml"));
    let new_url = loop {
        let line = next_router_log(&mut logs).await;
        if let Some((_, url)) = line.split_once("Controller ready at ") {
            break url.to_string();
        }
    };
    std::fs::write(&bootstrap, agent.replace(url, &new_url)).unwrap();
    let (_agent, mut logs) = spawn_router(&bootstrap);
    for _ in 0..4 {
        let line = next_router_log(&mut logs).await;
        if line.contains("Applied router revision 3") {
            return;
        }
    }
    panic!("agent did not recover revision 3");
}

#[tokio::test]
async fn generated_controller_and_agent_share_the_serve_lifecycle() {
    let files = Files::new();
    let dir = &files.0;
    let cli = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .current_dir(dir)
            .args(args)
            .output()
            .unwrap()
    };
    assert!(!cli(&["controller", "--help"]).status.success());
    let missing = cli(&["init", "agent", "-d", "bare"]);
    assert!(missing.status.success());
    let validate = cli(&["validate", "-c", "bare/xconn.yaml"]);
    assert!(
        String::from_utf8_lossy(&validate.stderr).contains("cannot read CA certificate bare/controller-ca.pem"),
        "{}",
        String::from_utf8_lossy(&validate.stderr)
    );
    std::fs::write(dir.join("bare/controller-ca.pem"), "").unwrap();
    let validate = cli(&["validate", "-c", "bare/xconn.yaml"]);
    assert!(String::from_utf8_lossy(&validate.stderr).contains("No PEM certificates found in bare/controller-ca.pem"));
    assert!(!cli(&["init", "agent", "--from", "ctl"]).status.success());
    let init = cli(&["init", "controller", "-d", "ctl"]);
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));
    std::fs::copy(dir.join("ctl/tls-cert.pem"), dir.join("bare/controller-ca.pem")).unwrap();
    let validate = cli(&["validate", "-c", "bare/xconn.yaml"]);
    assert!(String::from_utf8_lossy(&validate.stderr).contains("cannot read enrollment token bare/workers.token"));
    let init = cli(&["init", "agent", "-d", "agent", "--from", "ctl"]);
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));
    for file in ["workers.token", "cluster.key"] {
        assert_eq!(
            std::fs::read(dir.join("ctl").join(file)).unwrap(),
            std::fs::read(dir.join("agent").join(file)).unwrap()
        );
    }
    for file in ["ctl/xconn.yaml", "agent/xconn.yaml"] {
        let validate = cli(&["validate", "-c", file]);
        assert!(
            validate.status.success(),
            "{}",
            String::from_utf8_lossy(&validate.stderr)
        );
    }
    let change = |file: &str, from: &str, to: &str| {
        let path = dir.join(file);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains(from));
        std::fs::write(path, text.replace(from, to)).unwrap();
    };
    change("ctl/xconn.yaml", "127.0.0.1:8443", "127.0.0.1:0");
    change("ctl/workers.yaml", "127.0.0.1:8080", "127.0.0.1:0");
    let (_controller, mut logs) = spawn_router(&dir.join("ctl/xconn.yaml"));
    let url = loop {
        let line = next_router_log(&mut logs).await;
        if let Some((_, url)) = line.split_once("Controller ready at ") {
            break url.to_string();
        }
    };
    change("agent/xconn.yaml", "wss://127.0.0.1:8443", &url);
    let (_agent, mut logs) = spawn_router(&dir.join("agent/xconn.yaml"));
    let url = loop {
        let line = next_router_log(&mut logs).await;
        if let Some((_, url)) = listener_address(&line) {
            break url.to_owned();
        }
        assert!(!line.contains("failed"), "{line}");
    };
    let session = client(Box::new(Codec::Json)).connect(&url, "realm1").await.unwrap();
    session.ping(Duration::from_secs(2)).await.unwrap();
    change("ctl/xconn.yaml", "controller:", "agent: {}\ncontroller:");
    assert!(!cli(&["validate", "-c", "ctl/xconn.yaml"]).status.success());
}

#[tokio::test]
async fn cluster_commands_manage_a_live_deployment() {
    use serde_json::json;
    let (files, _controller, _logs) = cluster_fixture(DATABASE).await;
    let dir = &files.0;
    let bootstrap = dir.join("agent.yaml");
    let agent = std::fs::read_to_string(&bootstrap).unwrap();
    let url = agent.lines().find_map(|line| line.strip_prefix("  url: ")).unwrap();
    let cluster = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_xconn"))
            .current_dir(dir)
            .arg("cluster")
            .args(args)
            .args([
                "--realm",
                "infra",
                "--private-key-file",
                "router.key",
                "--ca-cert",
                "tls-cert.pem",
            ])
            .env("XCONN_CONTROLLER_URL", url)
            .env("XCONN_CONTROLLER_AUTHID", "ops")
            .output()
            .unwrap()
    };
    let run = |args: &[&str]| {
        let reply = cluster(args);
        assert!(
            reply.status.success(),
            "{args:?} {}",
            String::from_utf8_lossy(&reply.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&reply.stdout).unwrap()
    };
    let config = format!("version: '1'\nlisten: {{rawsocket: '127.0.0.1:0'}}\n{REALM}");
    std::fs::write(dir.join("demo.yaml"), &config).unwrap();
    assert_eq!(
        run(&["create", "workers", "--token-file", "token", "-c", "demo.yaml"]),
        1
    );
    assert_eq!(run(&["list"]), json!(["workers"]));
    assert_eq!(run(&["get", "workers"])["config"], config);
    let (_member, mut logs) = spawn_router(&bootstrap);
    for _ in 0..4 {
        if next_router_log(&mut logs).await.contains("Applied router revision 1") {
            break;
        }
    }
    std::fs::write(dir.join("demo.yaml"), config.replace("realm:", "second:")).unwrap();
    let apply = ["apply", "workers", "-c", "demo.yaml", "--expected", "1"];
    assert_eq!(run(&apply), 2);
    assert!(!cluster(&apply).status.success());
    assert_eq!(run(&["rollback", "workers", "--expected", "2", "--from", "1"]), 3);
    assert_eq!(run(&["history", "workers"])[0]["restored_from"], 1);
    for _ in 0..20 {
        let status = run(&["status", "workers"]);
        if status["members"][0]["applied"] == 3 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("replica never acknowledged rollback");
}

#[cfg(unix)]
#[tokio::test]
async fn listeners_survive_descriptor_exhaustion() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for (kind, request, answer) in [
        ("RawSocket", &b"\x7f\xf1\0\0"[..], &b"\x7f"[..]),
        (
            "cert-hash",
            b"GET /wt-cert-hash HTTP/1.1\r\nHost: localhost\r\n\r\n",
            b"HTTP/1.1 200",
        ),
    ] {
        let files = Files::new();
        let path = files.config("rawsocket", "json");
        let webtransport = "  webtransport:\n    address: 127.0.0.1:0\n    cert_hash_address: 127.0.0.1:0\nrealms:";
        let text = std::fs::read_to_string(&path).unwrap().replace("realms:", webtransport);
        std::fs::write(&path, text).unwrap();
        let (_child, mut logs) = spawn_logged(
            tokio::process::Command::new("sh")
                .args(["-c", "ulimit -n 64 && exec \"$0\" serve --config \"$1\""])
                .arg(env!("CARGO_BIN_EXE_xconn"))
                .arg(&path),
        );
        let mut address = None;
        loop {
            let line = next_router_log(&mut logs).await;
            if line.contains(" INFO Router ready (config ") {
                break;
            }
            if let Some((_, endpoint)) = listener_address(&line).filter(|(found, _)| *found == kind) {
                let url = url::Url::parse(endpoint).unwrap();
                address = Some((url.host_str().unwrap().to_owned(), url.port().unwrap()));
            }
        }
        let address = address.unwrap();

        let mut held = Vec::new();
        for _ in 0..80 {
            held.push(tokio::net::TcpStream::connect(&address).await.unwrap());
        }
        while !next_router_log(&mut logs).await.contains("Too many open files") {}
        drop(held);

        let mut received = vec![0; answer.len()];
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = tokio::net::TcpStream::connect(&address).await?;
            stream.write_all(request).await?;
            stream.read_exact(&mut received).await
        })
        .await
        .unwrap_or_else(|_| panic!("{kind} listener did not answer"))
        .unwrap_or_else(|error| panic!("{kind} listener stopped: {error}"));
        assert_eq!(received, answer);
    }
}
