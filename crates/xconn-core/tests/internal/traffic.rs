use super::*;
use crate::{Result as RpcResult, rawsocket::client_handshake, server::Server};

fn details(realm: &str, authid: &str) -> SessionDetails {
    SessionDetails::new(1, realm.into(), authid.into(), "user".into(), false)
}

fn send(session: &SessionTraffic, bytes: Tally) {
    *session.writing.lock().unwrap() = bytes;
    session.written();
}

#[test]
fn a_full_counter_stays_full() {
    let accounting = Arc::new(Accounting::default());
    let session = accounting.join(&details("realm", "alice"));
    send(&session, [u64::MAX - 1, 0, 0, 0]);
    send(&session, [1, 0, 0, 0]);
    assert_eq!(accounting.snapshot().total.charged.sent, u64::MAX);
    send(&session, [5, 0, 0, 7]);
    // The sums of several sessions do not wrap either.
    let other = accounting.join(&details("realm", "alice"));
    send(&other, [5, 0, 0, 0]);
    for total in [accounting.snapshot().total, {
        drop((session, other));
        accounting.snapshot().total
    }] {
        assert_eq!((total.charged.sent, total.control.sent), (u64::MAX, 7));
    }
}

#[test]
fn users_and_realms_beyond_the_limit_share_an_entry() {
    let accounting = Arc::new(Accounting::default());
    let join = |realm: usize, bytes| {
        let session = accounting.join(&details(&format!("realm-{realm}"), "alice"));
        send(&session, [bytes, 0, 0, 0]);
    };
    for realm in 0..MAX_TRACKED + 10 {
        join(realm, 1);
    }
    // Known users and realms keep their entries, and what they used before.
    join(0, 4);
    let snapshot = accounting.snapshot();
    assert_eq!(
        (snapshot.users.len(), snapshot.realms.len()),
        (MAX_TRACKED, MAX_TRACKED)
    );
    assert_eq!(snapshot.realms["realm-0"].charged.sent, 5);
    assert_eq!(snapshot.other_users.charged.sent, 10);
    assert_eq!(snapshot.other_realms.charged.sent, 10);
    assert_eq!(snapshot.total.charged.sent, MAX_TRACKED as u64 + 14);
    assert!(accounting.0.lock().unwrap().open.is_empty());
}

fn signaling_call(progress: bool) -> Call {
    Call {
        request_id: 1,
        options: HashMap::from([("progress".into(), Value::Bool(progress))]),
        procedure: "io.xconn.peer.laptop.offer".into(),
        payload: Payload::default(),
    }
}

#[tokio::test]
async fn late_signaling_input_is_not_tracked() {
    let router = Router::new().with_traffic_accounting();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let machine = router.connect_internal("realm", "machine", "trusted", Box::new(Codec::Json));
    let machine = machine.await.unwrap();
    let handler = |_| async { RpcResult::args(vec![]) };
    let registered = machine.register("io.xconn.peer.laptop.offer", handler).send().await;
    assert!(registered.unwrap().error.is_none());

    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap());
    let server = server.await.unwrap();
    let stream = tokio::net::TcpStream::connect(server.local_addr).await.unwrap();
    let client = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    let send = async |json: String| client.write(json.into_bytes()).await.unwrap();
    let expect = async |start: &str| {
        let message = tokio::time::timeout(Duration::from_secs(5), client.read());
        let message = String::from_utf8(message.await.unwrap().unwrap()).unwrap();
        assert!(message.starts_with(start), "{message}");
        message
    };
    send(r#"[1,"realm",{"roles":{"caller":{}}}]"#.into()).await;
    let welcome = expect("[2,").await;
    let id: i64 = welcome.split(',').nth(1).unwrap().parse().unwrap();
    let realm = router.realms.lock().unwrap()["realm"].clone();
    let queue = realm.read().unwrap().clients[&id].queue.clone();
    let tracked = || queue.traffic.get().unwrap().signaling.lock().unwrap().calls.len();

    let call = |request| format!(r#"[48,{request},{{"progress":true}},"io.xconn.peer.laptop.offer"]"#);
    for request in 1..=20 {
        send(call(request)).await;
        expect(&format!("[50,{request},")).await;
    }
    assert_eq!(tracked(), 0);
    for request in 1..=20 {
        send(call(request)).await;
    }
    // This is answered after the router has read the calls before it.
    send(r#"[48,21,{},"missing"]"#.into()).await;
    expect("[8,48,21,").await;
    assert_eq!(tracked(), 0);
}

#[test]
fn a_result_stays_signaling_when_late_input_overtakes_it() {
    let session = Arc::new(Accounting::default()).join(&details("realm", "alice"));
    assert!(session.received(Some(&signaling_call(true)), 1).is_ok());
    // The dealer has ended the call, but its result is still queued.
    assert!(session.received(Some(&signaling_call(false)), 1).is_ok());
    session.call_ignored();
    let result = Result_ {
        request_id: 1,
        details: HashMap::new(),
        payload: Payload::default(),
    };
    assert!(matches!(session.sent_kind(&result), Kind::Signaling));
    assert!(session.signaling.lock().unwrap().calls.is_empty());
}
