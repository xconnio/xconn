use xconn_cluster::handshake::{Error, Handshake, Local, MAX_FRAME, MIN_MAX_FRAME, Peer, Progress};
use xconn_cluster::wire::{self, DEFAULT_MAX_FRAME, Frame, GoodbyeReason, MAGIC};

const SECRET: [u8; 32] = [0x5a; 32];
const NONCE_A: [u8; 16] = [0xa1; 16];
const NONCE_B: [u8; 16] = [0xb2; 16];

fn local(node: u16, cluster: &str, secret: &[u8]) -> Local {
    Local::new(
        node,
        100 + u64::from(node),
        cluster.into(),
        secret.into(),
        0b10 | u64::from(node),
        DEFAULT_MAX_FRAME as u64,
    )
    .unwrap()
}

fn peer_of(node: u16) -> Peer {
    Peer {
        node,
        incarnation: 100 + u64::from(node),
        features: 0b10 | u64::from(node),
        max_frame: DEFAULT_MAX_FRAME as u64,
    }
}

/// Dialer bytes after `dial`, acceptor bytes after Hello, dialer bytes after Welcome.
struct Exchange {
    hello: Vec<u8>,
    welcome: Vec<u8>,
    auth: Vec<u8>,
}

fn exchange(dialer: &Local, acceptor: &Local) -> Exchange {
    let mut hello = Vec::new();
    let mut d = Handshake::dial(dialer, None, NONCE_A, &mut hello);
    let mut a = Handshake::accept(acceptor, NONCE_B);
    let mut welcome = Vec::new();
    assert_eq!(a.receive(&hello, &mut welcome).unwrap().used, hello.len());
    let mut auth = Vec::new();
    assert_eq!(d.receive(&welcome, &mut auth).unwrap().used, welcome.len());
    Exchange { hello, welcome, auth }
}

fn frame(bytes: &[u8]) -> Frame<'_> {
    wire::decode(bytes, DEFAULT_MAX_FRAME).unwrap().unwrap().0
}

fn encoded(frame: &Frame<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    wire::encode(frame, &mut out).unwrap();
    out
}

#[test]
fn both_sides_authenticate() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let mut hello = Vec::new();
    let mut d = Handshake::dial(&dialer, Some(7), NONCE_A, &mut hello);
    assert!(hello.starts_with(&MAGIC));
    let mut a = Handshake::accept(&acceptor, NONCE_B);

    let mut welcome = Vec::new();
    let progress = a.receive(&hello, &mut welcome).unwrap();
    assert_eq!(
        progress,
        Progress {
            used: hello.len(),
            peer: None
        }
    );
    assert!(welcome.starts_with(&MAGIC));

    let mut auth = Vec::new();
    let progress = d.receive(&welcome, &mut auth).unwrap();
    assert_eq!(progress.peer, Some(peer_of(7)));
    assert_eq!(d.peer(), Some(peer_of(7)));

    let mut nothing = Vec::new();
    let progress = a.receive(&auth, &mut nothing).unwrap();
    assert_eq!(
        progress,
        Progress {
            used: auth.len(),
            peer: Some(peer_of(3))
        }
    );
    assert!(nothing.is_empty());
}

#[test]
fn bytes_arriving_one_at_a_time() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let mut hello = Vec::new();
    let mut d = Handshake::dial(&dialer, Some(7), NONCE_A, &mut hello);
    let mut a = Handshake::accept(&acceptor, NONCE_B);

    let feed = |handshake: &mut Handshake<'_>, bytes: &[u8]| {
        let mut out = Vec::new();
        let mut pending = Vec::new();
        let mut peer = None;
        for &byte in bytes {
            pending.push(byte);
            let progress = handshake.receive(&pending, &mut out).unwrap();
            pending.drain(..progress.used);
            peer = peer.or(progress.peer);
        }
        assert!(pending.is_empty());
        (out, peer)
    };
    let (welcome, _) = feed(&mut a, &hello);
    let (auth, peer) = feed(&mut d, &welcome);
    assert_eq!(peer, Some(peer_of(7)));
    let (_, peer) = feed(&mut a, &auth);
    assert_eq!(peer, Some(peer_of(3)));
}

#[test]
fn bytes_after_auth_are_left_for_the_link() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let Exchange { hello, mut auth, .. } = exchange(&dialer, &acceptor);
    let mut a = Handshake::accept(&acceptor, NONCE_B);
    a.receive(&hello, &mut Vec::new()).unwrap();
    let auth_len = auth.len();
    // The dialer sends SyncStart in the same write as Auth.
    auth.extend_from_slice(&encoded(&Frame::SyncStart));
    let progress = a.receive(&auth, &mut Vec::new()).unwrap();
    assert_eq!(progress.used, auth_len);
    assert_eq!(progress.peer, Some(peer_of(3)));
}

#[test]
fn wrong_secret_fails_on_either_side() {
    let other = [0x11; 32];
    // The acceptor's Welcome does not verify at the dialer.
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &other));
    let mut hello = Vec::new();
    let mut d = Handshake::dial(&dialer, Some(7), NONCE_A, &mut hello);
    let mut welcome = Vec::new();
    Handshake::accept(&acceptor, NONCE_B)
        .receive(&hello, &mut welcome)
        .unwrap();
    let mut auth = Vec::new();
    assert_eq!(d.receive(&welcome, &mut auth), Err(Error::Mac));
    assert!(auth.is_empty(), "the dialer proves nothing to an unproven acceptor");

    // A dialer without the secret cannot forge Auth.
    let honest = local(7, "prod", &SECRET);
    let mut a = Handshake::accept(&honest, NONCE_B);
    a.receive(&hello, &mut Vec::new()).unwrap();
    let forged = encoded(&Frame::Auth { mac: [0; 32] });
    assert_eq!(a.receive(&forged, &mut Vec::new()), Err(Error::Mac));
}

#[test]
fn fields_changed_in_transit_break_the_mac() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let exchange = exchange(&dialer, &acceptor);

    // Lower the acceptor's frame limit in Welcome, keeping its MAC.
    let Frame::Welcome {
        node,
        incarnation,
        nonce,
        mac,
        features,
        ..
    } = frame(&exchange.welcome[MAGIC.len()..])
    else {
        panic!("not a Welcome")
    };
    let mut tampered = MAGIC.to_vec();
    tampered.extend_from_slice(&encoded(&Frame::Welcome {
        node,
        incarnation,
        nonce,
        mac,
        features,
        max_frame: MIN_MAX_FRAME,
    }));
    let mut d = Handshake::dial(&dialer, Some(7), NONCE_A, &mut Vec::new());
    assert_eq!(d.receive(&tampered, &mut Vec::new()), Err(Error::Mac));

    // Change the dialer's features in Hello: the acceptor's Welcome then covers the wrong value.
    let Frame::Hello {
        node,
        incarnation,
        cluster,
        nonce,
        max_frame,
        ..
    } = frame(&exchange.hello[MAGIC.len()..])
    else {
        panic!("not a Hello")
    };
    let mut tampered = MAGIC.to_vec();
    tampered.extend_from_slice(&encoded(&Frame::Hello {
        node,
        incarnation,
        cluster,
        nonce,
        features: 0,
        max_frame,
    }));
    let mut welcome = Vec::new();
    Handshake::accept(&acceptor, NONCE_B)
        .receive(&tampered, &mut welcome)
        .unwrap();
    let mut d = Handshake::dial(&dialer, Some(7), NONCE_A, &mut Vec::new());
    assert_eq!(d.receive(&welcome, &mut Vec::new()), Err(Error::Mac));
}

#[test]
fn a_recorded_auth_does_not_replay() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let recorded = exchange(&dialer, &acceptor);
    // Same Hello again, but the acceptor picks a fresh nonce.
    let mut a = Handshake::accept(&acceptor, [0xc3; 16]);
    a.receive(&recorded.hello, &mut Vec::new()).unwrap();
    assert_eq!(a.receive(&recorded.auth, &mut Vec::new()), Err(Error::Mac));
}

#[test]
fn cluster_and_node_rules() {
    let acceptor = local(7, "prod", &SECRET);
    let accept = |dialer: &Local| {
        let mut hello = Vec::new();
        Handshake::dial(dialer, None, NONCE_A, &mut hello);
        Handshake::accept(&acceptor, NONCE_B).receive(&hello, &mut Vec::new())
    };
    assert_eq!(accept(&local(3, "staging", &SECRET)), Err(Error::Cluster));
    // The same node ID, and a higher one that should have waited to be dialed.
    assert_eq!(accept(&local(7, "prod", &SECRET)), Err(Error::Node(7)));
    assert_eq!(accept(&local(9, "prod", &SECRET)), Err(Error::Node(9)));

    // A dialer that reached a lower node ID refuses its Welcome.
    let dialer = local(7, "prod", &SECRET);
    let mut d = Handshake::dial(&dialer, None, NONCE_A, &mut Vec::new());
    let mut welcome = MAGIC.to_vec();
    welcome.extend_from_slice(&encoded(&Frame::Welcome {
        node: 3,
        incarnation: 1,
        nonce: NONCE_B,
        mac: [0; 32],
        features: 0,
        max_frame: DEFAULT_MAX_FRAME as u64,
    }));
    assert_eq!(d.receive(&welcome, &mut Vec::new()), Err(Error::Node(3)));
}

#[test]
fn small_frame_limits_are_refused() {
    let acceptor = local(7, "prod", &SECRET);
    let mut hello = MAGIC.to_vec();
    hello.extend_from_slice(&encoded(&Frame::Hello {
        node: 3,
        incarnation: 1,
        cluster: "prod",
        nonce: NONCE_A,
        features: 0,
        max_frame: MIN_MAX_FRAME - 1,
    }));
    assert_eq!(
        Handshake::accept(&acceptor, NONCE_B).receive(&hello, &mut Vec::new()),
        Err(Error::MaxFrame(MIN_MAX_FRAME - 1))
    );
}

#[test]
fn bad_openings() {
    let acceptor = local(7, "prod", &SECRET);
    let receive = |bytes: &[u8]| Handshake::accept(&acceptor, NONCE_B).receive(bytes, &mut Vec::new());
    assert_eq!(receive(b"GET / HTTP/1.1"), Err(Error::Magic));
    assert_eq!(receive(b"XCL\x02"), Err(Error::Version(2)));
    // Too short to judge yet.
    assert_eq!(receive(b"XC"), Ok(Progress { used: 0, peer: None }));

    let after_magic = |frame: &Frame<'_>| {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&encoded(frame));
        receive(&bytes)
    };
    assert_eq!(after_magic(&Frame::Ping { token: 1 }), Err(Error::Unexpected));
    assert_eq!(after_magic(&Frame::Auth { mac: [0; 32] }), Err(Error::Unexpected));
    assert_eq!(
        after_magic(&Frame::Goodbye {
            reason: GoodbyeReason::Shutdown
        }),
        Err(Error::Goodbye(GoodbyeReason::Shutdown))
    );
}

#[test]
fn large_frames_are_refused_before_authentication() {
    let acceptor = local(7, "prod", &SECRET);
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&encoded(&Frame::Define {
        id: 1,
        value: &"x".repeat(MAX_FRAME),
    }));
    assert!(matches!(
        Handshake::accept(&acceptor, NONCE_B).receive(&bytes, &mut Vec::new()),
        Err(Error::Wire(wire::Error::FrameSize(_)))
    ));
}

#[test]
fn local_config_is_checked() {
    let new = |node, cluster: &str, secret: &[u8], max_frame| {
        Local::new(node, 1, cluster.into(), secret.into(), 0, max_frame).map(|_| ())
    };
    let max = DEFAULT_MAX_FRAME as u64;
    assert_eq!(new(1, "prod", &SECRET, max), Ok(()));
    assert_eq!(new(0, "prod", &SECRET, max), Err(Error::Config("node ID")));
    assert_eq!(new(1024, "prod", &SECRET, max), Err(Error::Config("node ID")));
    assert_eq!(new(1, "", &SECRET, max), Err(Error::Config("cluster name")));
    assert_eq!(
        new(1, &"c".repeat(256), &SECRET, max),
        Err(Error::Config("cluster name"))
    );
    assert_eq!(new(1, "prod", &SECRET[..31], max), Err(Error::Config("secret")));
    assert_eq!(
        new(1, "prod", &SECRET, MIN_MAX_FRAME - 1),
        Err(Error::Config("frame limit"))
    );
}

#[test]
fn local_debug_hides_the_secret() {
    let debug = format!("{:?}", local(3, "prod", &SECRET));
    assert!(debug.contains("prod"));
    assert!(
        !debug.contains("secret") && !debug.contains("90"),
        "secret leaked: {debug}"
    );
}

#[test]
fn dialer_refuses_a_node_it_did_not_dial() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let Exchange { welcome, .. } = exchange(&dialer, &acceptor);
    // The address was meant to be node 5, but node 7 answers there.
    let mut d = Handshake::dial(&dialer, Some(5), NONCE_A, &mut Vec::new());
    let mut auth = Vec::new();
    assert_eq!(d.receive(&welcome, &mut auth), Err(Error::Node(7)));
    assert!(auth.is_empty());
    // With no expected node, any higher node is accepted and named in the result.
    let mut d = Handshake::dial(&dialer, None, NONCE_A, &mut Vec::new());
    assert_eq!(d.receive(&welcome, &mut Vec::new()).unwrap().peer, Some(peer_of(7)));
}

#[test]
fn a_failed_handshake_stays_failed() {
    let (dialer, acceptor) = (local(3, "prod", &SECRET), local(7, "prod", &SECRET));
    let Exchange { hello, auth, .. } = exchange(&dialer, &acceptor);
    let mut a = Handshake::accept(&acceptor, NONCE_B);
    a.receive(&hello, &mut Vec::new()).unwrap();
    let forged = encoded(&Frame::Auth { mac: [0; 32] });
    assert_eq!(a.receive(&forged, &mut Vec::new()), Err(Error::Mac));
    // The right Auth after a wrong guess is refused too: no second try on the same nonce.
    assert_eq!(a.receive(&auth, &mut Vec::new()), Err(Error::Mac));
    assert_eq!(a.peer(), None);
}
