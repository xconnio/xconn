//! The portable client against the router over host TCP. These tests enable `std`, so MessagePack
//! runs through rmp-serde here; `benchmarks/bare-metal` links the no_std codecs.
use std::{
    collections::HashMap,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use embedded_io_async::{ErrorKind, ErrorType, Read, Write};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use wampproto::authenticators::{
    anonymous::AnonymousAuthenticator,
    authenticator::ClientAuthenticator,
    cryptosign::{CryptoSignAuthenticator, generate_cryptosign_keypair},
    server::{AuthRequest, AuthResponse, CRAKey, ServerAuthenticator},
    ticket::TicketAuthenticator,
    wampcra::WAMPCRAAuthenticator,
};
use wampproto::messages::goodbye::Goodbye;
use wampproto::messages::types::ByteArray;
use wampproto::messages::welcome::Welcome;
use wampproto::serializers::serializer::Serializer;
use wampproto::transports::rawsocket as rs;
use xconn::portable::{Config, Error, Session};
use xconn::router::{RealmConfig, Router};
use xconn::server::Server;
use xconn::{Codec, Result as RpcResult, Value};

/// A Tokio stream behind the embedded-io traits, as an application supplies its socket.
struct Socket<T>(T);

impl<T> ErrorType for Socket<T> {
    type Error = ErrorKind;
}

impl<T: AsyncRead + Unpin> Read for Socket<T> {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, ErrorKind> {
        self.0.read(buf).await.map_err(|_| ErrorKind::Other)
    }
}

impl<T: AsyncWrite + Unpin> Write for Socket<T> {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, ErrorKind> {
        self.0.write(buf).await.map_err(|_| ErrorKind::Other)
    }

    async fn flush(&mut self) -> Result<(), ErrorKind> {
        self.0.flush().await.map_err(|_| ErrorKind::Other)
    }
}

/// How many more bytes a [`Gated`] socket reads and writes before it stalls.
#[derive(Clone)]
struct Budget {
    read: Arc<AtomicUsize>,
    write: Arc<AtomicUsize>,
}

impl Budget {
    fn unlimited() -> Self {
        Self {
            read: Arc::new(AtomicUsize::new(usize::MAX)),
            write: Arc::new(AtomicUsize::new(usize::MAX)),
        }
    }
}

/// A socket that stalls once its budget runs out, so a test can drop a future mid-frame.
struct Gated {
    socket: Socket<TcpStream>,
    budget: Budget,
}

impl ErrorType for Gated {
    type Error = ErrorKind;
}

impl Read for Gated {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, ErrorKind> {
        let allowed = self.budget.read.load(Ordering::SeqCst).min(buf.len());
        if allowed == 0 {
            std::future::pending::<()>().await;
        }
        let read = self.socket.read(&mut buf[..allowed]).await?;
        self.budget.read.fetch_sub(read, Ordering::SeqCst);
        Ok(read)
    }
}

impl Write for Gated {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, ErrorKind> {
        let allowed = self.budget.write.load(Ordering::SeqCst).min(buf.len());
        if allowed == 0 {
            std::future::pending::<()>().await;
        }
        let written = self.socket.write(&buf[..allowed]).await?;
        self.budget.write.fetch_sub(written, Ordering::SeqCst);
        Ok(written)
    }

    async fn flush(&mut self) -> Result<(), ErrorKind> {
        self.socket.flush().await
    }
}

/// The device's Cryptosign key pair as hex: public, then private.
static KEYS: LazyLock<(String, String)> = LazyLock::new(|| generate_cryptosign_keypair().unwrap());

fn credentials(method: &str) -> Box<dyn ClientAuthenticator> {
    match method {
        "anonymous" => Box::new(AnonymousAuthenticator::new("device", HashMap::new())),
        "ticket" => Box::new(TicketAuthenticator::new("device", "secret", HashMap::new())),
        "wampcra" => Box::new(WAMPCRAAuthenticator::new("device", "secret", HashMap::new())),
        "cryptosign" => Box::new(CryptoSignAuthenticator::try_new("device", &KEYS.1, HashMap::new()).unwrap()),
        _ => unreachable!(),
    }
}

struct Policy;
impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        ["anonymous", "ticket", "wampcra", "cryptosign"]
            .map(String::from)
            .to_vec()
    }

    fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, wampproto::messages::types::Error> {
        let mut response = AuthResponse::new(&request.authid, "trusted");
        match request.method.as_str() {
            "ticket" if request.ticket.as_deref() != Some("secret") => {
                return Err(wampproto::messages::types::Error::new("bad ticket"));
            }
            "wampcra" => response.cra = Some(CRAKey::from_secret("secret", None)?),
            "cryptosign" if request.public_key.as_ref() != Some(&KEYS.0) => {
                return Err(wampproto::messages::types::Error::new("unknown key"));
            }
            _ => {}
        }
        Ok(response)
    }
}

async fn serve() -> (Router, Server) {
    let router = Router::new();
    router
        .add_realm(
            "realm",
            RealmConfig {
                authentication: Arc::new(|| Box::new(Policy)),
                ..Default::default()
            },
        )
        .unwrap();
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    (router, server)
}

async fn join(server: &Server, ticket: &str, config: Config) -> Result<Session<Socket<TcpStream>>, Error> {
    let socket = Socket(TcpStream::connect(server.local_addr).await.unwrap());
    let authenticator = TicketAuthenticator::new("device", ticket, HashMap::new());
    Session::join(socket, "realm", Codec::Cbor, Box::new(authenticator), config).await
}

fn args(event: &wampproto::messages::event::Event) -> Vec<Value> {
    event.payload.args().unwrap().unwrap().to_vec()
}

#[tokio::test]
async fn portable_session_publishes_subscribes_and_calls() {
    timeout(Duration::from_secs(10), async {
        let (router, server) = serve().await;
        let peer = router
            .connect_internal("realm", "peer", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let echo = peer
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .await
            .unwrap();
        assert!(echo.error.is_none());
        let (sender, mut received) = tokio::sync::mpsc::unbounded_channel();
        let from_device = peer
            .subscribe("from.device", move |event| {
                let sender = sender.clone();
                async move {
                    sender.send(event.args).unwrap();
                }
            })
            .await
            .unwrap();
        assert!(from_device.error.is_none());

        let mut session = join(&server, "secret", Config::default()).await.unwrap();
        assert_eq!(session.details().authid, "device");
        assert_eq!(session.details().auth_method, "ticket");

        let subscription = session.subscribe("to.device").await.unwrap();
        // A cancelled wait loses nothing.
        assert!(timeout(Duration::from_millis(50), session.next_event()).await.is_err());
        let publish = |value: i64| peer.publish("to.device").arg(value).option("acknowledge", true);
        assert!(publish(1).await.unwrap().unwrap().error.is_none());
        let event = session.next_event().await.unwrap();
        assert_eq!(event.subscription_id, subscription);
        assert_eq!(args(&event), vec![Value::Int(1)]);

        // An event that arrives before the RESULT waits in the queue.
        assert!(publish(2).await.unwrap().unwrap().error.is_none());
        let call_args = vec![Value::Str("ping".into()), Value::Bytes(ByteArray(vec![0xde, 0xad]))];
        let result = session.call("echo", call_args.clone(), HashMap::new()).await.unwrap();
        assert_eq!(result.args, call_args);
        assert_eq!(args(&session.next_event().await.unwrap()), vec![Value::Int(2)]);

        session
            .publish("from.device", vec![Value::Int(3)], HashMap::new())
            .await
            .unwrap();
        assert_eq!(received.recv().await.unwrap(), vec![Value::Int(3)]);

        // A dropped call still reaches the router, and its late RESULT is discarded.
        assert!(
            timeout(
                Duration::ZERO,
                session.call("echo", vec![Value::Int(4)], HashMap::new())
            )
            .await
            .is_err()
        );
        let result = session.call("echo", vec![Value::Int(5)], HashMap::new()).await.unwrap();
        assert_eq!(result.args, vec![Value::Int(5)]);

        // An ERROR reply leaves the session open.
        match session.call("missing", Vec::new(), HashMap::new()).await {
            Err(Error::Wamp(error)) => assert_eq!(error.uri, "wamp.error.no_such_procedure"),
            other => panic!("expected an ERROR reply, got {other:?}"),
        }
        session.unsubscribe(subscription).await.unwrap();
        assert!(matches!(session.unsubscribe(subscription).await, Err(Error::Wamp(_))));
        session.leave().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn every_serializer_and_authentication_method_works() {
    timeout(Duration::from_secs(30), async {
        let (router, server) = serve().await;
        let peer = router
            .connect_internal("realm", "peer", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let echo = peer
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .await
            .unwrap();
        assert!(echo.error.is_none());
        let (sender, mut received) = tokio::sync::mpsc::unbounded_channel();
        let from_device = peer
            .subscribe("from.device", move |event| {
                let sender = sender.clone();
                async move {
                    sender.send(event.args).unwrap();
                }
            })
            .await
            .unwrap();
        assert!(from_device.error.is_none());

        let payload = vec![Value::Str("ping".into()), Value::Bytes(ByteArray(vec![0, 0xde, 0xad]))];
        for codec in [Codec::Cbor, Codec::MsgPack, Codec::Json] {
            for method in ["anonymous", "ticket", "wampcra", "cryptosign"] {
                let socket = Socket(TcpStream::connect(server.local_addr).await.unwrap());
                let mut session = Session::join(socket, "realm", codec, credentials(method), Config::default())
                    .await
                    .unwrap();
                assert_eq!(session.details().auth_method, method);

                session.subscribe("to.device").await.unwrap();
                let published = peer
                    .publish("to.device")
                    .args(payload.clone())
                    .option("acknowledge", true);
                assert!(published.await.unwrap().unwrap().error.is_none());
                assert_eq!(args(&session.next_event().await.unwrap()), payload);

                let result = session.call("echo", payload.clone(), HashMap::new()).await.unwrap();
                assert_eq!(result.args, payload, "{codec:?} {method}");

                session
                    .publish("from.device", payload.clone(), HashMap::new())
                    .await
                    .unwrap();
                assert_eq!(received.recv().await.unwrap(), payload);
                session.leave().await.unwrap();
            }
        }
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn events_beyond_the_queue_limit_close_the_session() {
    timeout(Duration::from_secs(10), async {
        let (router, server) = serve().await;
        let peer = router
            .connect_internal("realm", "peer", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let config = Config {
            max_queued_events: 1,
            ..Default::default()
        };
        let mut session = join(&server, "secret", config).await.unwrap();
        session.subscribe("to.device").await.unwrap();
        for value in [1, 2] {
            let published = peer.publish("to.device").arg(value).option("acknowledge", true);
            assert!(published.await.unwrap().unwrap().error.is_none());
        }
        assert!(matches!(
            session.call("echo", Vec::new(), HashMap::new()).await,
            Err(Error::EventQueueFull)
        ));
        assert!(matches!(session.subscribe("to.device").await, Err(Error::Closed)));
        assert!(matches!(session.next_event().await, Err(Error::Closed)));
        router.close();
    })
    .await
    .unwrap();
}

async fn call_echo(session: &mut Session<Gated>, value: i64) -> Result<Vec<Value>, Error> {
    let result = session.call("echo", vec![Value::Int(value)], HashMap::new()).await?;
    Ok(result.args)
}

#[tokio::test]
async fn dropped_reads_and_writes_resume_where_they_stopped() {
    timeout(Duration::from_secs(10), async {
        let (router, server) = serve().await;
        let peer = router
            .connect_internal("realm", "peer", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let echo = peer
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .await
            .unwrap();
        assert!(echo.error.is_none());
        let budget = Budget::unlimited();
        let socket = Gated {
            socket: Socket(TcpStream::connect(server.local_addr).await.unwrap()),
            budget: budget.clone(),
        };
        let authenticator = TicketAuthenticator::new("device", "secret", HashMap::new());
        let mut session = Session::join(socket, "realm", Codec::Cbor, Box::new(authenticator), Config::default())
            .await
            .unwrap();
        let stall = Duration::from_millis(200);

        // A CALL dropped after part of its header is finished before the next one, and the
        // late RESULT is discarded.
        budget.write.store(3, Ordering::SeqCst);
        assert!(timeout(stall, call_echo(&mut session, 1)).await.is_err());
        assert_eq!(budget.write.swap(usize::MAX, Ordering::SeqCst), 0);
        assert_eq!(call_echo(&mut session, 2).await.unwrap(), vec![Value::Int(2)]);

        // A RESULT dropped partway is read to its end, then discarded.
        budget.read.store(6, Ordering::SeqCst);
        assert!(timeout(stall, call_echo(&mut session, 3)).await.is_err());
        assert_eq!(budget.read.swap(usize::MAX, Ordering::SeqCst), 0);
        assert_eq!(call_echo(&mut session, 4).await.unwrap(), vec![Value::Int(4)]);
        session.leave().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_dropped_goodbye_reply_still_ends_the_session() {
    timeout(Duration::from_secs(10), async {
        let (addr, accepted) = fake_router().await;
        let frame = |message: &dyn wampproto::messages::message::Message| {
            let data = Codec::Cbor.serialize(message).unwrap();
            let mut frame = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Wamp, data.len())).to_vec();
            frame.extend(data);
            frame
        };
        let welcome = frame(&Welcome {
            session_id: 1,
            realm: "realm".into(),
            authid: "device".into(),
            auth_role: "anonymous".into(),
            details: HashMap::from([(
                "roles".into(),
                Value::Dict(HashMap::from([("dealer".into(), Value::Dict(HashMap::new()))])),
            )]),
        });
        let goodbye = frame(&Goodbye {
            details: HashMap::new(),
            reason: "wamp.close.system_shutdown".into(),
        });
        let router = tokio::spawn(async move {
            let mut stream = accepted.await.unwrap();
            let mut header = [0; 4];
            stream.read_exact(&mut header).await.unwrap();
            let hello = rs::receive_message_header(&header).unwrap();
            stream.read_exact(&mut vec![0; hello.length()]).await.unwrap();
            stream.write_all(&welcome).await.unwrap();
            stream.write_all(&goodbye).await.unwrap();
            // Nothing follows: neither the rest of the reply nor a later request.
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.unwrap();
            assert!(rest.is_empty());
        });

        let budget = Budget::unlimited();
        let socket = Gated {
            socket: Socket(TcpStream::connect(addr).await.unwrap()),
            budget: budget.clone(),
        };
        let config = Config {
            max_message_size: 512,
            ..Default::default()
        };
        let authenticator = Box::new(AnonymousAuthenticator::default());
        let mut session = Session::join(socket, "realm", Codec::Cbor, authenticator, config)
            .await
            .unwrap();
        budget.write.store(0, Ordering::SeqCst);
        assert!(timeout(Duration::from_millis(200), session.next_event()).await.is_err());
        budget.write.store(usize::MAX, Ordering::SeqCst);
        assert!(matches!(
            session.call("echo", Vec::new(), HashMap::new()).await,
            Err(Error::Closed)
        ));
        drop(session);
        router.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wrong_ticket_is_rejected() {
    let (router, server) = serve().await;
    match timeout(Duration::from_secs(10), join(&server, "wrong", Config::default()))
        .await
        .unwrap()
    {
        Err(Error::Aborted(reason)) => assert_eq!(reason, "wamp.error.authentication_failed"),
        other => panic!("expected ABORT, got {:?}", other.map(|_| ())),
    }
    router.close();
}

/// Accepts one connection and answers the RawSocket handshake with a 512-byte limit.
async fn fake_router() -> (std::net::SocketAddr, tokio::task::JoinHandle<TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4];
        stream.read_exact(&mut request).await.unwrap();
        assert_eq!(rs::receive_handshake(&request).unwrap().max_message_size(), 512);
        let response = rs::send_handshake(&rs::Handshake::new(Codec::Cbor, 512)).unwrap();
        stream.write_all(&response).await.unwrap();
        stream
    });
    (addr, accepted)
}

async fn join_fake(addr: std::net::SocketAddr) -> Result<Session<Socket<TcpStream>>, Error> {
    let socket = Socket(TcpStream::connect(addr).await.unwrap());
    let config = Config {
        max_message_size: 512,
        ..Default::default()
    };
    let authenticator = Box::new(AnonymousAuthenticator::default());
    Session::join(socket, "realm", Codec::Cbor, authenticator, config).await
}

#[tokio::test]
async fn pings_are_answered_and_oversized_frames_rejected_before_their_payload() {
    timeout(Duration::from_secs(10), async {
        let (addr, accepted) = fake_router().await;
        let router = tokio::spawn(async move {
            let mut stream = accepted.await.unwrap();
            let mut header = [0; 4];
            stream.read_exact(&mut header).await.unwrap();
            let hello = rs::receive_message_header(&header).unwrap();
            stream.read_exact(&mut vec![0; hello.length()]).await.unwrap();

            let mut ping = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Ping, 2)).to_vec();
            ping.extend_from_slice(b"hi");
            stream.write_all(&ping).await.unwrap();
            let mut pong = [0; 6];
            stream.read_exact(&mut pong).await.unwrap();
            assert!(matches!(
                rs::receive_message_header(&pong[..4]).unwrap().kind(),
                rs::Message::Pong
            ));
            assert_eq!(&pong[4..], b"hi");

            // Only the header: a client waiting for the payload would hang.
            let oversized = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Wamp, 513));
            stream.write_all(&oversized).await.unwrap();
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        });
        assert!(matches!(join_fake(addr).await, Err(Error::Protocol(_))));
        router.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn router_disconnect_closes_the_session() {
    timeout(Duration::from_secs(10), async {
        let (addr, accepted) = fake_router().await;
        tokio::spawn(async move {
            let mut stream = accepted.await.unwrap();
            let mut header = [0; 4];
            stream.read_exact(&mut header).await.unwrap();
            let hello = rs::receive_message_header(&header).unwrap();
            stream.read_exact(&mut vec![0; hello.length()]).await.unwrap();
        });
        assert!(matches!(join_fake(addr).await, Err(Error::Closed)));
    })
    .await
    .unwrap();
}
