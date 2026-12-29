//! Joins an XConn router over Wi-Fi, publishes a reading every five seconds and logs the events it
//! receives. It reconnects when Wi-Fi or the router goes away. The settings are read from
//! environment variables at build time; see the README.
#![no_std]
#![no_main]

extern crate alloc;

use alloc::{boxed::Box, string::String};
use core::net::SocketAddrV4;

use embassy_executor::Spawner;
use embassy_net::{Runner, StackResources, tcp::TcpSocket};
use embassy_time::{Duration, Timer};
use esp_backtrace as _;
use esp_hal::{clock::CpuClock, rng::Rng, timer::timg::TimerGroup};
use esp_radio::wifi::{ClientConfig, ModeConfig, WifiController, WifiDevice, WifiEvent};
use log::{info, warn};

esp_bootloader_esp_idf::esp_app_desc!();

const WIFI_SSID: &str = env!("WIFI_SSID");
const WIFI_PASSWORD: &str = env!("WIFI_PASSWORD");
/// The router's RawSocket listener, as `address:port`.
const ROUTER: &str = env!("XCONN_ROUTER");

#[esp_rtos::main]
async fn main(spawner: Spawner) -> ! {
    esp_println::logger::init_logger_from_env();
    let peripherals = esp_hal::init(esp_hal::Config::default().with_cpu_clock(CpuClock::max()));
    esp_alloc::heap_allocator!(#[esp_hal::ram(reclaimed)] size: 98768);
    esp_rtos::start(TimerGroup::new(peripherals.TIMG0).timer0);

    let radio = Box::leak(Box::new(esp_radio::init().unwrap()));
    let (controller, interfaces) = esp_radio::wifi::new(radio, peripherals.WIFI, Default::default()).unwrap();
    let rng = Rng::new();
    let seed = u64::from(rng.random()) << 32 | u64::from(rng.random());
    let resources = Box::leak(Box::new(StackResources::<2>::new()));
    let config = embassy_net::Config::dhcpv4(Default::default());
    let (stack, runner) = embassy_net::new(interfaces.sta, config, resources, seed);
    spawner.spawn(wifi(controller)).unwrap();
    spawner.spawn(network(runner)).unwrap();

    let router: SocketAddrV4 = ROUTER.parse().expect("XCONN_ROUTER must be an IPv4 address and port");
    stack.wait_config_up().await;
    if let Some(config) = stack.config_v4() {
        info!("IP address {}", config.address);
    }
    let mut retry = Duration::from_secs(1);
    loop {
        stack.wait_config_up().await;
        let (mut rx, mut tx) = ([0; 2048], [0; 2048]);
        let mut socket = TcpSocket::new(stack, &mut rx, &mut tx);
        // Without an acknowledgement for this long, the connection counts as lost.
        socket.set_timeout(Some(Duration::from_secs(15)));
        match socket.connect(router).await {
            Ok(()) => {
                info!("Connected to {router}");
                if connected(socket).await {
                    retry = Duration::from_secs(1);
                }
            }
            Err(e) => warn!("Connecting to {router} failed: {e:?}"),
        }
        log_heap();
        info!("Reconnecting in {} s", retry.as_secs());
        Timer::after(retry).await;
        retry = (retry * 2).min(Duration::from_secs(30));
    }
}

/// Keeps the station connected to the access point.
#[embassy_executor::task]
async fn wifi(mut controller: WifiController<'static>) {
    let client = ClientConfig::default()
        .with_ssid(String::from(WIFI_SSID))
        .with_password(String::from(WIFI_PASSWORD));
    controller.set_config(&ModeConfig::Client(client)).unwrap();
    controller.start_async().await.unwrap();
    loop {
        match controller.connect_async().await {
            Ok(()) => {
                info!("Wi-Fi connected to {WIFI_SSID}");
                controller.wait_for_event(WifiEvent::StaDisconnected).await;
                warn!("Wi-Fi disconnected");
            }
            Err(e) => warn!("Wi-Fi connection failed: {e:?}"),
        }
        Timer::after(Duration::from_secs(2)).await;
    }
}

#[embassy_executor::task]
async fn network(mut runner: Runner<'static, WifiDevice<'static>>) {
    runner.run().await
}

/// Heap use so far, including Wi-Fi's.
fn log_heap() {
    let stats = esp_alloc::HEAP.stats();
    info!("Heap: {} bytes used, peak {}", stats.current_usage, stats.max_usage);
}

/// The baseline: holds the connection until the router closes it.
#[cfg(not(feature = "client"))]
async fn connected(mut socket: TcpSocket<'_>) -> bool {
    log_heap();
    while let Ok(1..) = socket.read(&mut [0; 64]).await {}
    warn!("Connection closed");
    true
}

/// Returns whether the session joined and subscribed, which starts the backoff over.
#[cfg(feature = "client")]
async fn connected(socket: TcpSocket<'_>) -> bool {
    let mut session = match client::join(socket).await {
        Ok(session) => session,
        Err(e) => {
            warn!("Joining failed: {e:?}");
            return false;
        }
    };
    if let Err(e) = client::run(&mut session).await {
        warn!("Session ended: {e:?}");
    }
    true
}

#[cfg(feature = "client")]
mod client {
    use alloc::{boxed::Box, vec};

    use embassy_futures::select::{Either, select};
    use embassy_net::tcp::TcpSocket;
    use embassy_time::{Duration, Ticker};
    use log::info;
    use wampproto::authenticators::authenticator::ClientAuthenticator;
    use wampproto::messages::types::Value;
    use wampproto::{HashMap, serializers::codec::Codec};
    use xconn::portable::{Config, Error, Session};

    const REALM: &str = match option_env!("XCONN_REALM") {
        Some(realm) => realm,
        None => "realm1",
    };
    const AUTHID: &str = match option_env!("XCONN_AUTHID") {
        Some(authid) => authid,
        None => "esp32",
    };
    const READINGS: &str = "example.esp32.readings";
    const COMMANDS: &str = "example.esp32.commands";

    #[cfg(feature = "msgpack")]
    const CODEC: Codec = Codec::MsgPack;
    #[cfg(all(feature = "cbor", not(feature = "msgpack")))]
    const CODEC: Codec = Codec::Cbor;
    #[cfg(all(feature = "json", not(any(feature = "msgpack", feature = "cbor"))))]
    const CODEC: Codec = Codec::Json;
    #[cfg(not(any(feature = "msgpack", feature = "cbor", feature = "json")))]
    compile_error!("enable a serializer: msgpack, cbor or json");

    #[cfg(feature = "cryptosign")]
    fn authenticator() -> Box<dyn ClientAuthenticator> {
        use wampproto::authenticators::cryptosign::CryptoSignAuthenticator;
        let key = env!("XCONN_PRIVATE_KEY");
        Box::new(CryptoSignAuthenticator::try_new(AUTHID, key, HashMap::new()).expect("invalid XCONN_PRIVATE_KEY"))
    }

    #[cfg(not(feature = "cryptosign"))]
    fn authenticator() -> Box<dyn ClientAuthenticator> {
        use wampproto::authenticators::ticket::TicketAuthenticator;
        Box::new(TicketAuthenticator::new(AUTHID, env!("XCONN_TICKET"), HashMap::new()))
    }

    pub(super) async fn join(socket: TcpSocket<'_>) -> Result<Session<TcpSocket<'_>>, Error> {
        // Small limits for a device with little memory.
        let config = Config {
            max_message_size: 4096,
            max_queued_events: 4,
        };
        let mut session = Session::join(socket, REALM, CODEC, authenticator(), config).await?;
        let details = session.details();
        info!("Joined {REALM} as {} with {}", details.authid, details.auth_method);
        session.subscribe(COMMANDS).await?;
        super::log_heap();
        Ok(session)
    }

    pub(super) async fn run(session: &mut Session<TcpSocket<'_>>) -> Result<(), Error> {
        let mut ticker = Ticker::every(Duration::from_secs(5));
        let mut count = 0;
        loop {
            match select(session.next_event(), ticker.next()).await {
                Either::First(event) => info!("Event: {:?}", event?.payload.args().ok().flatten()),
                Either::Second(()) => {
                    count += 1;
                    let used = esp_alloc::HEAP.used() as i64;
                    let args = vec![Value::Int(count), Value::Int(used)];
                    session.publish(READINGS, args, HashMap::new()).await?;
                    info!("Published reading {count}");
                }
            }
        }
    }
}
