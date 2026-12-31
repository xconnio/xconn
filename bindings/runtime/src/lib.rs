//! Foreign-language ownership and scheduling. Networking and WAMP stay in xconn.
mod callbacks;
mod client;
mod crypto;
mod jobs;
pub mod protocol;
#[cfg(feature = "quic")]
mod quic;
mod resources;
mod router;
mod services;
#[cfg(feature = "quic")]
mod streams;
mod values;
#[cfg(feature = "webtransport")]
mod webtransport;

#[cfg(feature = "webrtc")]
mod webrtc;
pub use jobs::{cancel, execute, ready, submit, submit_with_completion, take};
pub use resources::close;
use std::collections::HashMap;
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
};
use values::{handle_field, string_field};
pub use xconn::{Value, wampproto::messages::types::ByteArray};

pub type Result<T> = std::result::Result<T, String>;

static CLIENT_WORKERS: OnceLock<usize> = OnceLock::new();

/// Sets how many workers run client operations, before the first one starts; the default is
/// one. A host whose callbacks can block a worker, like Python's on the GIL, needs more.
pub fn set_client_workers(workers: usize) {
    let _ = CLIENT_WORKERS.set(workers.max(1));
}

/// Runs client operations and the sessions they open.
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        // One worker keeps each message's task handoffs on one thread: waking a second costs
        // more per round trip than it adds for a client's few sessions.
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(*CLIENT_WORKERS.get_or_init(|| 1))
            .enable_all()
            .build()
            .expect("binding runtime")
    })
}

/// Runs routers and listeners, and the sessions they accept. Built on first use.
fn server_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("binding server runtime")
    })
}

/// Whether `method` starts or manages a router or listener, or attaches an accepted connection
/// to a router. A session the host opens to its own router (`connect_local` or
/// `connect_internal`) is a client.
fn is_server_method(method: &str) -> bool {
    matches!(
        method,
        "connect_base"
            | "listen"
            | "quic_listen"
            | "webtransport_listen"
            | "realm_add"
            | "realm_alias"
            | "realm_authorizer"
            | "realm_remove"
            | "role_add"
            | "role_remove"
            | "router_new"
    )
}

fn id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

async fn dispatch(request_value: Value) -> Result<resources::Output> {
    let f = values::into_dictionary(request_value)?;
    let timeout = values::duration_field(&f, "operation_timeout", None)?;
    match timeout.filter(|duration| !duration.is_zero()) {
        Some(timeout) => tokio::time::timeout(timeout, dispatch_fields(f))
            .await
            .map_err(|_| "operation timed out".to_string())?,
        None => dispatch_fields(f).await,
    }
}

async fn dispatch_fields(mut f: HashMap<String, Value>) -> Result<resources::Output> {
    let method = values::string_field(&f, "method")?;

    #[cfg(not(feature = "webrtc"))]
    if method == "webrtc_peer_start" {
        return Ok(resources::Output::plain(Value::Null));
    }

    #[cfg(feature = "webrtc")]
    if method.starts_with("webrtc_") {
        return webrtc::dispatch(&method, f).await;
    }

    #[cfg(feature = "webtransport")]
    if method.starts_with("webtransport_") {
        return webtransport::dispatch(&method, f).await;
    }
    #[cfg(feature = "rpc-streams")]
    if method.starts_with("rpc_stream_") {
        return streams::dispatch(&method, f).await;
    }

    #[cfg(feature = "quic")]
    if matches!(
        method.as_str(),
        "quic_read" | "quic_write" | "quic_finish" | "quic_deadlines"
    ) {
        return streams::dispatch(&method, f).await;
    }

    #[cfg(feature = "quic")]
    if method.starts_with("quic_") {
        return quic::dispatch(&method, f).await;
    }

    if method.starts_with("service_") {
        return services::dispatch(&method, f).await;
    }

    let plain = |value| Ok(resources::Output::plain(value));

    match method.as_str() {
        "protocol" => {
            let input = match f.get("input") {
                Some(Value::Bytes(bytes)) => &bytes.0,
                _ => return Err("expected protocol input bytes".into()),
            };
            let operation = u32::try_from(handle_field(&f, "operation")?).map_err(|_| "invalid operation")?;
            let serializer = u32::try_from(handle_field(&f, "codec")?).map_err(|_| "invalid codec")?;
            plain(Value::Bytes(ByteArray(protocol::dispatch(
                operation, serializer, input,
            )?)))
        }
        "protocol_call" => {
            let args = f.remove("args").unwrap_or(Value::List(vec![]));
            plain(protocol::call(Value::List(vec![
                Value::Str(string_field(&f, "name")?),
                args,
            ]))?)
        }
        "guard_request" => {
            let kwargs = values::request_kwargs(&mut f)?.unwrap_or_default();
            plain(match xconn::SubscriptionGuardRequest::from_kwargs(kwargs) {
                Some(request) => values::object_value([
                    ("topic", Value::Str(request.topic)),
                    ("session", Value::Int(request.session_id)),
                    ("authid", Value::Str(request.authid)),
                    ("authrole", Value::Str(request.authrole)),
                ]),
                None => values::object_value([(
                    "protocol_error",
                    Value::Str("invalid subscription guard request".into()),
                )]),
            })
        }
        "close" => {
            let handle = handle_field(&f, "handle")?;
            let stopped = resources::listener_stopped(handle);
            close(handle);
            // The listener's address can be bound again once this returns.
            if let Ok(stopped) = stopped {
                stopped.await;
            }
            plain(Value::Null)
        }
        "listener_stopped" => {
            resources::listener_stopped(handle_field(&f, "handle")?)?.await;
            plain(Value::Null)
        }
        "callbacks_new" | "callbacks_next" | "callbacks_reply" => callbacks::dispatch(&method, f).await,
        "listen" | "permission_match" | "realm_add" | "realm_alias" | "realm_authorizer" | "realm_has"
        | "realm_meta" | "realm_remove" | "role_add" | "role_has" | "role_remove" | "router_new" => {
            router::dispatch(&method, f).await
        }
        _ => client::dispatch(&method, f).await,
    }
}
