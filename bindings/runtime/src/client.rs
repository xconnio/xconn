//! Client/session operations and progressive call adapters.
use crate::{
    ByteArray, Result, Value,
    callbacks::{ForeignPeer, SharedPeer, authenticator, codec, get_callbacks},
    close, id,
    resources::{
        Cleanup, ForeignBase, ForeignSession, InvocationGuard, Output, ProbeWatch, Resource, get_base, get_resource,
        get_router, get_session,
    },
    values::{
        call_response, connection_timeout, dictionary, duration_field, handle_field, object_value, request,
        request_args, request_kwargs, request_options, session_fields, string_field, wamp_error,
    },
};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::oneshot;
use xconn::{
    Result as RpcResult, WampError,
    {client::Client, session::Session},
};

// A separate operation prevents older native libraries from silently ignoring trust settings.
fn configure_tls(client: Client, fields: &mut HashMap<String, Value>) -> Result<Client> {
    match (
        fields.remove("certificate_fingerprint"),
        fields.remove("root_certificates"),
    ) {
        (Some(Value::Bytes(bytes)), None) => {
            let pin = bytes
                .0
                .try_into()
                .map_err(|_| "expected a 32-byte SHA-256 certificate fingerprint")?;
            client.with_certificate_fingerprint(pin)
        }
        (None, Some(Value::List(roots))) => {
            let certificates = roots
                .into_iter()
                .map(|value| match value {
                    Value::Bytes(bytes) => Ok(bytes.0),
                    _ => Err("expected a DER root certificate"),
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            client.with_root_certificates(certificates)
        }
        _ => return Err("provide either a certificate fingerprint or root certificates".into()),
    }
    .map_err(|error| error.to_string())
}

pub(super) async fn dispatch(method: &str, mut f: HashMap<String, Value>) -> Result<Output> {
    let plain = |value| Ok(Output::plain(value));

    match method {
        "transport_pool_new" => {
            let mut client = Client::default();
            if f.contains_key("certificate_fingerprint") || f.contains_key("root_certificates") {
                client = configure_tls(client, &mut f)?;
            }
            let pool = client.into_transport_pool().map_err(|e| e.to_string())?;
            Ok(Output::resource(Resource::TransportPool(pool), HashMap::new()))
        }
        "connect_base" => {
            let router = get_router(handle_field(&f, "handle")?)?;
            let serializer = codec(&f)?;
            let capacity =
                usize::try_from(handle_field(&f, "out_queue_size")?).map_err(|_| "queue size exceeds usize")?;
            let capacity = if capacity == 0 { 16 } else { capacity };
            let realm = string_field(&f, "realm")?;
            let authid = string_field(&f, "authid")?;
            let authrole = string_field(&f, "authrole")?;
            let (peer, details) = if f.contains_key("session_id") {
                let details = xconn::wampproto::types::SessionDetails::new(
                    i64::try_from(handle_field(&f, "session_id")?).map_err(|_| "session ID exceeds i64")?,
                    realm,
                    authid,
                    authrole,
                    false,
                );
                router
                    .connect_internal_peer_with_details(details, serializer.clone(), capacity)
                    .await
            } else {
                router
                    .connect_internal_peer(&realm, &authid, &authrole, serializer.clone(), capacity)
                    .await
            }
            .map_err(|e| e.to_string())?;
            let fields = session_fields(&details);
            Ok(Output::resource(
                Resource::Base(Arc::new(ForeignBase {
                    peer: Arc::from(peer),
                    details,
                    serializer,
                    transferred: std::sync::atomic::AtomicBool::new(false),
                })),
                fields,
            ))
        }
        "session_from_peer" => {
            let details = xconn::wampproto::types::SessionDetails::new(
                i64::try_from(handle_field(&f, "session_id")?).map_err(|_| "session ID exceeds i64")?,
                string_field(&f, "realm")?,
                string_field(&f, "authid")?,
                string_field(&f, "authrole")?,
                false,
            )
            .with_authentication(
                string_field(&f, "authmethod")?,
                HashMap::new(),
                dictionary(f.get("authextra").unwrap_or(&Value::Null))?,
                String::new(),
            );
            let details = xconn::SessionDetails::from_protocol(&details);
            let fields = session_fields(&details);
            let peer = ForeignPeer {
                callbacks: get_callbacks(handle_field(&f, "callback")?)?,
            };
            let session = Session::new(details, Box::new(peer), codec(&f)?);
            Ok(Output::resource(
                Resource::Session(Arc::new(ForeignSession::new(session))),
                fields,
            ))
        }
        "session_new" => {
            let base = get_base(handle_field(&f, "handle")?)?;

            if base.transferred.swap(true, Ordering::AcqRel) {
                return Err("base session already belongs to a Session".into());
            }

            let session = Session::new(
                base.details.clone(),
                Box::new(SharedPeer(base.peer.clone())),
                base.serializer.clone(),
            );
            Ok(Output::resource(
                Resource::Session(Arc::new(ForeignSession::new(session))),
                session_fields(&base.details),
            ))
        }
        "base_read" | "base_write" | "base_try_write" | "base_close" => {
            let base = get_base(handle_field(&f, "handle")?)?;

            if method == "base_close" {
                base.peer.close().await.map_err(|e| e.to_string())?;
                return plain(Value::Null);
            }

            if base.transferred.load(Ordering::Acquire) {
                return Err("base session belongs to a Session".into());
            }

            if method == "base_read" {
                return plain(Value::Bytes(ByteArray(
                    base.peer.read().await.map_err(|e| e.to_string())?,
                )));
            }

            let bytes = match f.remove("bytes") {
                Some(Value::Bytes(bytes)) => bytes.0,
                _ => return Err("expected bytes".into()),
            };

            if method == "base_try_write" {
                return plain(Value::Bool(base.peer.try_write(bytes).map_err(|e| e.to_string())?));
            }

            base.peer.write(bytes).await.map_err(|e| e.to_string())?;
            plain(Value::Null)
        }
        "connect" | "connect_tls" | "connect_local" | "connect_internal" => {
            let serializer = codec(&f)?;
            let auth = authenticator(&f)?;
            let realm = string_field(&f, "realm")?;
            let s = if method == "connect_internal" {
                // The host is trusted to name the identity, so there is no authentication.
                get_router(handle_field(&f, "handle")?)?
                    .connect_internal(
                        &realm,
                        &string_field(&f, "authid")?,
                        &string_field(&f, "authrole")?,
                        serializer,
                    )
                    .await
            } else if method != "connect_local" {
                #[cfg(feature = "webrtc")]
                crate::webrtc::look_up_servers(&f);
                let mut client = Client::new(serializer, auth);
                if f.contains_key("transport_pool") {
                    let resource = get_resource(handle_field(&f, "transport_pool")?)?;
                    let Resource::TransportPool(pool) = resource.as_ref() else {
                        return Err("expected transport pool".into());
                    };
                    client = client.with_transport_pool(pool);
                }
                if method == "connect_tls" {
                    client = configure_tls(client, &mut f)?;
                }
                client
                    .connect_with_timeout(&string_field(&f, "uri")?, &realm, connection_timeout(&f)?)
                    .await
            } else {
                get_router(handle_field(&f, "handle")?)?
                    .connect(&realm, serializer, auth)
                    .await
            }
            .map_err(|e| e.to_string())?;
            let details = crate::values::connected_fields(&s);
            Ok(Output::resource(
                Resource::Session({
                    let session = Arc::new(ForeignSession::new(s));
                    session.keep_alive(&f)?;
                    session
                }),
                details,
            ))
        }
        "stream_receive" | "stream_input" | "stream_cancel" => {
            let call = match get_resource(handle_field(&f, "handle")?)?.as_ref() {
                Resource::Stream(call) => call.clone(),
                _ => return Err("expected active call".into()),
            };

            match method {
                "stream_receive" => match call.receive().await {
                    Ok(Some(result)) => plain(call_response(result)),
                    Ok(None) => plain(Value::Null),
                    Err(error) => match error.application {
                        Some(application) => plain(object_value([("error", wamp_error(Some(application)))])),
                        None => Err(error.to_string()),
                    },
                },
                "stream_input" => {
                    let args = request_args(&mut f)?.unwrap_or_default();
                    let kwargs = request_kwargs(&mut f)?.unwrap_or_default();

                    if f.get("finish") == Some(&Value::Bool(true)) {
                        call.end(args, kwargs).await
                    } else {
                        call.write(args, kwargs).await
                    }
                    .map_err(|error| error.to_string())?;
                    plain(Value::Null)
                }
                _ => {
                    call.cancel();
                    plain(Value::Null)
                }
            }
        }
        "probe_watch_next" => match get_resource(handle_field(&f, "handle")?)?.as_ref() {
            Resource::ProbeWatch(watch) => plain(watch.next().await.map_or(Value::Null, Value::Bool)),
            _ => Err("expected probe watch".into()),
        },
        "invocation_progress" => {
            let session = get_session(handle_field(&f, "handle")?)?;
            let context = session
                .invocation_contexts
                .lock()
                .unwrap()
                .get(&handle_field(&f, "id")?)
                .cloned()
                .ok_or("invocation no longer active")?;
            // Foreign handlers may report progress on any call; drop it when the caller did not ask.
            if context.receive_progress() {
                context
                    .send_progress(
                        request_args(&mut f)?.unwrap_or_default(),
                        request_kwargs(&mut f)?.unwrap_or_default(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
            }
            plain(Value::Null)
        }
        "reply" => {
            let s = get_session(handle_field(&f, "handle")?)?;
            let tx = s
                .invocations
                .lock()
                .unwrap()
                .remove(&handle_field(&f, "id")?)
                .ok_or("invocation no longer active")?;
            let error = match f.remove("error") {
                None | Some(Value::Null) => None,
                Some(value) => {
                    let mut e = crate::values::into_dictionary(value)?;
                    Some(WampError {
                        uri: string_field(&e, "uri")?,
                        args: request_args(&mut e)?,
                        kwargs: request_kwargs(&mut e)?,
                    })
                }
            };
            tx.send(RpcResult {
                args: request_args(&mut f)?,
                kwargs: request_kwargs(&mut f)?,
                error,
                details: HashMap::new(),
            })
            .map_err(|_| "invocation cancelled")?;
            plain(Value::Null)
        }
        _ => {
            let s = get_session(handle_field(&f, "handle")?)?;

            match method {
                "ping" => {
                    let timeout = duration_field(&f, "timeout", Some(std::time::Duration::from_secs(10)))?;
                    plain(Value::Float(
                        s.session
                            .ping_with_timeout(timeout)
                            .await
                            .map_err(|e| e.to_string())?
                            .as_secs_f64(),
                    ))
                }
                "stream_open" => {
                    let options = xconn::StreamOptions {
                        progressive_input: f.get("progressive_input") == Some(&Value::Bool(true)),
                        progressive_results: match f.get("progressive_results") {
                            None => true,
                            Some(Value::Bool(enabled)) => *enabled,
                            Some(_) => return Err("progressive_results must be a boolean".into()),
                        },
                        buffer_size: match f.get("buffer_size") {
                            Some(_) => {
                                usize::try_from(handle_field(&f, "buffer_size")?).map_err(|_| "invalid buffer size")?
                            }
                            None => 32,
                        },
                        timeout: duration_field(&f, "timeout", None)?,
                    };
                    let call = request(&s.session, &mut f)?
                        .stream_with(options)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(Output::resource(Resource::Stream(call), HashMap::new()))
                }
                "call" => {
                    let response = request(&s.session, &mut f)?.send().await.map_err(|e| e.to_string())?;
                    plain(call_response(response))
                }
                "history" => {
                    let mut request = s.session.call("io.xconn.history").arg(string_field(&f, "uri")?);
                    if let Some(filters) = request_kwargs(&mut f)? {
                        request = request.kwargs(filters);
                    }
                    let response = request.send().await.map_err(|e| e.to_string())?;
                    if response.error.is_some() {
                        return plain(call_response(response));
                    }
                    // Tell a malformed reply from a lost connection.
                    plain(match xconn::HistoricalEvent::from_result(response.args) {
                        Ok(events) => Value::List(events.into_iter().map(Value::from).collect()),
                        Err(error) => object_value([("protocol_error", Value::Str(error.message))]),
                    })
                }
                "probe" | "probe_wait" | "probe_watch" => {
                    let probe = s.session.probe(&string_field(&f, "uri")?);
                    let probe = match string_field(&f, "kind")?.as_str() {
                        "callees" => probe.callees(),
                        "subscribers" => probe.subscribers(),
                        kind => return Err(format!("unknown probe {kind}")),
                    };
                    let output = match method {
                        "probe" => probe
                            .send()
                            .await
                            .map(|available| Output::plain(Value::Bool(available))),
                        "probe_wait" => {
                            let timeout = duration_field(&f, "timeout", None)?
                                .filter(|timeout| !timeout.is_zero())
                                .unwrap_or(std::time::Duration::MAX);
                            // Tell a timeout, which returns false, from a failure.
                            match tokio::time::timeout(timeout, probe.wait(std::time::Duration::MAX)).await {
                                Ok(result) => result.map(|()| Output::plain(Value::Bool(true))),
                                Err(_) => Ok(Output::plain(Value::Bool(false))),
                            }
                        }
                        _ => ProbeWatch::open(probe)
                            .await
                            .map(|watch| Output::resource(Resource::ProbeWatch(watch), HashMap::new())),
                    };
                    output.or_else(|error| match error.application {
                        Some(application) => plain(object_value([("error", wamp_error(Some(application)))])),
                        None => Err(error.to_string()),
                    })
                }
                "publish" => {
                    let mut request = s
                        .session
                        .publish(&string_field(&f, "uri")?)
                        .options(request_options(&mut f)?);
                    if let Some(args) = request_args(&mut f)? {
                        request = request.args(args);
                    }
                    if let Some(kwargs) = request_kwargs(&mut f)? {
                        request = request.kwargs(kwargs);
                    }
                    let response = request.send().await.map_err(|e| e.to_string())?;
                    plain(object_value([("error", wamp_error(response.and_then(|r| r.error)))]))
                }
                "register" => {
                    let token = handle_field(&f, "token")?;
                    let weak = Arc::downgrade(&s);
                    let uri = string_field(&f, "uri")?;
                    let options = request_options(&mut f)?;
                    let response = s
                        .session
                        .register_context(uri, options, move |mut context| {
                            let weak = weak.clone();
                            async move {
                                let Some(s) = weak.upgrade() else {
                                    return RpcResult::error("wamp.error.canceled");
                                };
                                let inv_id = id();
                                let (tx, rx) = oneshot::channel();
                                s.invocations.lock().unwrap().insert(inv_id, tx);
                                let _guard = InvocationGuard {
                                    session: s.clone(),
                                    id: inv_id,
                                };
                                let args = context.take_payload_args().map(Value::List).unwrap_or(Value::Null);
                                let kwargs = context.take_payload_kwargs().map(Value::Dict).unwrap_or(Value::Null);
                                let event = object_value([
                                    ("kind", Value::Str("invocation".into())),
                                    ("token", Value::UInt(token)),
                                    ("id", Value::UInt(inv_id)),
                                    ("request", Value::Int(context.request_id)),
                                    ("args", args),
                                    ("kwargs", kwargs),
                                    ("details", Value::Dict(std::mem::take(&mut context.invocation.details))),
                                ]);
                                s.invocation_contexts.lock().unwrap().insert(inv_id, Arc::new(context));

                                if s.events.send(event).await.is_err() {
                                    return RpcResult::error("wamp.error.canceled");
                                }

                                rx.await.unwrap_or_else(|_| RpcResult::error("wamp.error.canceled"))
                            }
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    let owned = response
                        .error
                        .is_none()
                        .then(|| Cleanup::Registration(s.clone(), response.registration_id));
                    Ok(Output {
                        value: object_value([
                            ("id", Value::Int(response.registration_id)),
                            ("error", wamp_error(response.error)),
                        ]),
                        owned,
                    })
                }
                "subscribe" => {
                    let token = handle_field(&f, "token")?;
                    let weak = Arc::downgrade(&s);
                    let response = s
                        .session
                        .subscribe_context(string_field(&f, "uri")?, request_options(&mut f)?, move |mut event| {
                            let weak = weak.clone();
                            async move {
                                if let Some(s) = weak.upgrade() {
                                    let _ = s
                                        .events
                                        .send(object_value([
                                            ("kind", Value::Str("event".into())),
                                            ("token", Value::UInt(token)),
                                            ("args", event.take_args().map(Value::List).unwrap_or(Value::Null)),
                                            ("kwargs", event.take_kwargs().map(Value::Dict).unwrap_or(Value::Null)),
                                            ("details", Value::Dict(event.event.details)),
                                        ]))
                                        .await;
                                }
                            }
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    let id = response.id;
                    s.subscriptions.lock().unwrap().insert(token, Arc::new(response));
                    Ok(Output {
                        value: object_value([("id", Value::Int(id)), ("error", Value::Null)]),
                        owned: Some(Cleanup::Subscription(s.clone(), token)),
                    })
                }
                "unregister" => plain(object_value([(
                    "error",
                    wamp_error(
                        s.session
                            .unregister(handle_field(&f, "id")? as i64)
                            .await
                            .map_err(|e| e.to_string())?,
                    ),
                )])),
                "unsubscribe" => {
                    let token = handle_field(&f, "token")?;
                    let subscription = s
                        .subscriptions
                        .lock()
                        .unwrap()
                        .get(&token)
                        .cloned()
                        .ok_or("subscription already closed")?;
                    let error = subscription.unsubscribe().await.map_err(|e| e.to_string())?;

                    if error.is_none() {
                        s.subscriptions.lock().unwrap().remove(&token);
                    }

                    plain(object_value([("error", wamp_error(error))]))
                }
                "next_event" => {
                    let mut rx = s.receiver.lock().await;
                    tokio::select! {
                        event = rx.recv() => plain(event.unwrap_or(Value::Null)),
                        _ = s.ended() => plain(Value::Null),
                    }
                }
                "leave" => {
                    let result = s.session.leave().await.map_err(|e| e.to_string());
                    close(handle_field(&f, "handle")?);
                    result?;
                    plain(Value::Null)
                }
                _ => Err(format!("unknown operation {method}")),
            }
        }
    }
}

#[cfg(test)]
mod compensation_tests {
    use super::*;
    use crate::{cancel, ready, runtime, submit};
    use xconn::{
        Codec,
        router::{RealmConfig, Router},
        wampproto::authenticators::anonymous::AnonymousAuthenticator,
    };

    #[test]
    fn cancelled_registration_acknowledgement_does_not_leave_an_orphan() {
        runtime().block_on(async {
            let router = Router::new();
            router.add_realm("realm", RealmConfig::default()).unwrap();
            let callee = router
                .connect(
                    "realm",
                    Box::new(Codec::Json),
                    Box::new(AnonymousAuthenticator::default()),
                )
                .await
                .unwrap();
            let caller = router
                .connect(
                    "realm",
                    Box::new(Codec::Json),
                    Box::new(AnonymousAuthenticator::default()),
                )
                .await
                .unwrap();
            let output =
                Output::resource(Resource::Session(Arc::new(ForeignSession::new(callee))), HashMap::new()).take();
            let handle = handle_field(&dictionary(&output).unwrap(), "handle").unwrap();
            let operation = submit(object_value([
                ("method", Value::Str("register".into())),
                ("handle", Value::UInt(handle)),
                ("uri", Value::Str("orphan".into())),
                ("token", Value::UInt(1)),
            ]));
            ready(operation).await.unwrap();
            cancel(operation);
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let result =
                        tokio::time::timeout(std::time::Duration::from_millis(20), caller.call("orphan").send()).await;

                    if let Ok(Ok(result)) = result
                        && result.error.is_some_and(|e| e.uri == "wamp.error.no_such_procedure")
                    {
                        break;
                    }

                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelled registration was not compensated");
            close(handle);
            caller.close().await.unwrap();
            router.close();
        });
    }
}
