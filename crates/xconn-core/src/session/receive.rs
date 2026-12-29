use super::{
    Cancellation, EventContext, Handler, InvocationContext, Pending, PendingAction, ReplySender, Session, State,
    SubscriptionHandler, Task,
};
use crate::{Error, Event, Invocation, RpcResult, SessionDetails, peer::TransportPeer};
use futures_util::FutureExt;
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, atomic::Ordering},
};
use tokio::sync::watch;
use wampproto::{
    idgen::SessionScopeIDGenerator,
    messages::{
        error::Error as ProtocolError, event::Event as ProtocolEvent, goodbye::Goodbye, interrupt::Interrupt,
        invocation::Invocation as ProtocolInvocation, message::Message, payload::Payload, result::Result_,
        types::Value, yield_::Yield as ProtocolYield,
    },
    serializers::serializer::Serializer,
};

// Dropping the last session aborts the receive task before it can report a disconnect.
struct ReceiveGuard<'a>(&'a Mutex<State>);

impl Drop for ReceiveGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(|err| err.into_inner());
        state.ended = true;
        // Release captured application resources outside the session lock.
        let pending = std::mem::take(&mut state.pending);
        let registrations = std::mem::take(&mut state.registrations);
        let subscriptions = std::mem::take(&mut state.subscriptions);
        let invocations = std::mem::take(&mut state.invocations);
        drop(state);

        for cancel in invocations.into_values() {
            cancel.cancel(false);
        }
        drop((pending, registrations, subscriptions));
    }
}

/// The most messages a session handles before sending the replies it holds back.
const HELD_REPLIES: usize = 64;

// Begin callbacks in wire order. Pending work continues independently on Tokio,
// so nested client calls can still make progress through the receive loop.
fn spawn_callback(future: impl Future<Output = ()> + Send + 'static) {
    let mut future = Box::pin(std::panic::AssertUnwindSafe(future).catch_unwind());

    if future.as_mut().now_or_never().is_none() {
        tokio::spawn(future);
    }
}

// Not `tokio::select!`: it returns `Pending` once the task's cooperative budget
// is used up, before the handler starts, so a busy receive loop would start the
// handler on a spawned task, possibly after later messages.
async fn until_cancelled(invoke: impl Future<Output = RpcResult>, cancelled: &Cancellation) -> RpcResult {
    match futures_util::future::select(std::pin::pin!(invoke), std::pin::pin!(cancelled.wait())).await {
        futures_util::future::Either::Left((response, _)) => response,
        futures_util::future::Either::Right(((), _)) => RpcResult::error("wamp.error.canceled"),
    }
}

impl Session {
    pub fn new(details: SessionDetails, peer: Box<dyn TransportPeer>, serializer: Box<dyn Serializer>) -> Self {
        let peer: Arc<dyn TransportPeer> = Arc::from(peer);
        let serializer = Arc::new(serializer);
        let state = Arc::new(Mutex::new(State {
            #[cfg(feature = "rpc-streams")]
            streams: peer.streams(),
            ..Default::default()
        }));
        let (done, disconnected) = watch::channel(false);
        let (task_peer, task_serializer, task_state) = (peer.clone(), serializer.clone(), state.clone());
        let task = tokio::spawn(async move {
            let guard = ReceiveGuard(&task_state);
            loop {
                let msg = match task_peer
                    .read()
                    .await
                    .and_then(|data| task_serializer.deserialize(data).map_err(Error::from))
                {
                    Ok(msg) => msg,
                    Err(_) => break,
                };

                // Replies to messages that have already arrived go out in one write.
                task_peer.hold_writes();
                let mut open = Self::receive(msg, &task_state, &task_serializer, &task_peer).await;
                let mut handled = 1;
                while open && handled < HELD_REPLIES {
                    let Some(data) = task_peer.try_read() else { break };
                    open = match data.and_then(|data| task_serializer.deserialize(data).map_err(Error::from)) {
                        Ok(msg) => Self::receive(msg, &task_state, &task_serializer, &task_peer).await,
                        Err(_) => false,
                    };
                    handled += 1;
                }
                // Continue reading while a flush waits for socket capacity.
                let peer = task_peer.clone();
                let mut flush = Box::pin(async move {
                    if peer.flush().await.is_err() {
                        let _ = peer.close().await;
                    }
                });
                if flush.as_mut().now_or_never().is_none() {
                    tokio::spawn(flush);
                }
                if !open {
                    break;
                }
            }

            drop(guard);
            done.send_replace(true);
            let _ = task_peer.close().await;
        });
        Self {
            details: Arc::new(details),
            peer: peer.clone(),
            serializer,
            state,
            idgen: Arc::new(SessionScopeIDGenerator::new()),
            call_order: Arc::new(tokio::sync::Mutex::new(0)),
            subscription_operations: Arc::new(tokio::sync::Mutex::new(())),
            disconnected,
            _task: Arc::new(Task(task, peer, tokio::runtime::Handle::current())),
            executor: tokio::runtime::Handle::current(),
            transport: None,
        }
    }

    pub(super) async fn receive(
        msg: Box<dyn Message>,
        state: &Arc<Mutex<State>>,
        serializer: &Arc<Box<dyn Serializer>>,
        peer: &Arc<dyn TransportPeer>,
    ) -> bool {
        let code = match msg.message_type() {
            Value::Int(code) => code,
            _ => return false,
        };
        let mut invocation = None;
        let mut event = None;
        let mut goodbye_reply = false;
        {
            let mut state = state.lock().unwrap();

            match code {
                6 => {
                    goodbye_reply = !state.closing;
                    state.closing = true;
                }
                3 => return false,
                68 => {
                    let v = *msg.into_any().downcast::<ProtocolInvocation>().unwrap();

                    if let Some(handler) = state.registrations.get(&v.registration_id).cloned() {
                        let Ok((args, kwargs)) = v.payload.into_parts() else {
                            return false;
                        };
                        let receive_progress = v.details.get("receive_progress") == Some(&Value::Bool(true));
                        let cancelled = state.invocations.entry(v.request_id).or_default().clone();
                        let context = InvocationContext {
                            has_args: args.is_some(),
                            has_kwargs: kwargs.is_some(),
                            invocation: Invocation {
                                args: args.unwrap_or_default(),
                                kwargs: kwargs.unwrap_or_default(),
                                details: v.details,
                            },
                            request_id: v.request_id,
                            #[cfg(feature = "rpc-streams")]
                            streams: state.streams.clone(),
                            cancelled,
                            peer: peer.clone(),
                            serializer: serializer.clone(),
                            receive_progress,
                        };
                        invocation = Some((handler, context));
                    }
                }
                69 => {
                    let v = msg.as_any().downcast_ref::<Interrupt>().unwrap();

                    if let Some(cancel) = state.invocations.remove(&v.request_id) {
                        cancel.cancel(v.options.get("mode") == Some(&Value::Str("kill".into())));
                    }
                }
                36 => {
                    let message = *msg.into_any().downcast::<ProtocolEvent>().unwrap();
                    if let Some(handlers) = state.subscriptions.get(&message.subscription_id) {
                        event = Some((handlers.clone(), message));
                    }
                }
                _ => {
                    // Only the small replies are marshalled; a RESULT's payload is left to its reader.
                    let wire = match code {
                        8 | 50 => Vec::new(),
                        _ => match msg.marshal() {
                            Ok(wire) => wire,
                            Err(_) => return false,
                        },
                    };
                    let (kind, id) = if code == 8 {
                        let error = msg.as_any().downcast_ref::<ProtocolError>().unwrap();
                        (
                            match error.message_type {
                                Value::Int(v) => v,
                                _ => return false,
                            },
                            error.request_id,
                        )
                    } else {
                        let kind = match code {
                            17 => 16,
                            33 => 32,
                            35 => 34,
                            50 => 48,
                            65 => 64,
                            67 => 66,
                            _ => return false,
                        };
                        let id = match (code, wire.get(1)) {
                            (50, _) => msg.as_any().downcast_ref::<Result_>().unwrap().request_id,
                            (_, Some(Value::Int(v))) => *v,
                            _ => return false,
                        };
                        (kind, id)
                    };
                    let key = (kind, id);
                    let progress = code == 50
                        && msg.as_any().downcast_ref::<Result_>().unwrap().details.get("progress")
                            == Some(&Value::Bool(true));
                    if progress {
                        if let Some(Pending {
                            action: PendingAction::Watch(latest),
                            ..
                        }) = state.pending.get(&key)
                        {
                            let result = msg.as_any().downcast_ref::<Result_>().unwrap();
                            match result.payload.args() {
                                Ok(Some([Value::Bool(available)])) => {
                                    latest.send_replace(Some(*available));
                                }
                                _ => {
                                    state.pending.remove(&key);
                                }
                            }
                        } else if let Some(Pending {
                            sender: ReplySender::Queue { sender, overflow },
                            ..
                        }) = state.pending.get(&key)
                        {
                            if sender.try_send(msg).is_err() {
                                overflow.store(true, Ordering::Release);
                                state.pending.remove(&key);
                            }
                        } else if let Some(pending) = state.pending.remove(&key) {
                            // The call did not ask for progress, so its reader closes the session.
                            pending.sender.finish(msg);
                        }

                        return true;
                    }

                    if let Some(pending) = state.pending.remove(&key) {
                        if code != 8 {
                            match pending.action {
                                PendingAction::Register(handler) => {
                                    if let Some(Value::Int(id)) = wire.get(2) {
                                        state.registrations.insert(*id, handler);
                                    }
                                }
                                PendingAction::Subscribe(token, handler) => {
                                    if let Some(Value::Int(id)) = wire.get(2) {
                                        state.subscriptions.entry(*id).or_default().push((token, handler));
                                    }
                                }
                                PendingAction::Unregister(id) => {
                                    state.registrations.remove(&id);
                                }
                                PendingAction::Unsubscribe(id) => {
                                    state.subscriptions.remove(&id);
                                }
                                PendingAction::None | PendingAction::Watch(_) => {}
                            }
                        }

                        pending.sender.finish(msg);
                    }
                }
            }
        }

        if let Some((handlers, message)) = event {
            let Ok((args, kwargs)) = message.payload.into_parts() else {
                return false;
            };
            // The last handler takes the original payload.
            let payloads = std::iter::repeat_n((args, kwargs, message.details), handlers.len());
            for ((_, handler), (args, kwargs, details)) in handlers.into_iter().zip(payloads) {
                let (has_args, has_kwargs) = (args.is_some(), kwargs.is_some());
                let event = Event {
                    args: args.unwrap_or_default(),
                    kwargs: kwargs.unwrap_or_default(),
                    details,
                };
                spawn_callback(async move {
                    match handler {
                        SubscriptionHandler::Basic(handler) => handler.invoke(event).await,
                        SubscriptionHandler::Context(handler) => {
                            handler(EventContext {
                                event,
                                has_args,
                                has_kwargs,
                            })
                            .await;
                        }
                    }
                });
            }
        }

        if let Some((callback, context)) = invocation {
            let state = state.clone();
            spawn_callback(async move {
                let request_id = context.request_id;
                let cancelled = context.cancelled.clone();
                let peer = context.peer.clone();
                let serializer = context.serializer.clone();
                let invoke = async move {
                    match callback {
                        Handler::Basic(handler) => handler.invoke(context.invocation).await,
                        Handler::Context(handler) => handler(context).await,
                    }
                };
                let response = until_cancelled(invoke, &cancelled).await;

                if let Some(kill) = cancelled.get() {
                    // kill requires acknowledgement; killnowait and connection
                    // teardown must not send a response to the interrupted call.
                    if !kill {
                        return;
                    }

                    let data = serializer.serialize(&ProtocolError {
                        message_type: Value::Int(68),
                        request_id,
                        options: HashMap::new(),
                        uri: "wamp.error.canceled".into(),
                        payload: Payload::default(),
                    });

                    if let Ok(data) = data {
                        let _ = peer.write(data).await;
                    }

                    return;
                }

                if response.error.as_ref().is_some_and(|e| e.uri == "io.xconn.no_result") {
                    return;
                }

                let msg: Box<dyn Message> = if let Some(error) = response.error {
                    Box::new(ProtocolError {
                        message_type: Value::Int(68),
                        request_id,
                        options: HashMap::new(),
                        uri: error.uri,
                        payload: Payload::new(error.args, error.kwargs),
                    })
                } else {
                    Box::new(ProtocolYield {
                        request_id,
                        options: HashMap::new(),
                        payload: Payload::new(response.args, response.kwargs),
                    })
                };
                let data = serializer.serialize(msg.as_ref());

                if let Ok(data) = data {
                    let _ = peer.write(data).await;
                }

                state.lock().unwrap().invocations.remove(&request_id);
                // Waiters on `cancelled()` also return once the reply is sent.
                cancelled.finish();
            });
        }

        if code == 6 {
            if goodbye_reply {
                let data = serializer.serialize(&Goodbye {
                    details: HashMap::new(),
                    reason: "wamp.close.goodbye_and_out".into(),
                });

                if let Ok(data) = data {
                    let _ = peer.write(data).await;
                }
            }

            return false;
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::{Cancellation, spawn_callback, until_cancelled};
    use crate::RpcResult;
    use futures_util::FutureExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[tokio::test]
    async fn invocations_start_inline_after_the_budget_runs_out() {
        while tokio::task::coop::consume_budget().now_or_never().is_some() {}
        assert!(!tokio::task::coop::has_budget_remaining());

        let started = Arc::new(AtomicBool::new(false));
        let flag = started.clone();
        let cancelled = Cancellation::default();
        spawn_callback(async move {
            let invoke = async {
                flag.store(true, Ordering::SeqCst);
                RpcResult::no_result()
            };
            until_cancelled(invoke, &cancelled).await;
        });
        assert!(started.load(Ordering::SeqCst), "the handler did not start inline");
    }
}
