use super::{
    Action, AuthorizationRequest, Dispatch, GET_EVENTS, HISTORY, MatchPolicy, Outgoing, PROBE, ROUTER_SESSION, Realm,
    call_timeout,
};
use crate::{Error, guard::Access, probe::ProbeKind};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock, atomic::Ordering},
};
use wampproto::{
    messages::{
        call::Call, error::Error as ProtocolError, message::Message, payload::Payload, result::Result_, types::Value,
    },
    routing::RoutedMessage,
};

// An ordinary RPC only needs shared access to the session registry. Calls
// that arm timers or can change realm membership use the exclusive path.
pub(super) fn dispatch_message(
    realm: &Arc<RwLock<Realm>>,
    id: i64,
    attachment: &Arc<()>,
    code: i64,
    msg: Box<dyn Message>,
    dynamic_authorized: bool,
) -> Result<bool, Error> {
    let call = msg.as_any().downcast_ref::<Call>();
    if let Some(call) = call.filter(|c| c.procedure == GET_EVENTS || c.procedure == HISTORY)
        && read_history(realm, id, attachment, call, dynamic_authorized)?
    {
        return Ok(true);
    }
    if let Some(call) = call.filter(|c| c.procedure == PROBE) {
        answer_probe(realm, id, attachment, call)?;
        return Ok(true);
    }
    let timeout = call.and_then(call_timeout);
    let shared =
        matches!(code, 8 | 70) || call.is_some_and(|c| timeout.is_none() && !c.procedure.starts_with("wamp.session."));
    if shared {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        if guard.authorize(id, code, msg.as_ref(), dynamic_authorized)?
            && let Dispatch::Deliver(out) = guard.rpc(id, msg)?
        {
            deliver_rpc(realm, guard, id, out)?;
        }
        return Ok(true);
    }
    let mut guard = realm.write().unwrap();
    guard.check_attachment(id, attachment)?;
    if code == 32 {
        if guard.authorize(id, code, msg.as_ref(), dynamic_authorized)? {
            guard.subscribe(realm, id, msg)?;
        }
        return Ok(true);
    }
    let dispatch = guard.dispatch(id, msg, dynamic_authorized)?;
    if let Some((request_id, timeout)) = timeout {
        guard.arm_timeout(realm, id, request_id, timeout);
    }
    match dispatch {
        Dispatch::Close => return Ok(false),
        Dispatch::Deliver(out) => deliver_rpc(realm, guard, id, out)?,
        Dispatch::Continue => {}
    }
    Ok(true)
}

pub(super) fn call_error(request_id: i64, uri: &str) -> ProtocolError {
    ProtocolError {
        message_type: Value::Int(48),
        request_id,
        options: HashMap::new(),
        uri: uri.into(),
        payload: Payload::default(),
    }
}

/// The subscription or topic and the filters of a history CALL. Subscription 0 is invalid.
pub(super) fn history_query(call: &Call) -> (i64, Option<&String>, Option<&HashMap<String, Value>>) {
    let arguments = call
        .payload
        .args()
        .and_then(|args| Ok((args.unwrap_or_default(), call.payload.kwargs()?)));
    let by_topic = call.procedure == HISTORY;
    match arguments {
        Ok(([Value::Int(id)], kwargs)) if !by_topic => (*id, None, kwargs),
        Ok(([Value::UInt(id)], kwargs)) if !by_topic && i64::try_from(*id).is_ok() => (*id as i64, None, kwargs),
        Ok(([Value::Str(topic)], kwargs)) if by_topic => (0, Some(topic), kwargs),
        _ => (0, None, None),
    }
}

/// Both interfaces require topic history access, and a guard's approval for a guarded topic. The WAMP procedure additionally
/// requires permission to call the procedure and subscribe to the full pattern.
fn read_history(
    realm: &Arc<RwLock<Realm>>,
    id: i64,
    attachment: &Arc<()>,
    call: &Call,
    dynamic_authorized: bool,
) -> Result<bool, Error> {
    let refuse = |guard: &Realm, uri: &str| guard.deliver(id, call_error(call.request_id, uri));
    let by_topic = call.procedure == HISTORY;
    let (subscription, topic, _) = history_query(call);
    let mut guard = realm.read().unwrap();
    guard.check_attachment(id, attachment)?;

    if !guard.broker.has_event_history() {
        if by_topic {
            refuse(&guard, "wamp.error.no_such_procedure")?;
        }
        return Ok(by_topic);
    }

    let client = guard.clients.get(&id).ok_or_else(|| Error::new("unknown session"))?;
    let rules = guard.config.roles.get(&client.details.auth_role);
    let allowed = |action, uri: &str, policy| {
        rules.is_some_and(|rules| rules.iter().any(|p| p.allows_pattern(action, uri, policy)))
    };
    if !by_topic && !dynamic_authorized && !allowed(Action::Call, GET_EVENTS, MatchPolicy::Exact) {
        refuse(&guard, "wamp.error.not_authorized")?;
        return Ok(true);
    }

    let (uri, policy) = match topic {
        Some(topic) => (topic, MatchPolicy::Exact),
        None if subscription == 0 => {
            refuse(&guard, "wamp.error.invalid_argument")?;
            return Ok(true);
        }
        None => match guard.broker.subscriptions().find(|s| s.id == subscription) {
            Some(sub) => (&sub.topic, sub.match_policy),
            None => {
                refuse(&guard, "wamp.error.no_such_subscription")?;
                return Ok(true);
            }
        },
    };
    let uri = uri.clone();
    let history = allowed(Action::History, &uri, policy);
    let subscribe = by_topic || allowed(Action::Subscribe, &uri, policy);
    if !history || !subscribe {
        let Some(authorize) = guard.config.authorizer.clone() else {
            refuse(&guard, "wamp.error.not_authorized")?;
            return Ok(true);
        };
        let details = client.details.clone();
        // The authorizer may call back into the router.
        drop(guard);
        let check = |action| {
            authorize(
                &details,
                &AuthorizationRequest {
                    action,
                    uri: &uri,
                    matching: policy,
                    message: call,
                },
            )
        };
        let allowed = (subscribe || check(Action::Subscribe)) && (history || check(Action::History));
        guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        if !allowed {
            refuse(&guard, "wamp.error.not_authorized")?;
            return Ok(true);
        }
    }
    match guard.guards.check(id, &uri, policy) {
        Access::Open => guard.send_history(id, call)?,
        Access::Refused => guard.refuse(id, call),
        Access::Ask(registration) => {
            drop(guard);
            let mut guard = realm.write().unwrap();
            guard.check_attachment(id, attachment)?;
            let call = Call {
                request_id: call.request_id,
                options: call.options.clone(),
                procedure: call.procedure.clone(),
                payload: call.payload.clone(),
            };
            guard.ask_guard(realm, id, uri, registration, Box::new(call));
        }
    }
    Ok(true)
}

/// Answers `io.xconn.probe` with whether there is a callee or subscriber, or keeps the call open
/// and sends a progressive result whenever that changes. Requires the probe action on the URI, not
/// permission to call the procedure.
fn answer_probe(realm: &Arc<RwLock<Realm>>, id: i64, attachment: &Arc<()>, call: &Call) -> Result<(), Error> {
    let target = match call.payload.args() {
        Ok(Some([Value::Str(uri), Value::Str(kind)])) => match kind.as_str() {
            "callees" => Some((uri, ProbeKind::Callees)),
            "subscribers" => Some((uri, ProbeKind::Subscribers)),
            _ => None,
        },
        _ => None,
    };
    let watch = match call
        .payload
        .kwargs()
        .map(|kwargs| kwargs.and_then(|kwargs| kwargs.get("watch")))
    {
        Ok(None | Some(Value::Bool(false))) => Some(false),
        // Updates are progressive results, so the caller must accept them.
        Ok(Some(Value::Bool(true))) if call.options.get("receive_progress") == Some(&Value::Bool(true)) => Some(true),
        _ => None,
    };
    let Some(((uri, kind), watch)) = target.zip(watch) else {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        return guard.deliver(id, call_error(call.request_id, "wamp.error.invalid_argument"));
    };

    let (allowed, authorizer) = {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        let client = guard.clients.get(&id).ok_or_else(|| Error::new("unknown session"))?;
        let allowed = guard
            .config
            .roles
            .get(&client.details.auth_role)
            .is_some_and(|rules| rules.iter().any(|p| p.allows(Action::Probe, uri)));
        let authorizer = guard.config.authorizer.clone().filter(|_| !allowed);
        (allowed, authorizer.map(|authorize| (authorize, client.details.clone())))
    };
    // The authorizer may call back into the router.
    let allowed = allowed
        || authorizer.is_some_and(|(authorize, details)| {
            authorize(
                &details,
                &AuthorizationRequest {
                    action: Action::Probe,
                    uri,
                    matching: MatchPolicy::Exact,
                    message: call,
                },
            )
        });

    if allowed && watch {
        // Exclusive access orders the first result before any change.
        let mut guard = realm.write().unwrap();
        guard.check_attachment(id, attachment)?;
        guard.open_watch(id, call.request_id, kind, uri);
        if let Some((request_id, timeout)) = call_timeout(call) {
            guard.arm_timeout(realm, id, request_id, timeout);
        }
        return Ok(());
    }

    let guard = realm.read().unwrap();
    guard.check_attachment(id, attachment)?;
    if !allowed {
        return guard.deliver(id, call_error(call.request_id, "wamp.error.not_authorized"));
    }
    let available = guard.probe(id, kind, uri);
    guard.deliver(
        id,
        Result_ {
            request_id: call.request_id,
            details: HashMap::new(),
            payload: Payload::new(Some(vec![Value::Bool(available)]), None),
        },
    )
}

// Take the queue lock in dispatch order so a later INTERRUPT cannot overtake
// its INVOCATION. Never reacquire the realm while holding a queue lock.
fn deliver_rpc(
    realm: &RwLock<Realm>,
    guard: impl std::ops::Deref<Target = Realm>,
    sender: i64,
    out: RoutedMessage,
) -> Result<(), Error> {
    if out.recipient == ROUTER_SESSION {
        drop(guard);
        realm.write().unwrap().guard_reply(out.message);
        return Ok(());
    }
    #[cfg(feature = "cluster")]
    if out.recipient < 0
        && let Some(cluster) = &guard.cluster
    {
        if !cluster.forward(out.recipient, out.message.as_ref())
            && let Some(inv) = out
                .message
                .as_any()
                .downcast_ref::<wampproto::messages::invocation::Invocation>()
        {
            guard.refuse_invocation(out.recipient, inv.request_id);
        }
        return Ok(());
    }
    let Some(client) = guard.clients.get(&out.recipient) else {
        return Ok(());
    };
    let outgoing = client.outgoing.clone();
    let queue = outgoing.lock().unwrap();
    if queue.state.closing.load(Ordering::Acquire) {
        return Ok(());
    }
    // Refuse a full callee before another dispatch can change the pending call.
    if queue.state.full()
        && let Some(invocation) = out
            .message
            .as_any()
            .downcast_ref::<wampproto::messages::invocation::Invocation>()
    {
        drop(queue);
        guard.refuse_invocation(out.recipient, invocation.request_id);
        return Ok(());
    }
    drop(guard);
    let sent = queue.enqueue(Outgoing::Message(out.message.into()));
    drop(queue);
    if let Err(err) = sent {
        let mut guard = realm.write().unwrap();
        if guard
            .clients
            .get(&out.recipient)
            .is_some_and(|c| Arc::ptr_eq(&c.outgoing, &outgoing))
        {
            guard.detach(out.recipient);
        }
        if out.recipient == sender {
            return Err(err);
        }
    }
    Ok(())
}
