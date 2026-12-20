use super::*;
use std::sync::MutexGuard;
use wampproto::messages::{publish::Publish, types::Value};
use xconn_cluster::wire::{Event, FilterLists, Filters, List, Sid};

pub(super) fn policy(matching: Match) -> MatchPolicy {
    match matching {
        Match::Exact => MatchPolicy::Exact,
        Match::Prefix => MatchPolicy::Prefix,
        Match::Wildcard => MatchPolicy::Wildcard,
    }
}

impl LocalRealm {
    pub(crate) fn publish(&self, publisher: i64, message: &Publish, disclose: bool) -> i64 {
        let mut state = self.cluster.state.lock().unwrap();
        state.next_publication = (state.next_publication + 1) & ((1 << 43) - 1);
        let publication = state.next_publication << 10 | u64::from(state.members.local());
        let mut peers = state
            .peers
            .values()
            .filter(|remote| {
                remote
                    .interests
                    .get(&self.name)
                    .is_some_and(|index| index.best_match(&message.topic).is_some())
            })
            .peekable();
        if peers.peek().is_none() {
            return publication as i64;
        }
        let mut scratch = Vec::new();
        let Ok(payload) = rpc::encode(&message.payload, &mut scratch) else {
            return publication as i64;
        };
        let list = |key: &str| match message.options.get(key) {
            Some(Value::List(items)) => Some(items),
            _ => None,
        };
        let names = |key: &str| {
            list(key).map(|items| {
                items
                    .iter()
                    .filter_map(|v| match v {
                        Value::Str(s) => Some(Inline(s)),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
        };
        // A session this node does not know yet may live on any peer, so it is kept for all of them.
        let local = &state.local.sessions;
        let peers_all = &state.peers;
        let ids = |key: &str, here: u16| {
            list(key).map(|items| {
                items
                    .iter()
                    .filter_map(|v| match v {
                        Value::Int(id) => Some(*id as u64),
                        Value::UInt(id) => Some(*id),
                        _ => None,
                    })
                    .filter(|id| {
                        let on = |node: u16| peers_all[&node].state.sessions.contains_key(id);
                        on(here) || (!local.contains_key(id) && !peers_all.keys().any(|&node| on(node)))
                    })
                    .collect::<Vec<_>>()
            })
        };
        let exclude_authid = names("exclude_authid");
        let eligible_authid = names("eligible_authid");
        let exclude_authrole = names("exclude_authrole");
        let eligible_authrole = names("eligible_authrole");
        let mut header = Vec::new();
        for remote in peers {
            let node = remote.link.peer().node;
            // An empty eligible list means nobody, while an absent list allows everyone.
            let eligible = ids("eligible", node);
            if eligible.as_ref().is_some_and(Vec::is_empty) {
                continue;
            }
            let exclude = ids("exclude", node);
            let lists = FilterLists {
                eligible: eligible.as_deref().map(List::new),
                exclude: exclude.as_deref().map(List::new),
                exclude_authid: exclude_authid.as_deref().map(List::new),
                eligible_authid: eligible_authid.as_deref().map(List::new),
                exclude_authrole: exclude_authrole.as_deref().map(List::new),
                eligible_authrole: eligible_authrole.as_deref().map(List::new),
            };
            let frame = Frame::Event(Event {
                realm: Inline(&self.name),
                topic: Inline(&message.topic),
                publication,
                publisher: disclose.then_some(publisher as u64),
                filters: Filters::new(&lists),
                payload,
            });
            // The peer closes the link on a frame above its limit, so skip that peer instead.
            header.clear();
            let fits = wire::encode_header(&frame, &mut header)
                .is_ok_and(|data| (header.len() + data.len()) as u64 <= remote.link.peer().max_frame);
            if !fits {
                tracing::warn!("cluster: event on {} is too large for node {node}", message.topic);
                continue;
            }
            // Events are offered: a busy link drops this event for that node and stays open.
            match remote.link.offer(&frame, rpc::source(&message.payload)) {
                Ok(()) => {}
                Err(SendError::Busy) => tracing::debug!("cluster: link to node {node} is busy; event dropped"),
                Err(_) => remote.link.close(),
            }
        }
        publication as i64
    }
}

pub(super) fn receive(state: MutexGuard<'_, State>, node: u16, event: Event<'_>, source: &Bytes) -> Result<(), Error> {
    let Some(remote) = state.peers.get(&node) else {
        return Ok(());
    };
    let resolve = |sid: Sid<'_>| {
        remote
            .peer
            .strings()
            .resolve(sid)
            .map(str::to_owned)
            .map_err(|e| Error::new(e.to_string()))
    };
    let name = resolve(event.realm)?;
    let Some(realm) = state.realms.get(&name).and_then(Weak::upgrade) else {
        return Ok(());
    };
    let publisher = if let Some(id) = event.publisher {
        // A bad event is dropped; it never closes the link that carries everything else.
        let Some(session) = remote.state.sessions.get(&id).filter(|s| s.realm == name) else {
            tracing::warn!("cluster: event from node {node} names an unknown publisher");
            return Ok(());
        };
        Some(SessionDetails::new(
            id as i64,
            name,
            session.authid.clone(),
            session.authrole.clone(),
            false,
        ))
    } else {
        None
    };
    let topic = resolve(event.topic)?;
    let filters = event.filters;
    let mut options = HashMap::new();
    for (key, ids) in [("exclude", filters.exclude()), ("eligible", filters.eligible())] {
        if let Some(ids) = ids {
            options.insert(key.into(), Value::List(ids.iter().map(Value::UInt).collect()));
        }
    }
    for (key, names) in [
        ("exclude_authid", filters.exclude_authid()),
        ("eligible_authid", filters.eligible_authid()),
        ("exclude_authrole", filters.exclude_authrole()),
        ("eligible_authrole", filters.eligible_authrole()),
    ] {
        if let Some(names) = names {
            let values = names
                .iter()
                .map(|sid| resolve(sid).map(Value::Str))
                .collect::<Result<Vec<_>, _>>()?;
            options.insert(key.into(), Value::List(values));
        }
    }
    drop(state);
    let payload = match rpc::decode(event.payload, source) {
        Ok(payload) => payload,
        Err(err) => {
            tracing::warn!("cluster: invalid event payload from node {node}: {err}");
            return Ok(());
        }
    };
    let message = Publish {
        request_id: 0,
        topic,
        options,
        payload,
    };
    realm
        .write()
        .unwrap()
        .remote_event(message, event.publication as i64, publisher.as_ref());
    Ok(())
}
