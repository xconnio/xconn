use super::*;
use crate::cluster::state::Update;
use wampproto::messages::{interrupt::Interrupt, invocation::Invocation};
use wampproto::{dealer::InvocationPolicy, routing::MatchPolicy};

pub(super) async fn register(
    realm: &Arc<RwLock<Realm>>,
    id: i64,
    attachment: &Arc<()>,
    msg: Box<dyn Message>,
    authorized: bool,
) -> Result<(), Error> {
    let request = msg
        .as_any()
        .downcast_ref::<Register>()
        .ok_or_else(|| Error::new("invalid REGISTER"))?;
    let claim = {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        if !guard.authorize(id, 64, msg.as_ref(), authorized)? {
            return Ok(());
        }
        guard.cluster.as_ref().unwrap().claim(request)
    };
    let grant = claim.await;
    let mut guard = realm.write().unwrap();
    guard.check_attachment(id, attachment)?;
    if !guard.authorize(id, 64, msg.as_ref(), authorized)? {
        return Ok(());
    }
    let grant = match grant {
        Ok(grant) => grant,
        Err(uri) => {
            return guard.deliver(
                id,
                ProtocolError {
                    message_type: Value::Int(64),
                    request_id: request.request_id,
                    uri,
                    options: HashMap::new(),
                    payload: Payload::default(),
                },
            );
        }
    };
    let reply = guard.registration_with_id(id, msg, Some(grant))?;
    guard.deliver_shared(id, reply.message.into())
}

impl Realm {
    // Negative IDs are private dealer handles. Only positive WAMP IDs cross a link.
    pub(crate) fn remote_change(&mut self, node: u16, change: Update) {
        let Some(cluster) = &mut self.cluster else { return };
        match change {
            Update::Add(registration, callee, entry) => {
                let session = -(callee as i64);
                if let Some(&existing) = cluster.remote.get(&session) {
                    if existing != node {
                        return;
                    }
                } else {
                    let details = SessionDetails::new(session, entry.realm, String::new(), String::new(), false);
                    if self.dealer.add_session(details).is_err() {
                        return;
                    }
                    cluster.remote.insert(session, node);
                }
                let matching = match entry.matching {
                    MatchPolicy::Exact => "exact",
                    MatchPolicy::Prefix => "prefix",
                    MatchPolicy::Wildcard => "wildcard",
                };
                let invoke = match entry.invoke {
                    InvocationPolicy::Single => "single",
                    InvocationPolicy::First => "first",
                    InvocationPolicy::Last => "last",
                    InvocationPolicy::RoundRobin => "roundrobin",
                    InvocationPolicy::Random => "random",
                };
                let register = Register {
                    request_id: 0,
                    procedure: entry.procedure,
                    options: HashMap::from([
                        ("match".into(), Value::Str(matching.into())),
                        ("invoke".into(), Value::Str(invoke.into())),
                    ]),
                };
                let _ = self.dealer.register_assigned(session, &register, registration as i64);
            }
            Update::Remove(registration, callee) => {
                let session = -(callee as i64);
                if cluster.remote.get(&session) == Some(&node) {
                    let _ = self.dealer.registration(
                        session,
                        Box::new(Unregister {
                            request_id: 0,
                            registration_id: registration as i64,
                        }),
                    );
                }
            }
            Update::Revoke(registration) => {
                let registration_id = registration as i64;
                if let Some(entry) = self.dealer.find_registration(registration_id) {
                    for callee in entry.callees.clone() {
                        let msg = Box::new(Unregister {
                            request_id: 0,
                            registration_id,
                        });
                        if callee < 0 {
                            let _ = self.dealer.registration(callee, msg);
                        } else {
                            let _ = self.registration(callee, msg);
                        }
                    }
                }
            }
            Update::Leave(callee) => {
                let session = -(callee as i64);
                if cluster.remote.get(&session) == Some(&node) {
                    cluster.remote.remove(&session);
                    if let Ok((messages, _)) = self.dealer.remove_session(session) {
                        self.routed(messages);
                    }
                }
            }
        }
    }

    pub(crate) fn peer_gone(&mut self, node: u16) {
        let Some(cluster) = &self.cluster else { return };
        let sessions: Vec<_> = cluster
            .remote
            .iter()
            .filter_map(|(&id, &n)| (n == node).then_some(id))
            .collect();
        for id in sessions {
            self.remote_change(node, Update::Leave((-id) as u64));
        }
    }

    pub(crate) fn remote_reply(&self, callee: i64, msg: Box<dyn Message>) -> Result<(), Error> {
        if let Some(out) = self.dealer.receive_message(callee, msg)? {
            self.call_ended(out.recipient, out.message.as_ref());
            self.deliver_own(out.recipient, out.message.into())?;
        }
        Ok(())
    }

    /// Fail a call to a remote callee whose reply could not be read.
    pub(crate) fn remote_failed(&self, callee: i64, invocation: i64) {
        self.refuse_invocation(callee, invocation);
    }

    /// Whether `callee` still answers `registration` here.
    pub(crate) fn has_callee(&self, registration: i64, callee: i64) -> bool {
        self.dealer
            .find_registration(registration)
            .is_some_and(|r| r.callees.contains(&callee))
    }

    pub(crate) fn invocation_id(&self, callee: i64) -> i64 {
        self.dealer.reserve_invocation(callee)
    }

    pub(crate) fn invoke(&self, callee: i64, mut invocation: Invocation) -> bool {
        let Some(client) = self.clients.get(&callee) else {
            return false;
        };
        if client.queue.full() {
            return false;
        }
        if client.details.static_serializer
            && let Some(id) = invocation.payload.serializer()
        {
            invocation
                .details
                .insert("x_payload_serializer".into(), Value::Int(id.into()));
        }
        self.deliver(callee, invocation).is_ok()
    }

    pub(crate) fn interrupt(&self, callee: i64, request_id: i64, mode: &str) {
        let _ = self.deliver(
            callee,
            Interrupt {
                request_id,
                options: HashMap::from([
                    ("mode".into(), Value::Str(mode.into())),
                    ("reason".into(), Value::Str("wamp.error.canceled".into())),
                ]),
            },
        );
    }
}
