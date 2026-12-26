//! Session meta procedures and join and leave events.
use super::*;

/// The procedures of the session meta API.
pub(super) const SESSION_PROCEDURES: &[&str] = &[
    "wamp.session.count",
    "wamp.session.list",
    "wamp.session.get",
    "wamp.session.kill",
    "wamp.session.kill_by_authid",
    "wamp.session.kill_by_authrole",
    "wamp.session.kill_all",
];

impl Realm {
    fn meta_details(details: &SessionDetails) -> Value {
        Value::Dict(HashMap::from([
            ("session".into(), Value::Int(details.id)),
            ("authid".into(), Value::Str(details.authid.clone())),
            ("authrole".into(), Value::Str(details.auth_role.clone())),
            ("authmethod".into(), Value::Str(details.auth_method.clone())),
            ("authextra".into(), Value::Dict(details.auth_extra.clone())),
            ("authprovider".into(), Value::Str(String::new())),
        ]))
    }

    /// Exclude `Router::connect_own` sessions from meta API listings, termination and notifications.
    fn is_client(details: &SessionDetails) -> bool {
        details.auth_method != ROUTER_AUTH_METHOD
    }

    pub(super) fn meta_event(&mut self, id: i64, joined: bool) {
        let Some(client) = self.clients.get(&id).filter(|c| Self::is_client(&c.details)) else {
            return;
        };
        let args = if joined {
            vec![Self::meta_details(&client.details)]
        } else {
            vec![
                Value::Int(id),
                Value::Str(client.details.authid.clone()),
                Value::Str(client.details.auth_role.clone()),
            ]
        };
        let message = Publish {
            request_id: 1,
            options: HashMap::from([("exclude_me".into(), Value::Bool(true))]),
            topic: if joined {
                "wamp.session.on_join"
            } else {
                "wamp.session.on_leave"
            }
            .into(),
            payload: Payload::new(Some(args), None),
        };

        if let Ok(publication) = self.broker.receive_publish(id, message) {
            for delivery in publication.events {
                self.deliver_event(delivery, true);
            }
        }
    }

    pub(super) fn meta_call(&mut self, caller: i64, call: &Call) -> Result<bool, Error> {
        if !SESSION_PROCEDURES.contains(&call.procedure.as_str()) {
            return Ok(false);
        }

        let payload = call
            .payload
            .args()
            .and_then(|args| Ok((args.unwrap_or_default(), call.payload.kwargs()?)));
        let result = (|| -> Result<Vec<Value>, &str> {
            let (args, kwargs) = payload.map_err(|_| "wamp.error.invalid_argument")?;
            match call.procedure.as_str() {
                "wamp.session.count" | "wamp.session.list" => {
                    let roles = match args {
                        [] => None,
                        [Value::List(roles)] if roles.iter().all(|r| matches!(r, Value::Str(_))) => Some(roles),
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    let mut ids: Vec<_> = self
                        .clients
                        .values()
                        .filter(|c| Self::is_client(&c.details))
                        .filter(|c| {
                            roles.is_none_or(|roles| {
                                roles.is_empty()
                                    || roles
                                        .iter()
                                        .any(|role| matches!(role, Value::Str(name) if name == &c.details.auth_role))
                            })
                        })
                        .map(|c| c.details.id)
                        .collect();
                    ids.sort();

                    if call.procedure.ends_with("count") {
                        Ok(vec![Value::Int(ids.len() as i64)])
                    } else {
                        Ok(vec![Value::List(ids.into_iter().map(Value::Int).collect())])
                    }
                }
                "wamp.session.get" => {
                    let id = match args {
                        [Value::Int(id)] => *id,
                        [Value::UInt(id)] => i64::try_from(*id).map_err(|_| "wamp.error.invalid_argument")?,
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    self.clients
                        .get(&id)
                        .filter(|c| Self::is_client(&c.details))
                        .map(|c| vec![Self::meta_details(&c.details)])
                        .ok_or("wamp.error.no_such_session")
                }
                _ => {
                    let targets: Vec<i64> = match call.procedure.as_str() {
                        "wamp.session.kill" => {
                            let id = match args {
                                [Value::Int(id)] => *id,
                                [Value::UInt(id)] => i64::try_from(*id).map_err(|_| "wamp.error.invalid_argument")?,
                                _ => return Err("wamp.error.invalid_argument"),
                            };

                            if id == caller || !self.clients.get(&id).is_some_and(|c| Self::is_client(&c.details)) {
                                return Err("wamp.error.no_such_session");
                            }

                            vec![id]
                        }
                        "wamp.session.kill_by_authid" | "wamp.session.kill_by_authrole" => {
                            let value = match args {
                                [Value::Str(value)] => value,
                                _ => return Err("wamp.error.invalid_argument"),
                            };
                            self.clients
                                .values()
                                .filter(|c| {
                                    c.details.id != caller
                                        && Self::is_client(&c.details)
                                        && if call.procedure.ends_with("authid") {
                                            &c.details.authid == value
                                        } else {
                                            &c.details.auth_role == value
                                        }
                                })
                                .map(|c| c.details.id)
                                .collect()
                        }
                        _ => {
                            if !args.is_empty() {
                                return Err("wamp.error.invalid_argument");
                            }

                            self.clients
                                .values()
                                .filter(|c| c.details.id != caller && Self::is_client(&c.details))
                                .map(|c| c.details.id)
                                .collect()
                        }
                    };
                    let reason = match kwargs.and_then(|k| k.get("reason")) {
                        None => "wamp.close.killed".into(),
                        Some(Value::Str(s)) => s.clone(),
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    let mut details = HashMap::new();

                    if let Some(value) = kwargs.and_then(|k| k.get("message")) {
                        if !matches!(value, Value::Str(_)) {
                            return Err("wamp.error.invalid_argument");
                        }

                        details.insert("message".into(), value.clone());
                    }

                    let goodbye: Arc<dyn Message> = Arc::new(Goodbye { details, reason });
                    for id in &targets {
                        self.close_client(*id, goodbye.clone());
                    }

                    if call.procedure == "wamp.session.kill" {
                        Ok(vec![])
                    } else {
                        Ok(vec![Value::List(targets.into_iter().map(Value::Int).collect())])
                    }
                }
            }
        })();

        match result {
            Ok(args) => self.deliver(
                caller,
                Result_ {
                    request_id: call.request_id,
                    details: HashMap::new(),
                    payload: Payload::new(Some(args), None),
                },
            )?,
            Err(uri) => self.deliver(caller, call_error(call.request_id, uri))?,
        }

        Ok(true)
    }
}

impl Router {
    pub fn enable_meta_api(&self, name: &str) -> Result<(), Error> {
        let realm = self.realm(name)?;
        let realm = &mut *realm.write().unwrap();
        realm.config.meta_api = true;
        for procedure in SESSION_PROCEDURES {
            let updates = realm.probes.answered_by_router(procedure, &realm.broker);
            realm.notify_watches(updates);
        }
        Ok(())
    }
}
