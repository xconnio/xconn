//! Router, realm, policy and listener operations.
use crate::{
    Result, Value,
    callbacks::{get_callbacks, server_router},
    resources::{Output, Resource, get_router},
    values::{dictionary, handle_field, object_value, string_field},
};
use std::{collections::HashMap, sync::Arc};
use xconn::{
    router::{Action, MatchPolicy, Permission, RealmConfig, Router},
    server::Server,
};

fn permissions(value: &Value) -> Result<Vec<Permission>> {
    let Value::List(values) = value else {
        return Err("permissions must be an array".into());
    };
    values
        .iter()
        .map(|value| {
            let fields = dictionary(value)?;
            let policy = match fields.get("match") {
                Some(Value::Str(policy)) if !policy.is_empty() => policy.as_str(),
                _ => "exact",
            };
            let allowed = [
                ("call", Action::Call),
                ("register", Action::Register),
                ("publish", Action::Publish),
                ("subscribe", Action::Subscribe),
                ("history", Action::History),
            ]
            .into_iter()
            .filter_map(|(key, action)| (fields.get(key) == Some(&Value::Bool(true))).then_some(action));
            Ok(Permission::new(
                string_field(&fields, "uri")?,
                MatchPolicy::parse(policy).map_err(|e| e.message)?,
            )
            .allow(allowed))
        })
        .collect()
}

fn foreign_authorizer(fields: &HashMap<String, Value>) -> Result<xconn::router::Authorizer> {
    let callbacks = get_callbacks(handle_field(fields, "callback")?)?;

    // The client controls the size of the message and authextra, so leave them out unless needed.
    if fields.get("message") == Some(&Value::Bool(false)) {
        return Ok(Arc::new(move |details, request| {
            let action = match request.action {
                Action::Publish => "publish",
                Action::Subscribe => "subscribe",
                Action::Register => "register",
                Action::Call => "call",
                Action::History => "history",
                Action::Probe => "probe",
                _ => return false,
            };
            let policy = match request.matching {
                MatchPolicy::Exact => "exact",
                MatchPolicy::Prefix => "prefix",
                MatchPolicy::Wildcard => "wildcard",
            };
            let response = callbacks.call(
                "authorize",
                object_value([
                    ("session_id", Value::Int(details.id)),
                    ("realm", Value::Str(details.realm.clone())),
                    ("authid", Value::Str(details.authid.clone())),
                    ("authrole", Value::Str(details.auth_role.clone())),
                    ("action", Value::Str(action.into())),
                    ("uri", Value::Str(request.uri.into())),
                    ("match", Value::Str(policy.into())),
                ]),
            );
            matches!(response, Ok(Value::Bool(true)))
        }));
    }

    Ok(Arc::new(move |details, request| {
        let Ok(wire) = request.message().marshal() else {
            return false;
        };
        let response = callbacks.call(
            "authorize",
            object_value([
                ("session_id", Value::Int(details.id)),
                ("realm", Value::Str(details.realm.clone())),
                ("authid", Value::Str(details.authid.clone())),
                ("authrole", Value::Str(details.auth_role.clone())),
                ("authmethod", Value::Str(details.auth_method.clone())),
                ("authextra", Value::Dict(details.auth_extra.clone())),
                ("message", Value::List(wire)),
            ]),
        );
        matches!(response, Ok(Value::Bool(true)))
    }))
}

/// The address to listen on. Its host may be a name such as `localhost`.
pub(super) async fn listen_address(fields: &HashMap<String, Value>) -> Result<std::net::SocketAddr> {
    tokio::net::lookup_host(string_field(fields, "address")?)
        .await
        .map_err(|e| e.to_string())?
        .next()
        .ok_or("listener address resolved to no addresses".into())
}

pub(super) async fn dispatch(method: &str, f: HashMap<String, Value>) -> Result<Output> {
    let plain = |value| Ok(Output::plain(value));

    match method {
        "router_new" => {
            let r = Router::new();

            if let Some(Value::Str(realm)) = f.get("realm") {
                r.add_realm(realm, RealmConfig::default()).map_err(|e| e.to_string())?;
            }

            let management = if f.get("management") == Some(&Value::Bool(true)) {
                let config = RealmConfig {
                    roles: HashMap::from([
                        ("trusted".into(), vec![Permission::all()]),
                        (
                            "anonymous".into(),
                            vec![Permission::prefix("io.xconn.mgmt.").allow([Action::Call, Action::Subscribe])],
                        ),
                    ]),
                    ..RealmConfig::default()
                };
                Some(
                    xconn::management::Management::start(r.clone(), Some(config))
                        .await
                        .map_err(|error| error.to_string())?,
                )
            } else {
                None
            };
            Ok(Output::resource(
                Resource::Router {
                    router: r,
                    _management: management.map(Box::new),
                },
                HashMap::new(),
            ))
        }
        "permission_match" => {
            let policy =
                xconn::wampproto::routing::MatchPolicy::parse(&string_field(&f, "policy")?).map_err(|e| e.message)?;
            plain(Value::Bool(
                policy.matches(&string_field(&f, "pattern")?, &string_field(&f, "uri")?),
            ))
        }
        "role_add" | "role_remove" | "role_has" | "realm_meta" | "realm_authorizer" => {
            let router = get_router(handle_field(&f, "handle")?)?;
            let realm = string_field(&f, "realm")?;

            match method {
                "role_add" => {
                    router
                        .add_role(
                            &realm,
                            string_field(&f, "name")?,
                            permissions(f.get("permissions").ok_or("missing permissions")?)?,
                        )
                        .map_err(|e| e.to_string())?;
                }
                "role_remove" => {
                    router
                        .remove_role(&realm, &string_field(&f, "name")?)
                        .map_err(|e| e.to_string())?;
                }
                "role_has" => {
                    return plain(Value::Bool(
                        router
                            .has_role(&realm, &string_field(&f, "name")?)
                            .map_err(|e| e.to_string())?,
                    ));
                }
                "realm_meta" => {
                    router.enable_meta_api(&realm).map_err(|e| e.to_string())?;
                }
                _ => {
                    router
                        .set_authorizer(&realm, foreign_authorizer(&f)?)
                        .map_err(|e| e.to_string())?;
                }
            }

            plain(Value::Null)
        }
        "realm_add" | "realm_has" | "realm_remove" | "realm_alias" => {
            let router = get_router(handle_field(&f, "handle")?)?;
            let realm = string_field(&f, "realm")?;

            match method {
                "realm_has" => plain(Value::Bool(router.has_realm(&realm))),
                "realm_remove" => {
                    router.remove_realm(&realm).map_err(|e| e.to_string())?;
                    plain(Value::Null)
                }
                "realm_alias" => {
                    router
                        .add_alias(&realm, string_field(&f, "alias")?)
                        .map_err(|e| e.to_string())?;
                    plain(Value::Null)
                }
                _ => {
                    let config = dictionary(f.get("config").unwrap_or(&Value::Null))?;
                    let mut realm_config = RealmConfig {
                        meta_api: config.get("meta") == Some(&Value::Bool(true)),
                        disclose_caller: config.get("disclose_caller") == Some(&Value::Bool(true)),
                        disclose_publisher: config.get("disclose_publisher") == Some(&Value::Bool(true)),
                        ..RealmConfig::default()
                    };

                    if config.get("legacy_go") == Some(&Value::Bool(true)) {
                        realm_config.roles.remove("anonymous");
                    }

                    if config.get("default_roles") == Some(&Value::Bool(false)) {
                        realm_config.roles.clear();
                    }

                    if let Some(Value::List(roles)) = config.get("roles") {
                        for role in roles {
                            let role = dictionary(role)?;
                            let name = string_field(&role, "name")?;

                            if realm_config.roles.contains_key(&name) {
                                return Err("role already exists".into());
                            }

                            realm_config.roles.insert(
                                name,
                                permissions(role.get("permissions").ok_or("missing permissions")?)?,
                            );
                        }
                    }

                    if config.get("allow_all") == Some(&Value::Bool(true)) {
                        realm_config.authorizer = Some(Arc::new(|_, _| true));
                    }

                    if config.contains_key("callback") {
                        realm_config.authorizer = Some(foreign_authorizer(&config)?);
                    }

                    router.add_realm(realm, realm_config).map_err(|e| e.to_string())?;
                    plain(Value::Null)
                }
            }
        }
        "listen" => {
            let r = server_router(&f)?;

            if f.get("network") == Some(&Value::Str("unix".into())) {
                #[cfg(unix)]
                {
                    let path = string_field(&f, "address")?;
                    let transport = string_field(&f, "transport")?;
                    #[cfg(feature = "yamux")]
                    if transport == "yamux" {
                        let listener = xconn::server::UnixServer::yamux(r, &path)
                            .await
                            .map_err(|error| error.to_string())?;
                        return Ok(Output::resource(
                            Resource::UnixListener(listener),
                            HashMap::from([("address".into(), Value::Str(path))]),
                        ));
                    }
                    if transport != "websocket" && transport != "rawsocket" {
                        return Err("unsupported Unix listener transport".into());
                    }
                    let listener = xconn::server::UnixServer::listen(r, &path, transport == "websocket")
                        .await
                        .map_err(|error| error.to_string())?;
                    return Ok(Output::resource(
                        Resource::UnixListener(listener),
                        HashMap::from([("address".into(), Value::Str(path))]),
                    ));
                }

                #[cfg(not(unix))]
                return Err("Unix sockets are not available on this platform".into());
            }

            let address = listen_address(&f).await?;
            let server = match string_field(&f, "transport")?.as_str() {
                "websocket" => Server::websocket(r, address).await,
                #[cfg(feature = "yamux")]
                "yamux" => {
                    if let Some(Value::List(chain)) = f.get("certificates") {
                        let certificates = chain
                            .iter()
                            .map(|value| match value {
                                Value::Bytes(bytes) => Ok(rustls::pki_types::CertificateDer::from(bytes.0.clone())),
                                _ => Err("expected DER certificate".to_string()),
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let Some(Value::Bytes(key)) = f.get("private_key") else {
                            return Err("expected DER private key".into());
                        };
                        let key = rustls::pki_types::PrivateKeyDer::try_from(key.0.clone()).map_err(str::to_owned)?;
                        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
                            rustls::crypto::ring::default_provider(),
                        ))
                        .with_safe_default_protocol_versions()
                        .map_err(|e| e.to_string())?
                        .with_no_client_auth()
                        .with_single_cert(certificates, key)
                        .map_err(|e| e.to_string())?;
                        Server::yamux_tls(r, address, Arc::new(tls)).await
                    } else {
                        Server::yamux(r, address).await
                    }
                }
                "rawsocket" => Server::rawsocket(r, address).await,
                _ => return Err("unsupported listener transport".into()),
            }
            .map_err(|e| e.to_string())?;
            let address = server.local_addr.to_string();
            Ok(Output::resource(
                Resource::Listener(server),
                HashMap::from([("address".into(), Value::Str(address))]),
            ))
        }
        _ => Err(format!("unknown router operation {method}")),
    }
}
