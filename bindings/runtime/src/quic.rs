//! QUIC listeners. Clients connect through the main connect API.
use crate::{
    ByteArray, Result, Value,
    callbacks::server_router,
    resources::{Output, Resource as BridgeResource},
    values::string_field,
};
use std::{collections::HashMap, sync::Arc};
use xconn::quic::Listener;

pub(super) enum Resource {
    Listener(Arc<Listener>),
}

impl Resource {
    pub(super) fn close(&self) {
        match self {
            Self::Listener(listener) => listener.close(),
        }
    }
}

pub(super) async fn dispatch(method: &str, f: HashMap<String, Value>) -> Result<Output> {
    match method {
        "quic_listen" => {
            let router = server_router(&f)?;
            let address = string_field(&f, "address")?
                .parse()
                .map_err(|_| "invalid QUIC address")?;
            let listener = if let Some(Value::List(chain)) = f.get("certificates") {
                let certificates = chain
                    .iter()
                    .map(|value| match value {
                        Value::Bytes(bytes) => Ok(bytes.0.clone()),
                        _ => Err("expected DER certificate".to_string()),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let Some(Value::Bytes(key)) = f.get("private_key") else {
                    return Err("expected DER private key".into());
                };
                Listener::with_certificate(router, address, certificates, key.0.clone()).await
            } else {
                Listener::bind(router, address).await
            }
            .map_err(|e| e.to_string())?;
            let fields = HashMap::from([
                ("address".into(), Value::Str(listener.local_addr.to_string())),
                (
                    "certificate".into(),
                    Value::Bytes(ByteArray(listener.certificate.clone())),
                ),
            ]);
            Ok(Output::resource(
                BridgeResource::Quic(Resource::Listener(Arc::new(listener))),
                fields,
            ))
        }
        _ => Err(format!("unknown QUIC operation {method}")),
    }
}
