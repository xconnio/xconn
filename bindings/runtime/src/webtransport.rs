//! WebTransport listeners. Clients connect through the main connect API.
use crate::{
    ByteArray, Result, Value,
    callbacks::server_router,
    resources::{Output, Resource as BridgeResource},
    values::string_field,
};
use std::{collections::HashMap, sync::Arc};
use xconn::webtransport::Listener;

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

pub(super) async fn dispatch(method: &str, fields: HashMap<String, Value>) -> Result<Output> {
    match method {
        "webtransport_listen" => {
            let router = server_router(&fields)?;
            let address = string_field(&fields, "address")?
                .parse()
                .map_err(|_| "invalid WebTransport address")?;
            let Some(Value::List(chain)) = fields.get("certificates") else {
                return Err("WebTransport listener requires a certificate chain".into());
            };
            let certificates = chain
                .iter()
                .map(|value| match value {
                    Value::Bytes(bytes) => Ok(rustls::pki_types::CertificateDer::from(bytes.0.clone())),
                    _ => Err("expected DER certificate".to_string()),
                })
                .collect::<Result<Vec<_>>>()?;
            let Some(Value::Bytes(key)) = fields.get("private_key") else {
                return Err("expected DER private key".into());
            };
            let key = rustls::pki_types::PrivateKeyDer::try_from(key.0.clone()).map_err(str::to_string)?;
            let path = string_field(&fields, "path")?;
            if !path.starts_with('/') {
                return Err("WebTransport path must start with /".into());
            }
            let listener = Listener::with_certificate(router, address, certificates, key, Some(path))
                .await
                .map_err(|e| e.to_string())?;
            let fields = HashMap::from([
                ("address".into(), Value::Str(listener.local_addr.to_string())),
                (
                    "certificate".into(),
                    Value::Bytes(ByteArray(listener.certificate.clone())),
                ),
            ]);
            Ok(Output::resource(
                BridgeResource::WebTransport(Resource::Listener(Arc::new(listener))),
                fields,
            ))
        }
        _ => Err(format!("unknown WebTransport operation {method}")),
    }
}
