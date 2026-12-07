//! STUN probe, so clients can skip direct connections that can't work.
use crate::{Result, Value, resources::Output, values::object_value};
use std::{collections::HashMap, net::SocketAddr};

pub(super) async fn probe(f: HashMap<String, Value>) -> Result<Output> {
    let servers: Vec<String> = match f.get("servers") {
        None | Some(Value::Null) => vec![],
        Some(Value::List(items)) => items
            .iter()
            .map(|item| match item {
                Value::Str(server) => Ok(server.clone()),
                _ => Err("expected string servers".to_string()),
            })
            .collect::<Result<_>>()?,
        _ => return Err("expected a list of servers".into()),
    };
    let report = xconn::stun::probe(&servers).await.map_err(|error| error.to_string())?;
    let address = |address: Option<SocketAddr>| address.map_or(Value::Null, |address| Value::Str(address.to_string()));
    Ok(Output::plain(object_value([
        ("server", Value::Str(report.server.to_string())),
        ("local", Value::Str(report.local.to_string())),
        ("public", address(report.mapped)),
        (
            "rtt_ms",
            report
                .rtt
                .map_or(Value::Null, |rtt| Value::UInt(rtt.as_millis() as u64)),
        ),
        ("second", address(report.second)),
        ("second_public", address(report.second_mapped)),
        ("nat", Value::Str(report.nat.as_str().into())),
        ("direct", Value::Str(report.direct().as_str().into())),
    ])))
}
