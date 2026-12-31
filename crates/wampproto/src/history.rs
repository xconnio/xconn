//! Events that a router keeps for a topic, as returned by `io.xconn.history`.
use crate::{
    HashMap,
    messages::types::{Error, Value},
};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

/// An event kept by the router.
#[derive(Debug, Clone, Default)]
pub struct HistoricalEvent {
    pub publication: i64,
    pub topic: String,
    /// When the router received the publication, in RFC 3339 UTC with millisecond precision.
    pub timestamp: String,
    pub args: Vec<Value>,
    pub kwargs: HashMap<String, Value>,
    /// The publisher's session ID, authid and authrole, when the publisher was disclosed.
    pub publisher: Option<i64>,
    pub publisher_authid: Option<String>,
    pub publisher_authrole: Option<String>,
}

impl HistoricalEvent {
    /// Read the events from the arguments of a result. Fields of an undisclosed publisher, and an empty
    /// payload, may be absent, but no field may have another type.
    pub fn from_result(args: Option<Vec<Value>>) -> Result<Vec<Self>, Error> {
        let invalid = || Error::new("invalid event history result");
        let args = args.ok_or_else(invalid)?;
        let Ok([Value::List(events)]) = <[Value; 1]>::try_from(args) else {
            return Err(invalid());
        };
        events
            .into_iter()
            .map(Self::from_value)
            .collect::<Option<_>>()
            .ok_or_else(invalid)
    }

    fn from_value(event: Value) -> Option<Self> {
        let Value::Dict(mut event) = event else {
            return None;
        };
        Some(Self {
            publication: integer(event.remove("publication")?)?,
            topic: text(event.remove("topic")?)?,
            timestamp: timestamp(&text(event.remove("timestamp")?)?)?,
            args: match event.remove("args") {
                None => Vec::new(),
                Some(Value::List(args)) => args,
                Some(_) => return None,
            },
            kwargs: match event.remove("kwargs") {
                None => HashMap::new(),
                Some(Value::Dict(kwargs)) => kwargs,
                Some(_) => return None,
            },
            publisher: match event.remove("publisher") {
                None => None,
                Some(value) => Some(integer(value)?),
            },
            publisher_authid: match event.remove("publisher_authid") {
                None => None,
                Some(value) => Some(text(value)?),
            },
            publisher_authrole: match event.remove("publisher_authrole") {
                None => None,
                Some(value) => Some(text(value)?),
            },
        })
    }
}

/// For hosts in other languages. The fields of an undisclosed publisher are absent.
impl From<HistoricalEvent> for Value {
    fn from(event: HistoricalEvent) -> Self {
        let mut fields = HashMap::from([
            ("publication".into(), Value::Int(event.publication)),
            ("topic".into(), Value::Str(event.topic)),
            ("timestamp".into(), Value::Str(event.timestamp)),
            ("args".into(), Value::List(event.args)),
            ("kwargs".into(), Value::Dict(event.kwargs)),
        ]);
        fields.extend(event.publisher.map(|id| ("publisher".into(), Value::Int(id))));
        fields.extend(
            event
                .publisher_authid
                .map(|id| ("publisher_authid".into(), Value::Str(id))),
        );
        fields.extend(
            event
                .publisher_authrole
                .map(|role| ("publisher_authrole".into(), Value::Str(role))),
        );
        Value::Dict(fields)
    }
}

fn integer(value: Value) -> Option<i64> {
    match value {
        Value::Int(n) => Some(n),
        Value::UInt(n) => i64::try_from(n).ok(),
        _ => None,
    }
}

fn text(value: Value) -> Option<String> {
    match value {
        Value::Str(text) => Some(text),
        _ => None,
    }
}

/// The same instant in the router's own format, which every host language can parse.
fn timestamp(text: &str) -> Option<String> {
    let time = OffsetDateTime::parse(text, &Rfc3339).ok()?;
    let utc = time.checked_to_offset(UtcOffset::UTC).filter(|utc| utc.year() >= 0)?;
    format_timestamp(utc)
}

pub(crate) fn format_timestamp(utc: OffsetDateTime) -> Option<String> {
    let format =
        time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");
    utc.format(format).ok()
}
