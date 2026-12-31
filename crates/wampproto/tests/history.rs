#![cfg(feature = "std")]

use std::collections::HashMap;
use wampproto::{history::HistoricalEvent, messages::types::Value};

#[test]
fn malformed_event_history_is_refused() {
    let event = || {
        HashMap::from([
            ("publication".to_owned(), Value::Int(1)),
            ("topic".to_owned(), "com.a".into()),
            ("timestamp".to_owned(), "2026-12-30T10:00:00.123Z".into()),
        ])
    };
    let read = |event| HistoricalEvent::from_result(Some(vec![Value::List(vec![event])]));

    // Absent optional fields are fine, and so is an empty history.
    let events = read(Value::Dict(event())).unwrap();
    assert_eq!((events[0].publication, events[0].topic.as_str()), (1, "com.a"));
    assert!(events[0].args.is_empty() && events[0].kwargs.is_empty());
    assert_eq!(events[0].publisher, None);
    assert_eq!(
        (&events[0].publisher_authid, &events[0].publisher_authrole),
        (&None, &None)
    );
    assert!(
        HistoricalEvent::from_result(Some(vec![Value::List(vec![])]))
            .unwrap()
            .is_empty()
    );

    let text = || Value::Str("1".into());
    for (key, value) in [
        ("publication", text()),
        ("publication", Value::Float(1.0)),
        ("publication", Value::UInt(u64::MAX)),
        ("topic", Value::Int(1)),
        ("timestamp", Value::Int(1)),
        ("args", text()),
        ("args", Value::Dict(HashMap::new())),
        ("args", Value::Null),
        ("kwargs", text()),
        ("kwargs", Value::List(vec![])),
        ("kwargs", Value::Null),
        ("publisher", Value::Bool(true)),
        ("publisher", text()),
        ("publisher", Value::Null),
        ("publisher_authid", Value::Int(1)),
        ("publisher_authid", Value::Null),
        ("publisher_authrole", Value::Int(1)),
        ("publisher_authrole", Value::Null),
    ] {
        let mut event = event();
        event.insert(key.into(), value.clone());
        assert!(read(Value::Dict(event)).is_err(), "{key}: {value:?}");
    }
    for key in ["publication", "topic", "timestamp"] {
        let mut event = event();
        event.remove(key);
        assert!(read(Value::Dict(event)).is_err(), "without {key}");
    }
    assert!(read(Value::Null).is_err());
    assert!(HistoricalEvent::from_result(None).is_err());
    for args in [
        vec![],
        vec![Value::Null],
        vec![Value::List(vec![]), Value::List(vec![])],
    ] {
        assert!(HistoricalEvent::from_result(Some(args)).is_err());
    }
}

#[test]
fn history_timestamps_are_checked_and_converted_to_utc() {
    let read = |timestamp: &str| {
        let event = Value::Dict(HashMap::from([
            ("publication".to_owned(), Value::Int(1)),
            ("topic".to_owned(), "com.a".into()),
            ("timestamp".to_owned(), timestamp.into()),
        ]));
        HistoricalEvent::from_result(Some(vec![Value::List(vec![event])])).map(|events| events[0].timestamp.clone())
    };
    for (timestamp, expected) in [
        ("2026-12-30T10:00:00.123Z", "2026-12-30T10:00:00.123Z"),
        ("2026-12-30T10:00:00Z", "2026-12-30T10:00:00.000Z"),
        ("2026-12-30T10:00:00.1239Z", "2026-12-30T10:00:00.123Z"),
        ("2026-12-31T03:30:00+05:30", "2026-12-30T22:00:00.000Z"),
        ("2024-02-29T00:00:00Z", "2024-02-29T00:00:00.000Z"),
    ] {
        assert_eq!(read(timestamp).unwrap(), expected);
    }
    for timestamp in [
        "",
        "0",
        "yesterday",
        "2026-12-31",
        "2026-12-31T10:00:00",
        "2026-02-30T00:00:00Z",
        "2026-02-29T00:00:00Z",
        "2026-12-31T24:00:00Z",
        "0000-01-01T00:00:00+05:00",
    ] {
        assert!(read(timestamp).is_err(), "{timestamp}");
    }
}
