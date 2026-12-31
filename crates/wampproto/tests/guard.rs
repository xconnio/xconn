use wampproto::{HashMap, guard::SubscriptionGuardRequest, messages::types::Value};

#[test]
fn malformed_guard_requests_are_refused() {
    let read = |changed: Option<(&str, Option<Value>)>| {
        let mut kwargs = HashMap::from([
            ("topic".to_owned(), Value::Str("com.a".into())),
            ("session".to_owned(), Value::Int(1)),
            ("authid".to_owned(), Value::Str("alice".into())),
            ("authrole".to_owned(), Value::Str("customer".into())),
        ]);
        match changed {
            Some((key, Some(value))) => kwargs.insert(key.into(), value),
            Some((key, None)) => kwargs.remove(key),
            None => None,
        };
        SubscriptionGuardRequest::from_kwargs(kwargs)
    };

    let request = read(None).unwrap();
    assert_eq!((request.topic.as_str(), request.session_id), ("com.a", 1));
    assert_eq!(
        (request.authid.as_str(), request.authrole.as_str()),
        ("alice", "customer")
    );
    for id in [Value::UInt(1), Value::Int(1 << 53)] {
        assert!(read(Some(("session", Some(id)))).is_some());
    }

    for session in [
        Value::Bool(true),
        Value::Str("1".into()),
        Value::Float(1.0),
        Value::List(vec![Value::Int(1)]),
        Value::Null,
        Value::Int(0),
        Value::Int(-1),
        Value::Int((1 << 53) + 1),
        Value::UInt(u64::MAX),
    ] {
        assert!(read(Some(("session", Some(session.clone())))).is_none(), "{session:?}");
    }
    for key in ["topic", "authid", "authrole"] {
        for value in [Value::Int(1), Value::Bool(true), Value::Null] {
            assert!(read(Some((key, Some(value.clone())))).is_none(), "{key}: {value:?}");
        }
    }
    for key in ["topic", "session", "authid", "authrole"] {
        assert!(read(Some((key, None))).is_none(), "without {key}");
    }
}
