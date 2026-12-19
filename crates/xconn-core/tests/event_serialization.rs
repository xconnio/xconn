use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};
use wampproto::messages::{message::Message, types::Error};
use xconn_core::{
    Codec, Serializer, Value,
    router::{RealmConfig, Router},
};

#[derive(Debug, Clone)]
struct CountingJson {
    encoded: Arc<AtomicUsize>,
    shared: bool,
}

impl Serializer for CountingJson {
    fn codec(&self) -> Codec {
        Codec::Json
    }

    fn is_static(&self) -> bool {
        !self.shared
    }

    fn shared_event_codec(&self) -> Option<Codec> {
        if self.shared {
            Codec::Json.shared_event_codec()
        } else {
            None
        }
    }

    fn serialize(&self, message: &dyn Message) -> Result<Vec<u8>, Error> {
        if message.message_type() == Value::Int(36) {
            self.encoded.fetch_add(1, Ordering::Relaxed);
        }
        Codec::Json.serialize(message)
    }

    fn deserialize(&self, data: Vec<u8>) -> Result<Box<dyn Message>, Error> {
        Codec::Json.deserialize(data)
    }
}

#[tokio::test]
async fn fanout_preserves_mixed_encodings_and_custom_writers() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let publisher = router
        .connect_internal("realm", "publisher", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    let shared = CountingJson {
        encoded: Arc::default(),
        shared: true,
    };
    let custom = CountingJson {
        encoded: Arc::default(),
        shared: false,
    };
    let serializers: Vec<Box<dyn Serializer>> = vec![
        Box::new(shared.clone()),
        Box::new(Codec::MsgPack),
        Box::new(shared.clone()),
        Box::new(Codec::Cbor),
        Box::new(custom.clone()),
        Box::new(custom.clone()),
    ];
    let mut subscribers = Vec::new();
    for serializer in serializers {
        let session = router
            .connect_internal("realm", "subscriber", "trusted", serializer)
            .await
            .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        session
            .subscribe("feed", move |event| {
                tx.send(event.args).unwrap();
                async {}
            })
            .send()
            .await
            .unwrap();
        subscribers.push((session, rx));
    }
    for seq in 0..4 {
        publisher.publish("feed").arg(Value::Int(seq)).send().await.unwrap();
    }
    for (_, rx) in &mut subscribers {
        for seq in 0..4 {
            assert_eq!(
                timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap(),
                vec![Value::Int(seq)]
            );
        }
    }
    assert_eq!(shared.encoded.load(Ordering::Relaxed), 4);
    assert_eq!(custom.encoded.load(Ordering::Relaxed), 8);
    router.close();
}
