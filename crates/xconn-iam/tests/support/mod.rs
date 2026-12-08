#![allow(dead_code)]

use async_trait::async_trait;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use xconn_iam::{
    Config, Events, Iam, Message, PasswordPolicy, Sender,
    store::{MemoryStore, Store},
};

pub const PASSWORD: &str = "Secret-pass1";

#[derive(Default)]
pub struct Outbox {
    sent: Mutex<Vec<Message>>,
    pub failing: AtomicBool,
}

impl Outbox {
    pub fn code(&self, to: &str) -> String {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::Code {
                    to: recipient, code, ..
                } if recipient == to => Some(code.clone()),
                _ => None,
            })
            .expect("no code was sent")
    }

    pub fn last(&self) -> Option<Message> {
        self.sent.lock().unwrap().last().cloned()
    }

    pub fn len(&self) -> usize {
        self.sent.lock().unwrap().len()
    }
}

#[async_trait]
impl Sender for Outbox {
    async fn send(&self, message: Message) -> Result<(), String> {
        if self.failing.load(Ordering::SeqCst) {
            return Err("mail server down".into());
        }
        self.sent.lock().unwrap().push(message);
        Ok(())
    }
}

pub struct Harness {
    pub iam: Arc<Iam>,
    pub outbox: Arc<Outbox>,
    pub clock: Arc<AtomicI64>,
}

impl Harness {
    pub fn new() -> Self {
        let outbox = Arc::new(Outbox::default());
        let clock = Arc::new(AtomicI64::new(1_000_000));
        let now = clock.clone();
        let config = Config {
            password: PasswordPolicy {
                iterations: 1000,
                ..Default::default()
            },
            clock: Arc::new(move || now.load(Ordering::SeqCst)),
            ..Default::default()
        };
        let iam = Arc::new(Iam::new(Arc::new(MemoryStore::new()), outbox.clone(), config));
        Self { iam, outbox, clock }
    }

    pub fn with_events(&mut self, events: Arc<dyn Events>) {
        self.rebuild(Arc::new(MemoryStore::new()), Some(events));
    }

    pub fn with_store(&mut self, store: Arc<dyn Store>) {
        self.rebuild(store, None);
    }

    pub fn with_config(&mut self, change: impl FnOnce(&mut Config)) {
        let mut config = self.config();
        change(&mut config);
        self.iam = Arc::new(Iam::new(Arc::new(MemoryStore::new()), self.outbox.clone(), config));
    }

    fn config(&self) -> Config {
        let now = self.clock.clone();
        Config {
            password: PasswordPolicy {
                iterations: 1000,
                ..Default::default()
            },
            clock: Arc::new(move || now.load(Ordering::SeqCst)),
            ..Default::default()
        }
    }

    fn rebuild(&mut self, store: Arc<dyn Store>, events: Option<Arc<dyn Events>>) {
        let config = self.config();
        let mut iam = Iam::new(store, self.outbox.clone(), config);
        if let Some(events) = events {
            iam = iam.with_events(events);
        }
        self.iam = Arc::new(iam);
    }

    pub fn advance_secs(&self, seconds: i64) {
        self.clock.fetch_add(seconds * 1000, Ordering::SeqCst);
    }
}
