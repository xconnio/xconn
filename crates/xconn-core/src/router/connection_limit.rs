//! Limits on open connections, in total and per client address.
use super::rate_limit::{client_network, due};
use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::Instant,
};

#[derive(Clone, Copy, Default)]
pub(super) struct ConnectionLimits {
    pub(super) total: Option<usize>,
    pub(super) per_address: Option<usize>,
}

/// The connections of a router and its clones, counted while there is a limit.
#[derive(Default)]
pub(super) struct OpenConnections(Mutex<Counts>);

#[derive(Default)]
struct Counts {
    total: usize,
    /// Only addresses with an open connection, so never more than `total`.
    by_address: HashMap<IpAddr, usize>,
    warned: Option<Instant>,
}

/// An admitted connection. Keep it until the connection has closed, which makes room for another.
pub struct ConnectionSlot {
    client: Option<IpAddr>,
    /// None if connections are not limited.
    counted: Option<Arc<OpenConnections>>,
}

impl ConnectionSlot {
    /// The address the client connected from, if it has one.
    pub fn client(&self) -> Option<IpAddr> {
        self.client
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        let Some(open) = &self.counted else { return };
        let mut counts = open.0.lock().unwrap();
        counts.total -= 1;
        if let Some(address) = self.client.map(client_network)
            && let Some(count) = counts.by_address.get_mut(&address)
        {
            *count -= 1;
            if *count == 0 {
                counts.by_address.remove(&address);
            }
        }
    }
}

impl ConnectionLimits {
    pub(super) fn any(self) -> bool {
        self.total.is_some() || self.per_address.is_some()
    }

    /// Reserve a slot, or return None if a limit is reached.
    pub(super) fn reserve(self, open: &Arc<OpenConnections>, client: Option<IpAddr>) -> Option<ConnectionSlot> {
        if !self.any() {
            return Some(ConnectionSlot { client, counted: None });
        }
        let address = client.map(client_network);
        let mut counts = open.0.lock().unwrap();
        let from_address = address.and_then(|address| counts.by_address.get(&address)).copied();
        let reason = if self.total.is_some_and(|limit| counts.total >= limit) {
            "the router has too many connections"
        } else if self.per_address.is_some_and(|limit| from_address.unwrap_or(0) >= limit) {
            "its address has too many connections"
        } else {
            counts.total += 1;
            if let Some(address) = address {
                *counts.by_address.entry(address).or_default() += 1;
            }
            return Some(ConnectionSlot {
                client,
                counted: Some(open.clone()),
            });
        };
        if due(&mut counts.warned, Instant::now()) {
            tracing::warn!(
                ip = client.map(tracing::field::display),
                "refused a connection: {reason}"
            );
        }
        None
    }
}

#[cfg(test)]
#[path = "../../tests/internal/connection_limit.rs"]
mod tests;
