//! The live nodes of the cluster, and which of them owns each procedure.
//!
//! The owner of `(realm, procedure)` decides whether a register is allowed and assigns its
//! registration ID (see [`crate::registry`]). It is picked by rendezvous hashing: each live node gets
//! a score from the URI and its node ID, and the highest score wins. When a node joins or leaves,
//! only the URIs it wins or owned move. Every node must compute the same owner, so the hash is part
//! of the protocol: FNV-1a 64 over `realm`, a 0xff byte and `procedure`, then mixed with the node
//! ID by SplitMix64.
use crate::wire::MAX_NODE;

#[derive(Debug, Clone)]
pub struct Members {
    local: u16,
    /// Sorted, including `local`.
    live: Vec<u16>,
}

impl Members {
    /// Only `local` is live at first.
    pub fn new(local: u16) -> Self {
        assert!((1..=MAX_NODE).contains(&local), "node ID out of range");
        Members {
            local,
            live: vec![local],
        }
    }

    #[inline]
    pub fn local(&self) -> u16 {
        self.local
    }

    /// Returns `false` when the node was already live.
    pub fn add(&mut self, node: u16) -> bool {
        match self.live.binary_search(&node) {
            Ok(_) => false,
            Err(at) => {
                self.live.insert(at, node);
                true
            }
        }
    }

    /// Returns `false` when the node was not live. The local node cannot be removed.
    pub fn remove(&mut self, node: u16) -> bool {
        if node == self.local {
            return false;
        }
        match self.live.binary_search(&node) {
            Ok(at) => {
                self.live.remove(at);
                true
            }
            Err(_) => false,
        }
    }

    #[inline]
    pub fn contains(&self, node: u16) -> bool {
        self.live.binary_search(&node).is_ok()
    }

    /// Live nodes in ascending order.
    #[inline]
    pub fn live(&self) -> &[u16] {
        &self.live
    }

    /// The node that decides registers for `(realm, procedure)`.
    pub fn owner(&self, realm: &str, procedure: &str) -> u16 {
        let uri = uri_hash(realm, procedure);
        let mut best = (0, self.local);
        for &node in &self.live {
            let score = splitmix64(uri ^ u64::from(node));
            // Ties go to the higher node ID, so every node agrees.
            if (score, node) > best {
                best = (score, node);
            }
        }
        best.1
    }
}

fn uri_hash(realm: &str, procedure: &str) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for &byte in realm.as_bytes().iter().chain(&[0xff]).chain(procedure.as_bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}
