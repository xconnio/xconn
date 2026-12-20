//! Calls this node sent over one link and is still waiting on.
//!
//! Keep one [`Calls`] per link. It hands out the link request numbers for `Frame::Call` and maps
//! `Result` and `Error` back to `T`, such as the caller's session and WAMP request ID. Numbers are
//! never reused on a link, so a late answer to a call that was dropped cannot reach another call.
use foldhash::{HashMap, HashMapExt};

#[derive(Debug)]
pub struct Calls<T> {
    next: u64,
    open: HashMap<u64, T>,
}

impl<T> Default for Calls<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Calls<T> {
    pub fn new() -> Self {
        Calls {
            next: 0,
            open: HashMap::new(),
        }
    }

    /// Open a call and return its request number.
    pub fn start(&mut self, context: T) -> u64 {
        self.next += 1;
        self.open.insert(self.next, context);
        self.next
    }

    /// A progressive result: the call stays open.
    pub fn progress(&self, request: u64) -> Option<&T> {
        self.open.get(&request)
    }

    /// A final result or an error, or a cancel that does not wait for the callee.
    pub fn finish(&mut self, request: u64) -> Option<T> {
        self.open.remove(&request)
    }

    /// The link is gone: every open call fails.
    pub fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        self.open.drain().map(|(_, context)| context)
    }

    pub fn len(&self) -> usize {
        self.open.len()
    }

    pub fn is_empty(&self) -> bool {
        self.open.is_empty()
    }
}
