use super::MatchPolicy;
use patricia_tree::PatriciaMap;
use slab::Slab;
use smallvec::SmallVec;
use std::collections::HashMap;

/// A URI and its matching policy identify a shared registration or subscription.
#[derive(Default)]
pub struct RouteIndex {
    exact: HashMap<String, i64>,
    prefixes: Option<Box<PatriciaMap<i64>>>,
    wildcards: Option<Box<Wildcards>>,
}

impl RouteIndex {
    pub fn get(&self, policy: MatchPolicy, uri: &str) -> Option<i64> {
        match policy {
            MatchPolicy::Exact => self.exact.get(uri).copied(),
            MatchPolicy::Prefix => self.prefixes.as_ref()?.get(uri).copied(),
            MatchPolicy::Wildcard => self.wildcards.as_ref()?.get(uri),
        }
    }

    pub(crate) fn contains(&self, uri: &str) -> bool {
        [MatchPolicy::Exact, MatchPolicy::Prefix, MatchPolicy::Wildcard]
            .into_iter()
            .any(|policy| self.get(policy, uri).is_some())
    }

    pub fn insert(&mut self, policy: MatchPolicy, uri: &str, id: i64) {
        match policy {
            MatchPolicy::Exact => {
                self.exact.insert(uri.to_owned(), id);
            }
            MatchPolicy::Prefix => {
                self.prefixes.get_or_insert_default().insert(uri, id);
            }
            MatchPolicy::Wildcard => self.wildcards.get_or_insert_default().insert(uri, id),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.prefixes.is_none() && self.wildcards.is_none()
    }

    /// Remove a previously inserted route.
    pub fn remove(&mut self, policy: MatchPolicy, uri: &str) {
        match policy {
            MatchPolicy::Exact => {
                self.exact.remove(uri);
            }
            MatchPolicy::Prefix => {
                let Some(prefixes) = self.prefixes.as_mut() else { return };
                prefixes.remove(uri);
                if prefixes.is_empty() {
                    self.prefixes = None;
                }
            }
            MatchPolicy::Wildcard => {
                let Some(wildcards) = self.wildcards.as_mut() else {
                    return;
                };
                wildcards.remove(uri);
                if wildcards.nodes.len() == 1 {
                    self.wildcards = None;
                }
            }
        }
    }

    /// Calls prefer exact matches, then the longest prefix, then the lowest wildcard ID.
    pub fn best_match(&self, uri: &str) -> Option<i64> {
        if let Some(id) = self.exact.get(uri) {
            return Some(*id);
        }
        if let Some(prefixes) = &self.prefixes
            && let Some((_, id)) = prefixes.get_longest_common_prefix(uri)
        {
            return Some(*id);
        }
        let mut best = None;
        self.wildcards.as_ref()?.for_each_match(uri, |id| {
            best = Some(best.map_or(id, |other: i64| other.min(id)));
        });
        best
    }

    /// Publications reach every matching subscription in subscription ID order.
    pub(crate) fn all_matches(&self, uri: &str) -> SmallVec<[i64; 4]> {
        let mut ids = SmallVec::new();
        if let Some(&id) = self.exact.get(uri) {
            ids.push(id);
        }
        if let Some(prefixes) = &self.prefixes {
            ids.extend(prefixes.common_prefix_values(uri).copied());
        }
        if let Some(wildcards) = &self.wildcards {
            wildcards.for_each_match(uri, |id| ids.push(id));
        }
        ids.sort_unstable();
        ids
    }
}

// Store nodes separately so deep patterns need no recursion, even during cleanup.
// An empty child key consumes one nonempty URI component.
#[derive(Default)]
struct Wildcards {
    nodes: Slab<Node>,
}

#[derive(Default)]
struct Node {
    children: HashMap<String, usize>,
    route: Option<i64>,
}

impl Wildcards {
    fn get(&self, pattern: &str) -> Option<i64> {
        let mut node = self.nodes.get(0)?;
        for part in pattern.split('.') {
            node = &self.nodes[*node.children.get(part)?];
        }
        node.route
    }

    fn insert(&mut self, pattern: &str, id: i64) {
        if self.nodes.is_empty() {
            self.nodes.insert(Node::default()); // Root at index zero.
        }
        let mut parent = 0;
        for part in pattern.split('.') {
            parent = match self.nodes[parent].children.get(part) {
                Some(&child) => child,
                None => {
                    let child = self.nodes.insert(Node::default());
                    self.nodes[parent].children.insert(part.into(), child);
                    child
                }
            };
        }
        self.nodes[parent].route = Some(id);
    }

    fn remove(&mut self, pattern: &str) {
        let mut path = SmallVec::<[_; 8]>::new();
        let mut index = 0;
        for part in pattern.split('.') {
            path.push((index, part));
            let Some(&child) = self.nodes[index].children.get(part) else {
                return;
            };
            index = child;
        }
        self.nodes[index].route = None;
        while let Some((parent, part)) = path.pop() {
            let node = &self.nodes[index];
            if node.route.is_some() || !node.children.is_empty() {
                break;
            }
            self.nodes.remove(index);
            self.nodes[parent].children.remove(part);
            index = parent;
        }
    }

    fn for_each_match(&self, uri: &str, mut visit: impl FnMut(i64)) {
        let root = &self.nodes[0];
        let mut pending = SmallVec::<[_; 4]>::new();
        pending.push((root, uri.split('.')));
        while let Some((node, mut parts)) = pending.pop() {
            match parts.next() {
                Some("") => return,
                Some(part) => {
                    for key in [part, ""] {
                        if let Some(&child) = node.children.get(key) {
                            pending.push((&self.nodes[child], parts.clone()));
                        }
                    }
                }
                None => {
                    if let Some(id) = node.route {
                        visit(id);
                    }
                }
            }
        }
    }
}
