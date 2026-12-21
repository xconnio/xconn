//! Shared sans-I/O router data and message adaptation.
use crate::messages::payload::Payload;
use crate::messages::{
    message::Message,
    types::{Error, Value},
};
use std::collections::HashMap;

mod index;
pub use index::RouteIndex;

pub struct RoutedMessage {
    pub message: Box<dyn Message>,
    pub recipient: i64,
}

impl RoutedMessage {
    pub(crate) fn new(recipient: i64, message: Box<dyn Message>) -> Self {
        Self { recipient, message }
    }
}

pub(crate) fn flag(d: &HashMap<String, Value>, key: &str) -> bool {
    matches!(d.get(key), Some(Value::Bool(true)))
}

pub(crate) fn option<'a>(d: &'a HashMap<String, Value>, key: &str, default: &'a str) -> &'a str {
    if let Some(Value::Str(v)) = d.get(key) {
        v
    } else {
        default
    }
}

pub(crate) fn error(recipient: i64, code: i64, request: i64, uri: &str) -> Result<RoutedMessage, Error> {
    Ok(RoutedMessage::new(
        recipient,
        Box::new(crate::messages::error::Error {
            message_type: Value::Int(code),
            request_id: request,
            options: HashMap::new(),
            uri: uri.into(),
            payload: Payload::default(),
        }),
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MatchPolicy {
    Exact,
    Prefix,
    Wildcard,
}

impl MatchPolicy {
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value {
            "" | "exact" => Ok(Self::Exact),
            "prefix" => Ok(Self::Prefix),
            "wildcard" => Ok(Self::Wildcard),
            _ => Err(Error::new("invalid match policy")),
        }
    }

    /// Whether `uri` is well formed: components without spaces or `#`, which only a pattern can leave empty.
    pub fn is_valid(self, uri: &str) -> bool {
        !uri.contains(|c: char| c == '#' || c.is_whitespace())
            && (self != Self::Exact || uri.split('.').all(|component| !component.is_empty()))
    }

    pub fn matches(self, pattern: &str, uri: &str) -> bool {
        match self {
            Self::Exact => pattern == uri,
            Self::Prefix => uri.starts_with(pattern),
            Self::Wildcard => wildcard_match(pattern, uri),
        }
    }

    /// True when the grant covers the entire requested pattern.
    pub fn covers(self, pattern: &str, policy: Self, uri: &str) -> bool {
        match policy {
            MatchPolicy::Exact => self.matches(pattern, uri),
            MatchPolicy::Prefix => self == MatchPolicy::Prefix && uri.starts_with(pattern),
            MatchPolicy::Wildcard => match self {
                MatchPolicy::Exact => false,
                MatchPolicy::Wildcard => pattern == uri,
                MatchPolicy::Prefix => {
                    // A prefix must end before the first empty component.
                    uri.starts_with(pattern) && !pattern.starts_with('.') && !pattern.contains("..")
                }
            },
        }
    }

    /// True when some URI matches both patterns.
    pub fn overlaps(self, pattern: &str, policy: Self, other: &str) -> bool {
        match (self, policy) {
            (Self::Exact, _) => policy.matches(other, pattern),
            (_, Self::Exact) => self.matches(pattern, other),
            (Self::Prefix, Self::Prefix) => pattern.starts_with(other) || other.starts_with(pattern),
            (Self::Prefix, Self::Wildcard) => prefix_overlaps_wildcard(pattern, other),
            (Self::Wildcard, Self::Prefix) => prefix_overlaps_wildcard(other, pattern),
            (Self::Wildcard, Self::Wildcard) => {
                let mut right = other.split('.');
                pattern.split('.').all(|left| {
                    right
                        .next()
                        .is_some_and(|part| left.is_empty() || part.is_empty() || left == part)
                }) && right.next().is_none()
            }
        }
    }
}

fn prefix_overlaps_wildcard(mut prefix: &str, pattern: &str) -> bool {
    for part in pattern.split('.') {
        // Only the last component of the prefix can be incomplete.
        let Some((component, rest)) = prefix.split_once('.') else {
            return part.is_empty() || part.starts_with(prefix);
        };
        if component.is_empty() || (!part.is_empty() && part != component) {
            return false;
        }
        prefix = rest;
    }
    false
}

/// The IDs of the registrations or subscriptions that a session left, in order, and how many
/// sessions remain on each.
pub type LeftRoutes = Vec<(i64, usize)>;

/// Each empty dot-separated component matches one nonempty component. All other text is literal.
pub fn wildcard_match(pattern: &str, uri: &str) -> bool {
    let mut components = uri.split('.');
    pattern.split('.').all(|part| {
        components
            .next()
            .is_some_and(|value| !value.is_empty() && (part.is_empty() || part == value))
    }) && components.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::{
        MatchPolicy,
        MatchPolicy::{Exact, Prefix, Wildcard},
    };

    #[test]
    fn wildcard_permissions_treat_nonempty_components_literally() {
        assert!(Prefix.covers("com.*.", Wildcard, "com.*..status"));
        assert!(!Prefix.covers("com.*.", Wildcard, "com..status"));
        assert!(!Wildcard.overlaps("com.*.status", Prefix, "com.device."));
        assert!(!Wildcard.overlaps("com.*.status", Wildcard, "com.device."));
    }

    #[test]
    fn overlapping_patterns_share_a_uri() {
        type Pattern = (MatchPolicy, &'static str);
        let cases: &[(Pattern, Pattern, bool)] = &[
            ((Exact, "com.a"), (Exact, "com.a"), true),
            ((Exact, "com.a"), (Exact, "com.b"), false),
            ((Exact, "com.a"), (Prefix, "com."), true),
            ((Exact, "com.a"), (Wildcard, "com."), true),
            ((Exact, "com."), (Wildcard, "com."), false),
            ((Prefix, "com."), (Prefix, "com.a."), true),
            ((Prefix, "com.a"), (Prefix, "com.b"), false),
            ((Prefix, ""), (Wildcard, "a..b"), true),
            ((Prefix, "com.orders."), (Wildcard, "com.orders..updates"), true),
            ((Prefix, "com.orders.1.up"), (Wildcard, "com.orders..updates"), true),
            ((Prefix, "com.orders.1.s"), (Wildcard, "com.orders..updates"), false),
            (
                (Prefix, "com.orders.1.updates."),
                (Wildcard, "com.orders..updates"),
                false,
            ),
            ((Prefix, "com.orders.."), (Wildcard, "com.orders..updates"), false),
            (
                (Wildcard, "com.orders..status"),
                (Wildcard, "com.orders..updates"),
                false,
            ),
            ((Wildcard, "com..updates"), (Wildcard, "com.orders."), true),
            ((Wildcard, "com..updates"), (Wildcard, "com.orders"), false),
            ((Wildcard, "com."), (Wildcard, "com."), true),
            ((Prefix, ".a"), (Wildcard, ".a"), false),
            ((Prefix, "a."), (Wildcard, "a"), false),
            ((Wildcard, "a..β"), (Wildcard, ".b.β"), true),
        ];
        for ((a, left), (b, right), expected) in cases {
            assert_eq!(a.overlaps(left, *b, right), *expected, "{a:?} {left} and {b:?} {right}");
            assert_eq!(b.overlaps(right, *a, left), *expected, "{b:?} {right} and {a:?} {left}");
        }
    }

    /// Compares `overlaps` with every short URI over a small alphabet.
    #[test]
    fn overlaps_agrees_with_matches() {
        let words = |alphabet: &str, length: usize| {
            let mut all = vec![String::new()];
            let mut last = all.clone();
            for _ in 0..length {
                last = last
                    .iter()
                    .flat_map(|word| alphabet.chars().map(move |c| format!("{word}{c}")))
                    .collect();
                all.extend(last.iter().cloned());
            }
            all
        };
        let uris = words("ab.", 6);
        // The shortest URI two such patterns share has at most six characters.
        let patterns: Vec<_> = words("ab.", 2)
            .into_iter()
            .flat_map(|p| [(Exact, p.clone()), (Prefix, p.clone()), (Wildcard, p)])
            .map(|(policy, p)| {
                let matches: Vec<_> = uris.iter().map(|uri| policy.matches(&p, uri)).collect();
                (policy, p, matches)
            })
            .collect();
        for (a, left, left_matches) in &patterns {
            for (b, right, right_matches) in &patterns {
                let expected = left_matches.iter().zip(right_matches).any(|(l, r)| *l && *r);
                assert_eq!(a.overlaps(left, *b, right), expected, "{a:?} {left} and {b:?} {right}");
            }
        }
    }
}
