//! Shared sans-I/O router data and message adaptation.
use crate::messages::payload::Payload;
use crate::messages::{
    message::Message,
    schema,
    types::{Error, Value},
};
use crate::serializers::helpers::to_message;
use std::collections::{BTreeMap, HashMap};

pub type Fields = BTreeMap<String, Value>;

pub struct RoutedMessage {
    pub message: Box<dyn Message>,
    pub recipient: i64,
}

impl RoutedMessage {
    pub(crate) fn new(recipient: i64, message: Box<dyn Message>) -> Self {
        Self { recipient, message }
    }
}

pub(crate) fn fields(message: &dyn Message) -> Result<(i64, Fields), Error> {
    let code = schema::WireValue::integer(&message.message_type()).ok_or_else(|| Error::new("invalid message type"))?;
    let spec = schema::schema(code).ok_or_else(|| Error::new("unknown message type"))?;
    let fields = spec
        .parse(&Value::List(message.marshal()?))
        .map_err(|e| Error::new(e.join("; ")))?;
    Ok((code, fields))
}

pub(crate) fn make(code: i64, fields: Fields) -> Result<Box<dyn Message>, Error> {
    let spec = schema::schema(code).ok_or_else(|| Error::new("unknown message type"))?;
    let Value::List(wire) = spec.marshal(&Value::Null, &fields) else {
        unreachable!()
    };
    to_message(wire)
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
                    // A prefix must end before the first wildcard component or glob.
                    pattern.is_empty()
                        || (uri.starts_with(pattern)
                            && !pattern.starts_with('.')
                            && !pattern.contains("..")
                            && !pattern.contains(['*', '?', '[', '\\']))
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
            _ => match (self.steps(pattern), policy.steps(other)) {
                (Some(a), Some(b)) => steps_overlap(&a, &b),
                // A malformed glob matches nothing.
                _ => false,
            },
        }
    }

    /// The characters a matching URI consists of, or None if no URI matches.
    fn steps(self, pattern: &str) -> Option<Vec<Step>> {
        let any_except = |excluded: &[char]| Atom::Class {
            ranges: excluded.iter().map(|c| (*c, *c)).collect(),
            negate: true,
        };
        let literals = |text: &str| text.chars().map(|c| Step::once(Atom::Literal(c))).collect::<Vec<_>>();
        match self {
            Self::Exact => Some(literals(pattern)),
            Self::Prefix => {
                let mut steps = literals(pattern);
                steps.push(Step::repeated(any_except(&[])));
                Some(steps)
            }
            Self::Wildcard if is_glob(pattern) => Some(
                glob(pattern)?
                    .into_iter()
                    .map(|atom| match atom {
                        Atom::Star => Step::repeated(Atom::Any),
                        atom => Step::once(atom),
                    })
                    .collect(),
            ),
            Self::Wildcard => {
                let mut steps = Vec::new();
                for (i, component) in pattern.split('.').enumerate() {
                    if i > 0 {
                        steps.push(Step::once(Atom::Literal('.')));
                    }
                    if component.is_empty() {
                        steps.push(Step::once(any_except(&['.'])));
                        steps.push(Step::repeated(any_except(&['.'])));
                    } else {
                        steps.extend(literals(component));
                    }
                }
                Some(steps)
            }
        }
    }
}

/// One character of a pattern, or any number of them if `repeat`.
struct Step {
    atom: Atom,
    repeat: bool,
}

impl Step {
    fn once(atom: Atom) -> Self {
        Self { atom, repeat: false }
    }

    fn repeated(atom: Atom) -> Self {
        Self { atom, repeat: true }
    }
}

/// Whether some text matches both patterns. Walks every reachable pair of positions, one row of
/// `b` for each position in `a`.
fn steps_overlap(a: &[Step], b: &[Step]) -> bool {
    let mut row = vec![false; b.len() + 1];
    row[0] = true;
    for step in a {
        let mut next = vec![false; b.len() + 1];
        for j in 0..=b.len() {
            if !row[j] {
                continue;
            }
            if step.repeat {
                next[j] = true;
            }
            let Some(other) = b.get(j) else { continue };
            if other.repeat {
                row[j + 1] = true;
            }
            if step.atom.intersects(&other.atom) {
                match (step.repeat, other.repeat) {
                    (false, false) => next[j + 1] = true,
                    (false, true) => next[j] = true,
                    (true, false) => row[j + 1] = true,
                    (true, true) => {}
                }
            }
        }
        if !next.contains(&true) {
            return false;
        }
        row = next;
    }
    // The rest of `b` must be able to match nothing.
    let rest = b.iter().rposition(|step| !step.repeat).map_or(0, |last| last + 1);
    row[rest..].contains(&true)
}

/// The IDs of the registrations or subscriptions that a session left, in order, and how many
/// sessions remain on each.
pub type LeftRoutes = Vec<(i64, usize)>;

#[derive(Debug)]
enum Atom {
    Star,
    Any,
    Literal(char),
    Class { ranges: Vec<(char, char)>, negate: bool },
}

impl Atom {
    fn matches(&self, c: char) -> bool {
        match self {
            Self::Star => false,
            Self::Any => c != '/',
            Self::Literal(v) => *v == c,
            Self::Class { ranges, negate } => ranges.iter().any(|(lo, hi)| *lo <= c && c <= *hi) != *negate,
        }
    }

    /// Whether some character matches both.
    fn intersects(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Literal(c), atom) | (atom, Self::Literal(c)) => atom.matches(*c),
            _ => {
                let other = other.ranges();
                self.ranges()
                    .iter()
                    .any(|(lo, hi)| other.iter().any(|(start, end)| lo <= end && start <= hi))
            }
        }
    }

    /// The code points that match, as inclusive ranges.
    fn ranges(&self) -> Vec<(u32, u32)> {
        let (ranges, negate) = match self {
            Self::Star => return Vec::new(),
            Self::Any => (&[('/', '/')][..], true),
            Self::Literal(c) => (&[(*c, *c)][..], false),
            Self::Class { ranges, negate } => (ranges.as_slice(), *negate),
        };
        let mut ranges: Vec<_> = ranges
            .iter()
            .map(|(lo, hi)| (*lo as u32, *hi as u32))
            .filter(|(lo, hi)| lo <= hi)
            .collect();
        if !negate {
            return ranges;
        }
        ranges.sort_unstable();
        let mut next = 0;
        let mut rest = Vec::new();
        for (lo, hi) in ranges {
            if next < lo {
                rest.push((next, lo - 1));
            }
            next = next.max(hi + 1);
        }
        if next <= char::MAX as u32 {
            rest.push((next, char::MAX as u32));
        }
        rest
    }
}

fn glob(pattern: &str) -> Option<Vec<Atom>> {
    let chars: Vec<_> = pattern.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();

    fn class_char(chars: &[char], i: &mut usize) -> Option<char> {
        let mut c = *chars.get(*i)?;
        *i += 1;

        if c == '\\' {
            c = *chars.get(*i)?;
            *i += 1;
        } else if c == '-' || c == ']' {
            return None;
        }

        Some(c)
    }

    while i < chars.len() {
        let c = chars[i];
        i += 1;
        out.push(match c {
            '*' => Atom::Star,
            '?' => Atom::Any,
            '\\' => {
                let c = *chars.get(i)?;
                i += 1;
                Atom::Literal(c)
            }
            '[' => {
                let negate = chars.get(i) == Some(&'^');

                if negate {
                    i += 1;
                }

                let mut ranges = Vec::new();

                loop {
                    let lo = class_char(&chars, &mut i)?;
                    let hi = if chars.get(i) == Some(&'-') {
                        i += 1;
                        class_char(&chars, &mut i)?
                    } else {
                        lo
                    };
                    ranges.push((lo, hi));

                    if chars.get(i) == Some(&']') {
                        i += 1;
                        break;
                    }
                }

                Atom::Class { ranges, negate }
            }
            _ => Atom::Literal(c),
        });
    }

    Some(out)
}

fn is_glob(pattern: &str) -> bool {
    pattern.contains(['*', '?', '[', '\\'])
}

/// Empty dot-components match one component. Legacy Go path globs are accepted too.
pub fn wildcard_match(pattern: &str, uri: &str) -> bool {
    if !is_glob(pattern) {
        let mut components = uri.split('.');
        return pattern.split('.').all(|part| {
            components
                .next()
                .is_some_and(|value| !value.is_empty() && (part.is_empty() || part == value))
        }) && components.next().is_none();
    }

    let Some(p) = glob(pattern) else { return false };
    let u: Vec<_> = uri.chars().collect();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);

    while j < u.len() {
        if i < p.len() && p[i].matches(u[j]) {
            i += 1;
            j += 1;
        } else if i < p.len() && matches!(p[i], Atom::Star) {
            star = Some(i);
            i += 1;
            retry = j;
        } else if let Some(s) = star {
            if u[retry] == '/' {
                return false;
            }

            retry += 1;
            j = retry;
            i = s + 1;
        } else {
            return false;
        }
    }

    while i < p.len() && matches!(p[i], Atom::Star) {
        i += 1;
    }

    i == p.len()
}

#[cfg(test)]
mod tests {
    use super::{
        MatchPolicy,
        MatchPolicy::{Exact, Prefix, Wildcard},
    };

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
            // Globs. `*` crosses dots but not slashes.
            ((Wildcard, "com.*.updates"), (Wildcard, "com.orders..updates"), true),
            ((Wildcard, "com.*"), (Prefix, "com/"), false),
            ((Wildcard, "a*b"), (Wildcard, "*a"), false),
            ((Wildcard, "a*"), (Wildcard, "*a"), true),
            ((Wildcard, "[a-c]"), (Wildcard, "[c-e]"), true),
            ((Wildcard, "[a-c]"), (Wildcard, "[d-e]"), false),
            ((Wildcard, "[^a]"), (Wildcard, "[a]"), false),
            ((Wildcard, "[^a]"), (Wildcard, "?"), true),
            ((Wildcard, "x["), (Prefix, ""), false),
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
        let uris = words("a./", 6);
        // The shortest URI two such patterns share has at most six characters.
        let patterns: Vec<_> = words("a.*?", 2)
            .into_iter()
            .flat_map(|p| [(Exact, p.clone()), (Prefix, p.clone()), (Wildcard, p)])
            .map(|(policy, p)| {
                let matches: Vec<_> = uris.iter().map(|uri| policy.matches(&p, uri)).collect();
                (policy, p, matches)
            })
            // The literals `*` and `?` are not in the URI alphabet.
            .filter(|(policy, p, _)| *policy == Wildcard || !p.contains(['*', '?']))
            .collect();
        for (a, left, left_matches) in &patterns {
            for (b, right, right_matches) in &patterns {
                let expected = left_matches.iter().zip(right_matches).any(|(l, r)| *l && *r);
                assert_eq!(a.overlaps(left, *b, right), expected, "{a:?} {left} and {b:?} {right}");
            }
        }
    }
}
