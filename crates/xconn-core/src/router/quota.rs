//! Daily and monthly limits on the traffic that users and realms are charged for.
use super::*;
use std::{
    collections::HashSet,
    sync::{MutexGuard, Weak},
    time::{SystemTime, UNIX_EPOCH},
};

/// The users and realms with an allowance of their own, each. Later ones share one.
const MAX_TRACKED: usize = 65_536;
/// Larger signaling messages are charged, so that nobody moves other data under those names.
const MAX_FREE_SIGNALING: usize = 16 * 1024;
const QUOTA_EXCEEDED: &str = "io.xconn.error.quota_exceeded";
const DAY: u64 = 24 * 60 * 60;

/// The bytes that a user or realm may transfer in each UTC day and month. None is unlimited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransferQuota {
    pub daily: Option<u64>,
    pub monthly: Option<u64>,
}

impl TransferQuota {
    fn is_unlimited(self) -> bool {
        self == Self::default()
    }
}

/// The quota that refused a transfer.
pub(super) struct Exceeded {
    scope: &'static str,
    period: &'static str,
    resets_at: u64,
}

impl Exceeded {
    /// The error for a CALL (48) or PUBLISH (16). `executed` is whether a procedure may have run.
    fn error(&self, message_type: i64, request_id: i64, executed: bool) -> ProtocolError {
        let Self {
            scope,
            period,
            resets_at,
        } = *self;
        let message = format!("the {period} transfer quota of this {scope} is used up");
        let kwargs = HashMap::from([
            ("scope".into(), Value::Str(scope.into())),
            ("period".into(), Value::Str(period.into())),
            ("resets_at".into(), Value::Int(resets_at as i64)),
            ("executed".into(), Value::Bool(executed)),
        ]);
        ProtocolError {
            message_type: Value::Int(message_type),
            request_id,
            options: HashMap::new(),
            uri: QUOTA_EXCEEDED.into(),
            payload: Payload::new(Some(vec![Value::Str(message)]), Some(kwargs)),
        }
    }
}

/// When the UTC month of `now` ends. Both are in seconds since 1970.
fn month_end(now: u64) -> u64 {
    let mut days = now / DAY;
    let mut year = 1970;
    let leap = |year: u64| year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let year_days = |year| if leap(year) { 366 } else { 365 };
    while days >= year_days(year) {
        days -= year_days(year);
        year += 1;
    }
    let february = if leap(year) { 29 } else { 28 };
    let mut end = now / DAY - days;
    let mut left = days;
    for length in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        end += length;
        if left < length {
            break;
        }
        left -= length;
    }
    end * DAY
}

#[derive(Clone, Copy, Default)]
struct Period {
    used: u64,
    /// When this period ends, in seconds since 1970.
    ends: u64,
}

/// What a user or realm has used of its quota.
#[derive(Default)]
struct Usage {
    daily: Period,
    monthly: Period,
}

impl Usage {
    /// Starts the periods that `now` is in. A clock that goes back does not restore an allowance.
    fn advance(&mut self, now: u64) {
        if now >= self.daily.ends {
            let ends = (now / DAY + 1) * DAY;
            self.daily = Period { used: 0, ends };
        }
        if now >= self.monthly.ends {
            let ends = month_end(now);
            self.monthly = Period { used: 0, ends };
        }
    }
}

struct Budget {
    scope: &'static str,
    quota: TransferQuota,
    usage: Mutex<Usage>,
}

impl Budget {
    fn new(scope: &'static str, quota: TransferQuota) -> Arc<Self> {
        Arc::new(Self {
            scope,
            quota,
            usage: Mutex::default(),
        })
    }

    /// Returns true once forgetting this budget gives nobody a new allowance.
    fn expired(self: &Arc<Self>, now: u64) -> bool {
        let usage = self.usage.lock().unwrap();
        let over = |limit: Option<u64>, period: Period| limit.is_none() || period.used == 0 || now >= period.ends;
        Arc::strong_count(self) == 1 && over(self.quota.daily, usage.daily) && over(self.quota.monthly, usage.monthly)
    }
}

/// Charges `size` bytes to every budget, or none. With `partial`, it charges and returns what fits.
fn claim(budgets: [Option<&Budget>; 2], size: u64, partial: bool, now: u64) -> Result<u64, Exceeded> {
    let mut granted = size;
    let mut exceeded: Option<Exceeded> = None;
    // Every claim locks the user before the realm.
    let mut locked: [Option<MutexGuard<Usage>>; 2] = budgets.map(|budget| Some(budget?.usage.lock().unwrap()));
    for (budget, usage) in budgets.iter().zip(&mut locked) {
        let (Some(budget), Some(usage)) = (budget, usage) else {
            continue;
        };
        usage.advance(now);
        for (name, limit, period) in [
            ("daily", budget.quota.daily, usage.daily),
            ("monthly", budget.quota.monthly, usage.monthly),
        ] {
            let left = limit.map_or(u64::MAX, |limit| limit.saturating_sub(period.used));
            if left >= size {
                continue;
            }
            granted = granted.min(left);
            // Report the quota that resets last, because retrying before that fails again.
            if exceeded.as_ref().is_none_or(|other| period.ends > other.resets_at) {
                exceeded = Some(Exceeded {
                    scope: budget.scope,
                    period: name,
                    resets_at: period.ends,
                });
            }
        }
    }
    if let Some(exceeded) = exceeded
        && (!partial || granted == 0)
    {
        return Err(exceeded);
    }
    for usage in locked.iter_mut().flatten() {
        usage.daily.used = usage.daily.used.saturating_add(granted);
        usage.monthly.used = usage.monthly.used.saturating_add(granted);
    }
    Ok(granted)
}

fn unix_time() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_secs())
}

/// The budgets of all users or all realms.
struct Budgets<K> {
    scope: &'static str,
    quota: TransferQuota,
    tracked: Mutex<Tracked<K>>,
    /// Shared by everyone who came when too many were tracked.
    others: Arc<Budget>,
}

struct Tracked<K> {
    budgets: HashMap<K, Arc<Budget>>,
    /// When to look for expired budgets again.
    next_sweep: u64,
}

impl<K: Eq + std::hash::Hash> Budgets<K> {
    /// Returns None if the quota is unlimited.
    fn new(scope: &'static str, quota: TransferQuota) -> Option<Self> {
        (!quota.is_unlimited()).then(|| Self {
            scope,
            quota,
            tracked: Mutex::new(Tracked {
                budgets: HashMap::new(),
                next_sweep: 0,
            }),
            others: Budget::new(scope, quota),
        })
    }

    fn get(&self, key: K, now: u64) -> Arc<Budget> {
        let mut tracked = self.tracked.lock().unwrap();
        if let Some(budget) = tracked.budgets.get(&key) {
            return budget.clone();
        }
        if tracked.budgets.len() >= MAX_TRACKED && now >= tracked.next_sweep {
            tracked.next_sweep = now + 60;
            tracked.budgets.retain(|_, budget| !budget.expired(now));
        }
        // Nobody may leave the shared budget for a new one while its usage still counts.
        if tracked.budgets.len() >= MAX_TRACKED || !self.others.expired(now) {
            return self.others.clone();
        }
        let budget = Budget::new(self.scope, self.quota);
        tracked.budgets.insert(key, budget.clone());
        budget
    }
}

/// The transfer quotas of a router and its clones.
pub(super) struct Quotas {
    users: Option<Budgets<TrafficUser>>,
    realms: Option<Budgets<String>>,
}

impl Quotas {
    pub(super) fn new(user: TransferQuota, realm: TransferQuota) -> Result<Self, Error> {
        if [user.daily, user.monthly, realm.daily, realm.monthly].contains(&Some(0)) {
            return Err(Error::new("transfer quotas must be positive"));
        }
        Ok(Self {
            users: Budgets::new("user", user),
            realms: Budgets::new("realm", realm),
        })
    }

    /// Returns None for a session without a quota.
    pub(super) fn join(&self, details: &SessionDetails, realm: &Arc<RwLock<Realm>>) -> Option<Box<SessionQuota>> {
        // Operators must still reach the router when a quota is used up.
        if details.realm == crate::management::REALM {
            return None;
        }
        let now = unix_time();
        let user = self
            .users
            .as_ref()
            .map(|users| users.get(TrafficUser::of(details), now));
        let shared = self.realms.as_ref().map(|all| all.get(details.realm.clone(), now));
        (user.is_some() || shared.is_some()).then(|| {
            Box::new(SessionQuota {
                budgets: [user, shared],
                session: details.id,
                realm: Arc::downgrade(realm),
                ended: Mutex::default(),
            })
        })
    }
}

/// The quotas that the traffic of one session counts against.
pub(super) struct SessionQuota {
    budgets: [Option<Arc<Budget>>; 2],
    session: i64,
    realm: Weak<RwLock<Realm>>,
    /// Calls that were ended by a quota but still get a final reply, which must not be sent.
    ended: Mutex<HashSet<i64>>,
}

/// What to do with an encoded message for the client.
pub(super) enum Sending {
    Send,
    Drop,
    Replace(ProtocolError),
}

impl SessionQuota {
    /// Charge a whole message.
    pub(super) fn claim(&self, kind: traffic::Kind, size: usize) -> Result<(), Exceeded> {
        let free = match kind {
            traffic::Kind::Charged => false,
            traffic::Kind::Signaling => size <= MAX_FREE_SIGNALING,
            traffic::Kind::Backend | traffic::Kind::Control => true,
        };
        if free {
            return Ok(());
        }
        let budgets = self.budgets.each_ref().map(|budget| budget.as_deref());
        claim(budgets, size as u64, false, unix_time()).map(|_| ())
    }

    /// Charge part of a byte stream. Returns how many bytes may pass, which is less than `size`
    /// once a quota is used up.
    #[cfg(feature = "rpc-streams")]
    pub(super) fn claim_stream(&self, size: usize) -> usize {
        let budgets = self.budgets.each_ref().map(|budget| budget.as_deref());
        claim(budgets, size as u64, true, unix_time()).map_or(0, |granted| granted as usize)
    }

    /// Charge a message for the client. `reply` is the request ID if it answers a call, and whether
    /// it is the last answer.
    pub(super) fn sending(&self, kind: traffic::Kind, reply: Option<(i64, bool)>, size: usize) -> Sending {
        if let Some((request, last)) = reply {
            let mut ended = self.ended.lock().unwrap();
            if if last {
                ended.remove(&request)
            } else {
                ended.contains(&request)
            } {
                return Sending::Drop;
            }
        }
        let Err(exceeded) = self.claim(kind, size) else {
            return Sending::Send;
        };
        let Some((request, last)) = reply else {
            return Sending::Drop;
        };
        if !last {
            self.end_call(request);
        }
        Sending::Replace(exceeded.error(48, request, true))
    }

    /// Cancels a call that the client has already been told about.
    fn end_call(&self, request_id: i64) {
        self.ended.lock().unwrap().insert(request_id);
        if let Some(realm) = self.realm.upgrade() {
            let cancel = Cancel {
                request_id,
                options: HashMap::from([("mode".into(), Value::Str("killnowait".into()))]),
            };
            let mut realm = realm.write().unwrap();
            // Otherwise its final reply is queued already.
            if realm.dealer.has_call(self.session, request_id) || realm.probes.is_open((self.session, request_id)) {
                let _ = realm.dispatch(self.session, Box::new(cancel), false);
            }
        }
    }
}

/// Tells the client that `message` was refused, unless it is a publication without an acknowledgement.
pub(super) fn refuse(
    realm: &RwLock<Realm>,
    id: i64,
    attachment: &Arc<()>,
    message: &dyn Message,
    exceeded: Exceeded,
) -> Result<(), Error> {
    let any = message.as_any();
    let shared = realm.read().unwrap();
    shared.check_attachment(id, attachment)?;
    let queue = |realm: &Realm, error| realm.queue(id, Outgoing::Refusal(Box::new(error)), true);
    if let Some(publish) = any.downcast_ref::<Publish>()
        && publish.options.get("acknowledge") == Some(&Value::Bool(true))
    {
        return queue(&shared, exceeded.error(16, publish.request_id, false));
    }
    let Some(call) = any.downcast_ref::<Call>() else {
        return Ok(());
    };
    match shared.dealer.refuse_call(id, call) {
        Some(false) => return queue(&shared, exceeded.error(48, call.request_id, false)),
        Some(true) => drop(shared),
        None => {
            if call.procedure.starts_with(traffic::SIGNALING) {
                shared.signaling_ignored(id);
            }
            return Ok(());
        }
    }
    let mut realm = realm.write().unwrap();
    realm.check_attachment(id, attachment)?;
    // If the call has ended meanwhile, its final reply is queued already.
    if let Some(interrupt) = realm.dealer.abandon_call(id, call.request_id)? {
        let error = exceeded.error(48, call.request_id, true);
        realm.call_ended(id, &error);
        realm.routed(vec![interrupt]);
        queue(&realm, error)?;
    }
    Ok(())
}

/// The request ID of a RESULT or ERROR for a call, and whether the call ends with it.
pub(super) fn reply(message: &dyn Message) -> Option<(i64, bool)> {
    let any = message.as_any();
    if let Some(result) = any.downcast_ref::<Result_>() {
        let progress = result.details.get("progress") == Some(&Value::Bool(true));
        return Some((result.request_id, !progress));
    }
    let error = any.downcast_ref::<ProtocolError>()?;
    (error.message_type == Value::Int(48)).then_some((error.request_id, true))
}

#[cfg(test)]
#[path = "../../tests/internal/quota.rs"]
mod tests;
