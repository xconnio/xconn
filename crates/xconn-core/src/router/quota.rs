//! Daily and monthly limits on the traffic that users and realms are charged for.
use super::{quota_store::Saver, *};
use std::{
    collections::HashSet,
    sync::Weak,
    time::{SystemTime, UNIX_EPOCH},
};

/// The users and realms with an allowance of their own, each. Later ones share one.
const MAX_TRACKED: usize = 65_536;
/// Larger signaling messages are charged, so that nobody moves other data under those names.
const MAX_FREE_SIGNALING: usize = 16 * 1024;
const QUOTA_EXCEEDED: &str = "io.xconn.error.quota_exceeded";
const QUOTA_UNAVAILABLE: &str = "io.xconn.error.quota_unavailable";
/// The most that may be used without being saved while the store fails, or a tenth of the quota.
const MAX_UNSAVED: u64 = 64 * 1024 * 1024;
const DAY: u64 = 24 * 60 * 60;

/// The bytes that a user or realm may transfer in each UTC day and month. None is unlimited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransferQuota {
    pub daily: Option<u64>,
    pub monthly: Option<u64>,
}

/// Why a transfer was refused.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Refused {
    Exceeded {
        scope: &'static str,
        period: &'static str,
        resets_at: u64,
    },
    /// Usage cannot be saved.
    Unavailable,
}

impl Refused {
    /// The error for a CALL (48) or PUBLISH (16). `executed` is whether a procedure may have run.
    fn error(&self, message_type: i64, request_id: i64, executed: bool) -> ProtocolError {
        let mut kwargs = HashMap::from([("executed".into(), Value::Bool(executed))]);
        let (uri, message) = match *self {
            Self::Exceeded {
                scope,
                period,
                resets_at,
            } => {
                kwargs.extend([
                    ("scope".into(), Value::Str(scope.into())),
                    ("period".into(), Value::Str(period.into())),
                    ("resets_at".into(), Value::Int(resets_at as i64)),
                ]);
                let message = format!("the {period} transfer quota of this {scope} is used up");
                (QUOTA_EXCEEDED, message)
            }
            Self::Unavailable => (QUOTA_UNAVAILABLE, "the router cannot save transfer quotas".into()),
        };
        ProtocolError {
            message_type: Value::Int(message_type),
            request_id,
            options: HashMap::new(),
            uri: uri.into(),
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

/// What a user or realm has used of its quotas.
#[derive(Default)]
struct Usage {
    daily: QuotaUsage,
    monthly: QuotaUsage,
    /// Counts changes, to notice one while an earlier one is saved.
    changes: u64,
    /// Bytes that were used since the last save.
    unsaved: u64,
    /// Whether the saver knows about the changes.
    queued: bool,
}

impl Usage {
    /// Starts the periods that `now` is in. A clock that goes back does not restore an allowance.
    fn advance(&mut self, now: u64) {
        let start = |usage: &mut QuotaUsage, resets_at| {
            *usage = QuotaUsage {
                resets_at,
                override_limit: usage.override_limit,
                ..Default::default()
            }
        };
        if now >= self.daily.resets_at {
            start(&mut self.daily, (now / DAY + 1) * DAY);
        }
        if now >= self.monthly.resets_at {
            start(&mut self.monthly, month_end(now));
        }
    }
}

pub(super) struct Budget {
    subject: QuotaSubject,
    quota: TransferQuota,
    usage: Mutex<Usage>,
    saver: Arc<Saver>,
}

impl Budget {
    fn new(subject: QuotaSubject, quota: TransferQuota, saver: Arc<Saver>) -> Arc<Self> {
        Arc::new(Self {
            subject,
            quota,
            usage: Mutex::default(),
            saver,
        })
    }

    fn scope(&self) -> &'static str {
        match self.subject {
            QuotaSubject::User(_) | QuotaSubject::OtherUsers => "user",
            QuotaSubject::Realm(_) | QuotaSubject::OtherRealms => "realm",
        }
    }

    pub(super) fn limit(&self, period: QuotaPeriod, usage: &QuotaUsage) -> Option<u64> {
        let quota = match period {
            QuotaPeriod::Daily => self.quota.daily,
            QuotaPeriod::Monthly => self.quota.monthly,
        };
        let limit = usage.override_limit.or(quota)?;
        Some(limit.saturating_add(usage.extension))
    }

    fn limits(&self, usage: &Usage) -> TransferQuota {
        TransferQuota {
            daily: self.limit(QuotaPeriod::Daily, &usage.daily),
            monthly: self.limit(QuotaPeriod::Monthly, &usage.monthly),
        }
    }

    /// Call this after changing `usage`, with the bytes that were charged.
    fn changed(self: &Arc<Self>, usage: &mut Usage, bytes: u64) {
        if !self.saver.has_store() {
            return;
        }
        usage.changes += 1;
        if !usage.queued {
            usage.queued = true;
            self.saver.add(self);
        }
        let half = max_unsaved(self.limits(usage)) / 2;
        let before = usage.unsaved;
        usage.unsaved = before.saturating_add(bytes);
        if before < half && usage.unsaved >= half {
            self.saver.hurry();
        }
    }

    /// Returns what to save, and a mark for `saved`.
    pub(super) fn record(&self) -> (QuotaRecord, (u64, u64)) {
        let mut usage = self.usage.lock().unwrap();
        usage.advance(unix_time());
        let record = QuotaRecord {
            subject: self.subject.clone(),
            daily: usage.daily,
            monthly: usage.monthly,
        };
        (record, (usage.changes, usage.unsaved))
    }

    pub(super) fn saved(self: &Arc<Self>, (changes, bytes): (u64, u64)) {
        let mut usage = self.usage.lock().unwrap();
        usage.unsaved -= bytes;
        usage.queued = usage.changes != changes;
        if usage.queued {
            self.saver.add(self);
        }
    }

    pub(super) fn update(
        self: &Arc<Self>,
        period: QuotaPeriod,
        change: impl FnOnce(&mut QuotaUsage) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut usage = self.usage.lock().unwrap();
        usage.advance(unix_time());
        change(match period {
            QuotaPeriod::Daily => &mut usage.daily,
            QuotaPeriod::Monthly => &mut usage.monthly,
        })?;
        self.changed(&mut usage, 0);
        Ok(())
    }

    pub(super) fn status(&self) -> QuotaStatus {
        let mut usage = self.usage.lock().unwrap();
        usage.advance(unix_time());
        QuotaStatus {
            limit: self.limits(&usage),
            daily: usage.daily,
            monthly: usage.monthly,
        }
    }

    /// Returns true if no session uses this budget and nothing that was used of it counts any more.
    fn unused(self: &Arc<Self>, now: u64) -> bool {
        let usage = self.usage.lock().unwrap();
        let limits = self.limits(&usage);
        let over = |limit: Option<u64>, usage: QuotaUsage| limit.is_none() || usage.used == 0 || now >= usage.resets_at;
        Arc::strong_count(self) == 1 && over(limits.daily, usage.daily) && over(limits.monthly, usage.monthly)
    }

    /// Returns true once this budget can be forgotten, with no usage or change left to keep.
    fn expired(self: &Arc<Self>, now: u64) -> bool {
        let usage = self.usage.lock().unwrap();
        let unchanged =
            |usage: QuotaUsage| usage.override_limit.is_none() && (usage.extension == 0 || now >= usage.resets_at);
        let forgettable = !usage.queued && unchanged(usage.daily) && unchanged(usage.monthly);
        drop(usage);
        forgettable && self.unused(now)
    }
}

/// What may be used without being saved, or `u64::MAX` without a quota.
fn max_unsaved(limits: TransferQuota) -> u64 {
    let limit = [limits.daily, limits.monthly].into_iter().flatten().min();
    limit.map_or(u64::MAX, |limit| (limit / 10).min(MAX_UNSAVED))
}

/// Charges `size` bytes to both budgets, or none. With `partial`, it charges and returns what fits.
fn claim(budgets: [&Arc<Budget>; 2], size: u64, partial: bool, now: u64) -> Result<u64, Refused> {
    let mut granted = size;
    let mut refused: Option<Refused> = None;
    // Every claim locks the user before the realm.
    let mut locked = budgets.map(|budget| budget.usage.lock().unwrap());
    for (budget, usage) in budgets.iter().zip(&mut locked) {
        usage.advance(now);
        let limits = budget.limits(usage);
        for (period, limit, used) in [
            ("daily", limits.daily, usage.daily),
            ("monthly", limits.monthly, usage.monthly),
        ] {
            let left = limit.map_or(u64::MAX, |limit| limit.saturating_sub(used.used));
            if left >= size {
                continue;
            }
            granted = granted.min(left);
            // Report the quota that resets last, because retrying before that fails again.
            if !matches!(refused, Some(Refused::Exceeded { resets_at, .. }) if resets_at >= used.resets_at) {
                refused = Some(Refused::Exceeded {
                    scope: budget.scope(),
                    period,
                    resets_at: used.resets_at,
                });
            }
        }
        if budget.saver.failing.load(Ordering::Relaxed) {
            let left = max_unsaved(limits).saturating_sub(usage.unsaved);
            if left < size {
                granted = granted.min(left);
                refused.get_or_insert(Refused::Unavailable);
            }
        }
    }
    if let Some(refused) = refused
        && (!partial || granted == 0)
    {
        return Err(refused);
    }
    if granted > 0 {
        for (budget, usage) in budgets.iter().zip(&mut locked) {
            usage.daily.used = usage.daily.used.saturating_add(granted);
            usage.monthly.used = usage.monthly.used.saturating_add(granted);
            budget.changed(usage, granted);
        }
    }
    Ok(granted)
}

pub(super) fn unix_time() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_secs())
}

/// The budgets of all users or all realms.
struct Budgets {
    quota: TransferQuota,
    saver: Arc<Saver>,
    tracked: Mutex<Tracked>,
    /// Shared by everyone who came when too many were tracked.
    others: Arc<Budget>,
}

#[derive(Default)]
struct Tracked {
    budgets: HashMap<QuotaSubject, Arc<Budget>>,
    /// When to look for expired budgets again.
    next_sweep: u64,
}

impl Budgets {
    fn new(others: QuotaSubject, quota: TransferQuota, saver: &Arc<Saver>) -> Self {
        Self {
            quota,
            saver: saver.clone(),
            tracked: Mutex::default(),
            others: Budget::new(others, quota, saver.clone()),
        }
    }

    fn find(&self, subject: &QuotaSubject) -> Option<Arc<Budget>> {
        if *subject == self.others.subject {
            return Some(self.others.clone());
        }
        self.tracked.lock().unwrap().budgets.get(subject).cloned()
    }

    fn get(&self, subject: QuotaSubject, now: u64) -> Arc<Budget> {
        let mut tracked = self.tracked.lock().unwrap();
        if let Some(budget) = tracked.budgets.get(&subject) {
            return budget.clone();
        }
        if tracked.budgets.len() >= MAX_TRACKED && now >= tracked.next_sweep {
            tracked.next_sweep = now + 60;
            tracked.budgets.retain(|_, budget| !budget.expired(now));
        }
        // Nobody may leave the shared budget for a new one while its usage still counts.
        if tracked.budgets.len() >= MAX_TRACKED || !self.others.unused(now) {
            return self.others.clone();
        }
        let budget = Budget::new(subject.clone(), self.quota, self.saver.clone());
        tracked.budgets.insert(subject, budget.clone());
        budget
    }

    /// Continue with a saved record, unless it no longer matters.
    fn restore(&self, record: QuotaRecord, now: u64) {
        let shared = record.subject == self.others.subject;
        let budget = match shared {
            true => self.others.clone(),
            false => Budget::new(record.subject.clone(), self.quota, self.saver.clone()),
        };
        {
            let mut usage = budget.usage.lock().unwrap();
            (usage.daily, usage.monthly) = (record.daily, record.monthly);
        }
        // An operator may still limit a period that has no limit now.
        let current = |usage: QuotaUsage| usage.used > 0 && now < usage.resets_at;
        let current = current(record.daily) || current(record.monthly);
        let budgets = &mut self.tracked.lock().unwrap().budgets;
        if !shared && (!budget.expired(now) || current && budgets.len() < MAX_TRACKED) {
            budgets.insert(record.subject, budget);
        }
    }
}

/// The transfer quotas of a router and its clones.
pub(super) struct Quotas {
    users: Budgets,
    realms: Budgets,
    pub(super) saver: Arc<Saver>,
}

impl Drop for Quotas {
    fn drop(&mut self) {
        self.saver.stop();
    }
}

impl Quotas {
    pub(super) fn new(user: TransferQuota, realm: TransferQuota) -> Result<Self, Error> {
        if [user.daily, user.monthly, realm.daily, realm.monthly].contains(&Some(0)) {
            return Err(Error::new("transfer quotas must be positive"));
        }
        let saver = Arc::default();
        Ok(Self {
            users: Budgets::new(QuotaSubject::OtherUsers, user, &saver),
            realms: Budgets::new(QuotaSubject::OtherRealms, realm, &saver),
            saver,
        })
    }

    fn budgets(&self, subject: &QuotaSubject) -> &Budgets {
        match subject {
            QuotaSubject::User(_) | QuotaSubject::OtherUsers => &self.users,
            QuotaSubject::Realm(_) | QuotaSubject::OtherRealms => &self.realms,
        }
    }

    pub(super) fn find(&self, subject: &QuotaSubject) -> Option<Arc<Budget>> {
        self.budgets(subject).find(subject)
    }

    /// The budget to change for `subject`, which may not have used the router yet.
    pub(super) fn budget(&self, subject: &QuotaSubject) -> Result<Arc<Budget>, Error> {
        if let Some(budget) = self.find(subject) {
            return Ok(budget);
        }
        let budget = self.budgets(subject).get(subject.clone(), unix_time());
        if budget.subject != *subject {
            return Err(Error::new("too many users or realms have a transfer quota"));
        }
        Ok(budget)
    }

    pub(super) fn restore(&self, records: Vec<QuotaRecord>) {
        let now = unix_time();
        for record in records {
            self.budgets(&record.subject).restore(record, now);
        }
    }

    /// Returns None for a session without a quota.
    pub(super) fn join(&self, details: &SessionDetails, realm: &Arc<RwLock<Realm>>) -> Option<Box<SessionQuota>> {
        // Operators must still reach the router when a quota is used up.
        if details.realm == crate::management::REALM {
            return None;
        }
        let now = unix_time();
        let user = QuotaSubject::User(TrafficUser::of(details));
        let shared = QuotaSubject::Realm(details.realm.clone());
        Some(Box::new(SessionQuota {
            budgets: [self.users.get(user, now), self.realms.get(shared, now)],
            session: details.id,
            realm: Arc::downgrade(realm),
            ended: Mutex::default(),
        }))
    }
}

/// The quotas that the traffic of one session counts against.
pub(super) struct SessionQuota {
    budgets: [Arc<Budget>; 2],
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
    pub(super) fn claim(&self, kind: traffic::Kind, size: usize) -> Result<(), Refused> {
        let free = match kind {
            traffic::Kind::Charged => false,
            traffic::Kind::Signaling => size <= MAX_FREE_SIGNALING,
            traffic::Kind::Backend | traffic::Kind::Control => true,
        };
        if free {
            return Ok(());
        }
        claim(self.budgets.each_ref(), size as u64, false, unix_time()).map(|_| ())
    }

    /// Charge part of a byte stream. Returns how many bytes may pass, which is less than `size`
    /// once a quota is used up.
    #[cfg(feature = "rpc-streams")]
    pub(super) fn claim_stream(&self, size: usize) -> usize {
        claim(self.budgets.each_ref(), size as u64, true, unix_time()).map_or(0, |granted| granted as usize)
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
        let Err(refused) = self.claim(kind, size) else {
            return Sending::Send;
        };
        let Some((request, last)) = reply else {
            return Sending::Drop;
        };
        if !last {
            self.end_call(request);
        }
        Sending::Replace(refused.error(48, request, true))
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
    refused: Refused,
) -> Result<(), Error> {
    let any = message.as_any();
    let shared = realm.read().unwrap();
    shared.check_attachment(id, attachment)?;
    let queue = |realm: &Realm, error| realm.queue(id, Outgoing::Refusal(Box::new(error)), true);
    if let Some(publish) = any.downcast_ref::<Publish>()
        && publish.options.get("acknowledge") == Some(&Value::Bool(true))
    {
        return queue(&shared, refused.error(16, publish.request_id, false));
    }
    let Some(call) = any.downcast_ref::<Call>() else {
        return Ok(());
    };
    match shared.dealer.refuse_call(id, call) {
        Some(false) => return queue(&shared, refused.error(48, call.request_id, false)),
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
        let error = refused.error(48, call.request_id, true);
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
