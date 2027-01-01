//! Keeps the usage of transfer quotas across restarts, and applies an operator's changes to them.
use super::{
    quota::{Budget, Quotas},
    *,
};
use std::sync::{OnceLock, Weak, atomic::AtomicBool};
use tokio::sync::Notify;

/// How long usage may wait to be saved.
const SAVE_INTERVAL: Duration = Duration::from_secs(1);
/// A store that takes longer than this for one batch counts as failed.
const SAVE_TIMEOUT: Duration = Duration::from_secs(5);
/// The most users and realms in one batch.
const SAVE_BATCH: usize = 8192;

/// Whom a transfer quota applies to.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum QuotaSubject {
    User(TrafficUser),
    Realm(String),
    /// Everyone who shares one quota because too many users had one already.
    OtherUsers,
    /// Like `OtherUsers`, for realms.
    OtherRealms,
}

/// A quota starts over at midnight UTC, each day or on the first day of each month.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaPeriod {
    Daily,
    Monthly,
}

/// What was used of a quota in the current day or month, and how an operator changed it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QuotaUsage {
    pub used: u64,
    /// When the day or month ends, in seconds since 1970. `used` and `extension` are then cleared.
    pub resets_at: u64,
    /// Bytes added to the quota.
    pub extension: u64,
    /// Replaces the router's quota until it is cleared.
    pub override_limit: Option<u64>,
}

/// What a [`QuotaStore`] keeps for a user or realm.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuotaRecord {
    pub subject: QuotaSubject,
    pub daily: QuotaUsage,
    pub monthly: QuotaUsage,
}

/// The state of a user's or realm's quotas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuotaStatus {
    /// What may be used in total, with overrides and extensions. None is unlimited.
    pub limit: TransferQuota,
    pub daily: QuotaUsage,
    pub monthly: QuotaUsage,
}

/// Keeps quota usage across restarts. Only one router may use a store at a time.
#[async_trait::async_trait]
pub trait QuotaStore: Send + Sync {
    async fn load(&self) -> Result<Vec<QuotaRecord>, Error>;
    /// Replace these records. Either all of them are durable when this returns, or it fails.
    async fn save(&self, records: &[QuotaRecord]) -> Result<(), Error>;
}

/// An operator's change to one period of a quota.
#[derive(Clone, Copy)]
enum Change {
    Extend(u64),
    Reset,
    Override(Option<u64>),
}

impl Change {
    fn apply(self, usage: &mut QuotaUsage) -> Result<(), Error> {
        match self {
            Change::Extend(bytes) => {
                let extension = usage.extension.checked_add(bytes);
                usage.extension = extension.ok_or_else(|| Error::new("the quota extension is too large"))?;
            }
            Change::Reset => usage.used = 0,
            Change::Override(limit) => usage.override_limit = limit,
        }
        Ok(())
    }
}

/// What has to be saved.
#[derive(Default)]
pub(super) struct Saver {
    store: OnceLock<Arc<dyn QuotaStore>>,
    changed: Mutex<Vec<Weak<Budget>>>,
    /// Notified when something has to be saved.
    started: Notify,
    /// Notified when that should not wait.
    urgent: Notify,
    /// Whether the last attempt to save failed.
    pub(super) failing: AtomicBool,
    saving: tokio::sync::Mutex<()>,
    task: OnceLock<tokio::task::AbortHandle>,
}

impl Saver {
    pub(super) fn has_store(&self) -> bool {
        self.store.get().is_some()
    }

    pub(super) fn add(&self, budget: &Arc<Budget>) {
        self.changed.lock().unwrap().push(Arc::downgrade(budget));
        self.started.notify_one();
    }

    pub(super) fn hurry(&self) {
        self.urgent.notify_one();
    }

    pub(super) fn stop(&self) {
        if let Some(task) = self.task.get() {
            task.abort();
        }
    }

    async fn write(&self, records: &[QuotaRecord]) -> Result<(), Error> {
        let Some(store) = self.store.get() else {
            return Ok(());
        };
        tokio::time::timeout(SAVE_TIMEOUT, store.save(records))
            .await
            .unwrap_or_else(|_| Err(Error::new("saving took too long")))
    }

    async fn save(&self) -> Result<(), Error> {
        let _saving = self.saving.lock().await;
        // Entries stay in the list until they are saved, and new ones come after them.
        let changed = self.changed.lock().unwrap().clone();
        for batch in changed.chunks(SAVE_BATCH) {
            let budgets: Vec<_> = batch.iter().filter_map(Weak::upgrade).collect();
            let (records, marks): (Vec<_>, Vec<_>) = budgets.iter().map(|budget| budget.record()).unzip();
            let result = self.write(&records).await;
            let failed = self.failing.swap(result.is_err(), Ordering::Relaxed);
            match &result {
                Err(error) if !failed => tracing::warn!("could not save transfer quotas: {error}"),
                Ok(()) if failed => tracing::info!("transfer quotas are saved again"),
                _ => {}
            }
            result?;
            self.changed.lock().unwrap().drain(..batch.len());
            for (budget, mark) in budgets.iter().zip(marks) {
                budget.saved(mark);
            }
        }
        Ok(())
    }

    async fn run(self: Arc<Self>) {
        loop {
            self.started.notified().await;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(SAVE_INTERVAL) => {}
                    _ = self.urgent.notified() => {}
                }
                if self.save().await.is_ok() {
                    break;
                }
                // Claims that are refused meanwhile must not cause more attempts.
                tokio::time::sleep(SAVE_INTERVAL).await;
            }
        }
    }
}

impl Quotas {
    async fn change(&self, subject: &QuotaSubject, period: QuotaPeriod, change: Change) -> Result<(), Error> {
        let budget = self.budget(subject)?;
        let _saving = self.saver.saving.lock().await;
        let (mut record, _) = budget.record();
        let usage = match period {
            QuotaPeriod::Daily => &mut record.daily,
            QuotaPeriod::Monthly => &mut record.monthly,
        };
        if matches!(change, Change::Extend(_)) && budget.limit(period, usage).is_none() {
            return Err(Error::new("there is no transfer quota to extend"));
        }
        change.apply(usage)?;
        let resets_at = usage.resets_at;
        if let Err(error) = self.saver.write(&[record]).await {
            // The store may have written it after all, so save the current state again.
            budget.update(period, |_| Ok(()))?;
            return Err(error);
        }
        budget.update(period, |usage| {
            // An extension or reset was meant for the day or month that it was saved for.
            if matches!(change, Change::Override(_)) || usage.resets_at == resets_at {
                change.apply(usage)
            } else {
                Ok(())
            }
        })
    }
}

impl Router {
    fn quotas(&self) -> Result<&Arc<Quotas>, Error> {
        let quotas = self.quotas.as_ref();
        quotas.ok_or_else(|| Error::new("transfer quotas are not enabled"))
    }

    /// Keep the usage of [transfer quotas](Self::with_transfer_quotas) in `store`, and continue with
    /// what it holds. Call this before clients join. Usage is saved about once a second, and by
    /// [`save_quotas`](Self::save_quotas). While that fails, charged traffic is refused once too much
    /// of it is unsaved.
    pub async fn with_quota_store(self, store: Arc<dyn QuotaStore>) -> Result<Self, Error> {
        let quotas = self.quotas()?;
        let records = store.load().await?;
        if quotas.saver.store.set(store).is_err() {
            return Err(Error::new("transfer quotas have a store already"));
        }
        quotas.restore(records);
        let task = tokio::spawn(quotas.saver.clone().run());
        let _ = quotas.saver.task.set(task.abort_handle());
        Ok(self)
    }

    /// Save the usage of transfer quotas now. Call this before the program exits.
    pub async fn save_quotas(&self) -> Result<(), Error> {
        self.quotas()?.saver.save().await
    }

    /// The quotas of a user or realm, or None if it has not used the router.
    pub fn quota(&self, subject: &QuotaSubject) -> Option<QuotaStatus> {
        Some(self.quotas.as_ref()?.find(subject)?.status())
    }

    /// Add `bytes` to a quota for the current day or month. Like every change to a quota, this applies
    /// to joined sessions at once. It is saved first, and has no effect if that fails.
    pub async fn extend_quota(&self, subject: &QuotaSubject, period: QuotaPeriod, bytes: u64) -> Result<(), Error> {
        if bytes == 0 {
            return Err(Error::new("a quota extension must be positive"));
        }
        self.quotas()?.change(subject, period, Change::Extend(bytes)).await
    }

    /// Clear what was used in the current day or month. An extension stays, and so does what
    /// [`traffic`](Self::traffic) counted.
    pub async fn reset_quota(&self, subject: &QuotaSubject, period: QuotaPeriod) -> Result<(), Error> {
        self.quotas()?.change(subject, period, Change::Reset).await
    }

    /// Replace the router's quota for one user or realm, or go back to it with None.
    pub async fn override_quota(
        &self,
        subject: &QuotaSubject,
        period: QuotaPeriod,
        limit: Option<u64>,
    ) -> Result<(), Error> {
        if limit == Some(0) {
            return Err(Error::new("transfer quotas must be positive"));
        }
        self.quotas()?.change(subject, period, Change::Override(limit)).await
    }
}
