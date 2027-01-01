use super::*;

/// 2024-02-29 23:59:50 UTC.
const LEAP_DAY: u64 = 1_709_251_190;

fn budget(daily: Option<u64>, monthly: Option<u64>) -> Arc<Budget> {
    Budget::new(
        QuotaSubject::OtherUsers,
        TransferQuota { daily, monthly },
        Arc::default(),
    )
}

fn account(user: usize) -> QuotaSubject {
    QuotaSubject::User(TrafficUser::Account(user.to_string()))
}

fn used(budget: &Budget) -> (u64, u64) {
    let usage = budget.usage.lock().unwrap();
    (usage.daily.used, usage.monthly.used)
}

#[test]
fn months_end_at_midnight_utc() {
    for (now, end) in [
        (0, 2_678_400),
        (LEAP_DAY, LEAP_DAY + 10),
        // 2023-02-28 and 2023-03-01.
        (1_677_628_799, 1_677_628_800),
        (1_677_628_800, 1_680_307_200),
        // 2024-12-31 and 2025-01-01.
        (1_735_689_599, 1_735_689_600),
        (1_735_689_600, 1_738_368_000),
        // 2100 is not a leap year.
        (4_107_456_000, 4_107_542_400),
    ] {
        assert_eq!(month_end(now), end, "{now}");
    }
}

#[test]
fn each_period_starts_over_on_its_own() {
    let user = budget(Some(10), Some(25));
    let realm = budget(None, None);
    let take = |size, now| claim([&user, &realm], size, false, now);
    let refused = |now| match take(1, now).unwrap_err() {
        Refused::Exceeded { period, resets_at, .. } => (period, resets_at),
        Refused::Unavailable => unreachable!(),
    };
    let start = LEAP_DAY - 2 * DAY;
    assert!(take(11, start).is_err());
    assert!(take(10, start).is_ok());
    assert_eq!(refused(start), ("daily", start + 10));
    assert!(take(10, start + 10).is_ok());
    // The daily quota has room again, but only 5 bytes of the month are left.
    assert!(take(6, LEAP_DAY).is_err());
    assert!(take(5, LEAP_DAY).is_ok());
    assert_eq!(refused(LEAP_DAY), ("monthly", LEAP_DAY + 10));
    assert!(take(10, LEAP_DAY + 10).is_ok());
    assert_eq!(used(&user), (10, 10));
}

#[test]
fn a_clock_that_goes_back_restores_nothing() {
    let (user, realm) = (budget(Some(10), None), budget(None, None));
    assert!(claim([&user, &realm], 10, false, LEAP_DAY).is_ok());
    for now in [LEAP_DAY - 40 * DAY, 0, LEAP_DAY] {
        assert!(claim([&user, &realm], 1, false, now).is_err());
    }
}

#[test]
fn a_refused_claim_charges_nobody() {
    let (user, realm) = (budget(None, Some(100)), budget(Some(30), None));
    let take = |size, partial| claim([&user, &realm], size, partial, LEAP_DAY);
    assert!(take(31, false).is_err());
    assert_eq!((used(&user), used(&realm)), ((0, 0), (0, 0)));
    assert!(matches!(take(31, true), Ok(30)));
    assert_eq!((used(&user), used(&realm)), ((30, 30), (30, 30)));
    assert!(take(1, true).is_err());
    assert_eq!(used(&user), (30, 30));
}

#[test]
fn concurrent_claims_never_exceed_a_quota() {
    let (user, realm) = (budget(Some(10_007), None), budget(Some(9_001), None));
    let passed: u64 = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let take = || claim([&user, &realm], 3, true, LEAP_DAY).unwrap_or(0);
                    (0..1000).map(|_| take()).sum::<u64>()
                })
            })
            .collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).sum()
    });
    assert_eq!(passed, 9_001);
    assert_eq!((used(&user).0, used(&realm).0), (9_001, 9_001));
}

#[test]
fn a_full_table_forgets_only_expired_budgets() {
    let quota = TransferQuota {
        daily: Some(10),
        monthly: None,
    };
    let users = Budgets::new(QuotaSubject::OtherUsers, quota, &Arc::default());
    let realm = budget(None, None);
    let spend = |user: usize, now| {
        let user = users.get(account(user), now);
        claim([&user, &realm], 10, false, now).is_ok()
    };
    for user in 0..MAX_TRACKED {
        assert!(spend(user, LEAP_DAY));
    }
    // Later users share one budget, and the others keep their usage.
    assert!(spend(MAX_TRACKED, LEAP_DAY));
    assert!(!spend(MAX_TRACKED + 1, LEAP_DAY));
    assert!(!spend(0, LEAP_DAY));
    // The day has ended.
    assert!(spend(MAX_TRACKED + 1, LEAP_DAY + 60));
    assert_eq!(users.tracked.lock().unwrap().budgets.len(), 1);
}

#[test]
fn nobody_gets_an_own_budget_while_the_shared_one_counts() {
    let quota = TransferQuota {
        daily: Some(10),
        monthly: None,
    };
    let midnight = LEAP_DAY + 10;
    let users = Budgets::new(QuotaSubject::OtherUsers, quota, &Arc::default());
    let realm = budget(None, None);
    let spend = |user: &Arc<Budget>, now| claim([user, &realm], 10, false, now).is_ok();
    let active: Vec<_> = (0..MAX_TRACKED)
        .map(|user| users.get(account(user), midnight))
        .collect();
    let late = users.get(account(MAX_TRACKED), midnight);
    assert!(spend(&late, midnight));
    drop(active);
    // There is room now, but the late user has used the shared budget.
    assert!(!spend(&users.get(account(MAX_TRACKED), midnight + 61), midnight + 61));
    // One of its sessions stays when the day ends, and a new one still shares its budget.
    let tomorrow = midnight + DAY;
    assert!(spend(&late, tomorrow));
    assert!(!spend(&users.get(account(MAX_TRACKED), tomorrow), tomorrow));
    drop(late);
    assert!(!spend(&users.get(account(MAX_TRACKED), tomorrow), tomorrow));
    // Once nobody uses it and its day has ended, everyone gets an own budget.
    for user in [MAX_TRACKED, MAX_TRACKED + 1] {
        assert!(spend(&users.get(account(user), tomorrow + DAY), tomorrow + DAY));
    }
}

#[test]
fn only_overrides_outlive_their_month() {
    let changed = QuotaUsage {
        used: 5,
        resets_at: LEAP_DAY,
        extension: 7,
        override_limit: Some(20),
    };
    let restore = |daily, now| {
        let users = Budgets::new(QuotaSubject::OtherUsers, TransferQuota::default(), &Arc::default());
        let subject = QuotaSubject::User(TrafficUser::Account("alice".into()));
        let record = QuotaRecord {
            subject: subject.clone(),
            daily,
            monthly: QuotaUsage::default(),
        };
        users.restore(record, now);
        let budget = users.find(&subject)?;
        let mut usage = budget.usage.lock().unwrap();
        usage.advance(now);
        Some((usage.daily.used, budget.limits(&usage).daily))
    };
    assert_eq!(restore(changed, LEAP_DAY - 1), Some((5, Some(27))));
    assert_eq!(restore(changed, LEAP_DAY), Some((0, Some(20))));
    let plain = QuotaUsage {
        override_limit: None,
        ..changed
    };
    assert_eq!(restore(plain, LEAP_DAY), None);
}

#[test]
fn a_restored_shared_budget_is_left_after_its_day() {
    let quota = TransferQuota {
        daily: Some(10),
        monthly: None,
    };
    let midnight = LEAP_DAY + 10;
    let day = |used, override_limit| QuotaUsage {
        used,
        resets_at: midnight + DAY,
        extension: 0,
        override_limit,
    };
    let own = |daily, now| {
        let users = Budgets::new(QuotaSubject::OtherUsers, quota, &Arc::default());
        let record = QuotaRecord {
            subject: QuotaSubject::OtherUsers,
            daily,
            monthly: QuotaUsage::default(),
        };
        users.restore(record, midnight);
        users.get(account(1), now).subject == account(1)
    };
    assert!(!own(day(10, None), midnight));
    assert!(own(day(10, None), midnight + DAY));
    // An operator's change to it does not make everyone share it.
    assert!(own(day(0, Some(20)), midnight));
    assert!(own(day(10, Some(20)), midnight + DAY));
}
