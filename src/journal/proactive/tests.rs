use super::*;
use crate::config::DEFAULT_PROACTIVE_COOLDOWN_SECONDS as DEFAULT_COOLDOWN;
use crate::journal::tests::{envelope, setup};
use std::sync::Barrier;
use std::thread;
use uuid::Uuid;

const NOW: i64 = 1_767_225_600;
const A: &str = "00000000-0000-4000-8000-000000000001";
const B: &str = "00000000-0000-4000-8000-000000000002";
const C: &str = "00000000-0000-4000-8000-000000000003";
const D: &str = "00000000-0000-4000-8000-000000000004";
const TEXT: &str = "standalone message";

impl Journal {
    pub(crate) fn start_proactive_post(&self, route: &Route, id: &str, now: i64) -> Result<bool> {
        dispatch(self, route, id, DEFAULT_COOLDOWN, now)
    }
}

fn dispatch(j: &Journal, route: &Route, id: &str, cooldown_seconds: i64, now: i64) -> Result<bool> {
    Ok(matches!(
        j.dispatch_proactive_post(route, id, cooldown_seconds, || now)?,
        ProactiveDispatch::Ready { .. }
    ))
}

fn refused(reason: &str) -> ProactiveReservation {
    ProactiveReservation::Outcome(json!({"state":"refused","reason":reason}))
}

fn remap(route: &Route) -> Route {
    Route {
        session_id: Uuid::from_u128(23),
        ..route.clone()
    }
}

fn reserve(j: &Journal, r: &Route, id: &str, now: i64) {
    assert!(
        j.offer_proactive(r, id, None, DEFAULT_COOLDOWN, now)
            .unwrap()
    );
    claim(j, r, id, now);
}

fn claim(j: &Journal, r: &Route, id: &str, now: i64) {
    assert_eq!(
        j.reserve_proactive(r, id, TEXT, now).unwrap(),
        ProactiveReservation::Claimed { latest: None }
    );
}

fn own(r: &Route, message: &str) -> Value {
    let mut body = envelope(r, "posted", message);
    body["reply_to"] = Value::Null;
    body
}

#[test]
fn timer_initializes_each_binding_and_advances_a_missed_deadline_once() {
    let (dir, j, r) = setup();
    let first = NOW + 100;
    assert_eq!(
        j.take_proactive_tick(&r, NOW, first).unwrap(),
        (false, first)
    );
    assert_eq!(
        j.take_proactive_tick(&r, NOW + 1, first + 1).unwrap(),
        (false, first)
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let later = NOW + 30 * 86_400;
    j.maintain(later).unwrap();
    j.reconcile_proactive_routes(&[&r], later).unwrap();
    let next = later + 500;
    for route in [
        remap(&r),
        Route {
            guild_id: "101".into(),
            ..r.clone()
        },
        Route {
            channel_id: "102".into(),
            ..r.clone()
        },
    ] {
        assert_eq!(
            j.take_proactive_tick(&route, later, next).unwrap(),
            (false, next)
        );
    }
    let barrier = Barrier::new(8);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    j.take_proactive_tick(&r, later, next).unwrap()
                })
            })
            .collect();
        let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|&&(taken, _)| taken).count(), 1);
        assert!(results.iter().all(|&(_, due)| due == next));
    });
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.take_proactive_tick(&r, later + 1, next + 1).unwrap(),
        (false, next)
    );
}

#[test]
fn reading_an_overdue_deadline_preserves_the_tick_until_ready() {
    let (_dir, j, r) = setup();
    assert_eq!(j.proactive_deadline(&r, NOW).unwrap(), NOW);
    assert_eq!(j.proactive_deadline(&r, NOW + 10).unwrap(), NOW);
    assert_eq!(
        j.take_proactive_tick(&r, NOW + 1, NOW + 100).unwrap(),
        (true, NOW + 100)
    );
    assert_eq!(j.proactive_deadline(&r, NOW + 200).unwrap(), NOW + 100);
}

#[test]
fn deleted_and_replayed_creates_use_their_original_quiet_window() {
    let (dir, j, r) = setup();
    let ms = (NOW as u64 - 60) * 1000 + 451;
    let id = ((ms - DISCORD_EPOCH_MS) << 22).to_string();
    let quiet = NOW - 60 + 1 + QUIET_SECONDS;
    j.enqueue(&r, "create", &envelope(&r, "create", &id), NOW)
        .unwrap();
    let deletion = envelope(&r, "delete", &id);
    j.enqueue(&r, "delete", &deletion, NOW).unwrap();
    let delete = j.peek(&r, NOW).unwrap().unwrap();
    assert_eq!(delete.body["event"], "delete");
    assert!(j.claim(&r, delete.id, NOW).unwrap());
    j.accept(delete.id, "deleted", NOW).unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert!(
        j.offer_proactive(&remap(&r), B, None, DEFAULT_COOLDOWN, NOW)
            .unwrap()
    );
    j.take_proactive_tick(&r, NOW - 1, NOW).unwrap();
    assert_eq!(
        j.take_proactive_tick(&r, NOW, quiet).unwrap(),
        (false, quiet)
    );
    j.enqueue(&r, "replay", &envelope(&r, "create", &id), quiet - 1)
        .unwrap();
    assert!(
        !j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, quiet - 1)
            .unwrap()
    );
    assert_eq!(
        j.take_proactive_tick(&r, quiet, quiet + 60).unwrap(),
        (true, quiet + 60)
    );
    assert!(
        j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, quiet)
            .unwrap()
    );
}

#[test]
fn upgrade_recovers_recent_activity_from_an_already_deleted_create() {
    let (dir, j, r) = setup();
    let now = crate::now_seconds();
    let id = (((now as u64 * 1000 - DISCORD_EPOCH_MS) << 22) + 1).to_string();
    j.enqueue(&r, "create", &envelope(&r, "create", &id), now)
        .unwrap();
    j.enqueue(&r, "delete", &envelope(&r, "delete", &id), now)
        .unwrap();
    let delete = j.peek(&r, now).unwrap().unwrap();
    assert!(j.claim(&r, delete.id, now).unwrap());
    j.accept(delete.id, "deleted", now).unwrap();
    j.db()
        .unwrap()
        .execute("DROP TABLE proactive_activity", [])
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert!(
        !j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, now + QUIET_SECONDS - 1)
            .unwrap()
    );
    assert!(
        j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, now + QUIET_SECONDS)
            .unwrap()
    );
}

#[test]
fn future_snowflakes_count_from_first_observation_even_when_replayed() {
    let (_dir, j, r) = setup();
    let future = ((((NOW as u64 + 60) * 1000 - DISCORD_EPOCH_MS) << 22) + 1).to_string();
    for received in [NOW, NOW + 30, NOW + 61] {
        j.observe_withheld_create(&r, Some(&future), received)
            .unwrap();
    }
    assert!(
        !j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, NOW + QUIET_SECONDS)
            .unwrap()
    );
    assert!(
        j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, NOW + QUIET_SECONDS + 1)
            .unwrap()
    );
}

#[test]
fn disabling_then_reenabling_drops_the_schedule_and_revokes_the_old_grant() {
    let (dir, j, r) = setup();
    let other = remap(&r);
    let first = NOW + 60;
    j.take_proactive_tick(&r, NOW, first).unwrap();
    assert!(
        j.offer_proactive(&r, A, Some("31"), DEFAULT_COOLDOWN, NOW)
            .unwrap()
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    j.reconcile_proactive_routes(&[&r], NOW + 1).unwrap();
    assert_eq!(
        j.take_proactive_tick(&r, NOW + 1, first + 1).unwrap(),
        (false, first)
    );
    assert!(
        !j.offer_proactive(&r, B, Some("32"), DEFAULT_COOLDOWN, NOW + 1)
            .unwrap()
    );
    j.reconcile_proactive_routes(&[&other], NOW + 2).unwrap();
    assert_eq!(
        j.reserve_proactive(&other, A, TEXT, NOW + 2).unwrap(),
        refused("invalid")
    );
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, NOW + 2).unwrap(),
        refused("expired")
    );
    let next = NOW + 12 * 3600;
    assert_eq!(
        j.take_proactive_tick(&other, NOW + 2, next).unwrap(),
        (false, next)
    );
    reserve(&j, &other, B, NOW + 2);
    j.reconcile_proactive_routes(&[], NOW + 3).unwrap();
    assert!(!j.start_proactive_post(&other, B, NOW + 3).unwrap());
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    j.reconcile_proactive_routes(&[&r], NOW + 4).unwrap();
    assert_eq!(
        j.take_proactive_tick(&r, NOW + 4, next).unwrap(),
        (false, next)
    );
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, NOW + 4).unwrap(),
        refused("expired")
    );
    assert!(
        !j.offer_proactive(&r, A, Some("32"), DEFAULT_COOLDOWN, NOW + 4)
            .unwrap()
    );
    assert!(
        j.offer_proactive(&r, C, Some("32"), DEFAULT_COOLDOWN, NOW + 4)
            .unwrap()
    );
}

#[test]
fn delayed_and_inflight_ordinary_work_take_priority_at_both_checks() {
    let (_dir, j, r) = setup();
    let next = NOW + 600;
    j.take_proactive_tick(&r, NOW - 1, NOW).unwrap();
    let body = envelope(&r, "create", "31");
    j.enqueue(&r, "human create", &body, NOW).unwrap();
    let head = j.peek(&r, NOW).unwrap().unwrap();
    assert!(j.claim(&r, head.id, NOW).unwrap());
    assert_eq!(
        j.take_proactive_tick(&r, NOW, next).unwrap(),
        (false, NOW + BUSY_RECHECK)
    );
    assert!(
        !j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, NOW)
            .unwrap()
    );
    assert!(
        j.offer_proactive(&remap(&r), B, None, DEFAULT_COOLDOWN, NOW)
            .unwrap()
    );
    j.settle(head.id, Delivery::Retry, NOW + BUSY_RECHECK)
        .unwrap();
    assert!(j.peek(&r, NOW + BUSY_RECHECK).unwrap().is_none());
    assert_eq!(
        j.take_proactive_tick(&r, NOW + BUSY_RECHECK, next).unwrap(),
        (false, NOW + BUSY_RECHECK * 2)
    );
    assert!(
        !j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, NOW + BUSY_RECHECK)
            .unwrap()
    );
    let check = NOW + BUSY_RECHECK * 2;
    assert!(j.claim(&r, head.id, check).unwrap());
    j.accept(head.id, "received", check).unwrap();
    assert_eq!(
        j.take_proactive_tick(&r, check, next).unwrap(),
        (true, next)
    );
    j.enqueue(
        &r,
        "new foreground activity",
        &envelope(&r, "create", "32"),
        check,
    )
    .unwrap();
    assert!(
        !j.offer_proactive(&r, A, Some("31"), DEFAULT_COOLDOWN, check)
            .unwrap()
    );
}

#[test]
fn offer_and_claim_have_one_winner_and_bind_the_exact_request() {
    let (dir, j, r) = setup();
    let barrier = Barrier::new(3);
    let ids = thread::scope(|scope| {
        let callers = [A, B, C].map(|id| {
            let (j, r, barrier) = (&j, &r, &barrier);
            scope.spawn(move || {
                barrier.wait();
                (
                    id,
                    j.offer_proactive(r, id, Some("42"), DEFAULT_COOLDOWN, NOW)
                        .unwrap(),
                )
            })
        });
        callers
            .into_iter()
            .map(|t| t.join().unwrap())
            .filter_map(|(id, won)| won.then_some(id))
            .collect::<Vec<_>>()
    });
    assert_eq!(ids.len(), 1);
    let id = ids[0];
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    for candidate in [A, B, C] {
        assert!(
            !j.offer_proactive(&r, candidate, Some("43"), DEFAULT_COOLDOWN, NOW + 1)
                .unwrap()
        );
    }
    for other in [
        remap(&r),
        Route {
            guild_id: "1".into(),
            ..r.clone()
        },
        Route {
            channel_id: "2".into(),
            ..r.clone()
        },
    ] {
        assert_eq!(
            j.reserve_proactive(&other, id, TEXT, NOW).unwrap(),
            refused("invalid")
        );
        assert!(!j.start_proactive_post(&other, id, NOW).unwrap());
    }
    let barrier = Barrier::new(8);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    j.reserve_proactive(&r, id, TEXT, NOW).unwrap()
                })
            })
            .collect();
        let claims: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        let won = ProactiveReservation::Claimed {
            latest: Some("42".into()),
        };
        assert_eq!(claims.iter().filter(|r| **r == won).count(), 1);
        let pending = ProactiveReservation::Outcome(json!({"state":"pending"}));
        assert!(claims.into_iter().all(|r| r == won || r == pending));
    });
    assert_eq!(
        j.reserve_proactive(&r, id, "revised", NOW).unwrap(),
        refused("invalid")
    );
    assert!(!j.start_proactive_post(&remap(&r), id, NOW).unwrap());
    assert!(!j.start_proactive_post(&r, id, NOW + PROACTIVE_TTL).unwrap());
    assert_eq!(
        j.reserve_proactive(&r, id, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        ProactiveReservation::Outcome(json!({"state":"pending"}))
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.reserve_proactive(&r, id, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        refused("interrupted_before_post")
    );
    assert!(
        !j.offer_proactive(&r, id, Some("43"), DEFAULT_COOLDOWN, NOW + PROACTIVE_TTL)
            .unwrap()
    );
}

#[test]
fn unspent_offer_reserves_its_namespace_and_expires_at_the_boundary() {
    let (_dir, j, r) = setup();
    assert!(
        j.offer_proactive(&r, A, None, DEFAULT_COOLDOWN, NOW)
            .unwrap()
    );
    j.enqueue(&r, "ordinary", &envelope(&r, "create", "42"), NOW)
        .unwrap();
    assert_eq!(
        j.reserve_send(&r, "42", A, TEXT, NOW).unwrap(),
        Some(json!({"state":"refused","reason":"invalid"}))
    );
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        refused("expired")
    );
    assert!(!j.start_proactive_post(&r, A, NOW + PROACTIVE_TTL).unwrap());
    assert_eq!(
        j.reserve_send(&r, "42", B, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        None
    );
    assert!(
        !j.offer_proactive(&r, B, None, DEFAULT_COOLDOWN, NOW + PROACTIVE_TTL)
            .unwrap()
    );
    assert_eq!(
        j.reserve_proactive(&r, B, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        refused("invalid")
    );
    reserve(&j, &r, C, NOW + PROACTIVE_TTL);
    assert_eq!(
        j.reserve_send(&r, "42", C, TEXT, NOW + PROACTIVE_TTL)
            .unwrap(),
        Some(json!({"state":"refused","reason":"invalid"}))
    );
    assert!(
        j.offer_proactive(&r, "not a UUID", None, DEFAULT_COOLDOWN, NOW)
            .is_err()
    );
    assert!(
        j.offer_proactive(&r, A, Some(""), DEFAULT_COOLDOWN, NOW)
            .is_err()
    );
}

#[test]
fn competing_dispatches_take_one_channel_cooldown() {
    let (_dir, j, r) = setup();
    let other = remap(&r);
    reserve(&j, &r, A, NOW);
    reserve(&j, &other, B, NOW);
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        let callers = [(&r, A), (&other, B)].map(|(route, id)| {
            let (j, barrier) = (&j, &barrier);
            scope.spawn(move || {
                barrier.wait();
                j.start_proactive_post(route, id, NOW).unwrap()
            })
        });
        let results = callers.map(|t| t.join().unwrap());
        assert_ne!(results[0], results[1]);
    });
}

#[test]
fn channel_cooldowns_use_the_current_setting_for_both_offer_and_dispatch() {
    let (_dir, j, r) = setup();
    let other = Route {
        channel_id: "8123".into(),
        ..r.clone()
    };
    reserve(&j, &r, A, NOW);
    reserve(&j, &other, B, NOW);
    for (route, id) in [(&r, A), (&other, B)] {
        assert!(j.start_proactive_post(route, id, NOW).unwrap());
        j.finish_send(route, id, &json!({"state":"unknown"}), NOW)
            .unwrap();
    }

    let at = NOW + PROACTIVE_TTL;
    assert!(
        !j.offer_proactive(&r, C, None, PROACTIVE_TTL + 1, at)
            .unwrap()
    );
    assert!(
        j.offer_proactive(&other, D, None, PROACTIVE_TTL, at)
            .unwrap()
    );
    claim(&j, &other, D, at);
    assert!(!dispatch(&j, &other, D, PROACTIVE_TTL + 1, at).unwrap());
    assert!(dispatch(&j, &other, D, PROACTIVE_TTL, at).unwrap());

    // The other channel's dispatch at this instant cannot consume r's cooldown.
    assert!(j.offer_proactive(&r, C, None, PROACTIVE_TTL, at).unwrap());
    claim(&j, &r, C, at);
    assert!(dispatch(&j, &r, C, 0, at).unwrap());
    assert!(!j.start_proactive_post(&r, C, at).unwrap());
}

#[test]
fn zero_cooldown_allows_same_second_competitors_but_never_redispatches_an_attempt() {
    let (_dir, j, r) = setup();
    reserve(&j, &r, A, NOW);
    assert!(j.start_proactive_post(&r, A, NOW).unwrap());
    let other = remap(&r);
    assert!(!j.offer_proactive(&other, B, None, 1, NOW).unwrap());
    assert!(j.offer_proactive(&other, B, None, 0, NOW).unwrap());
    claim(&j, &other, B, NOW);
    assert!(dispatch(&j, &other, B, 0, NOW).unwrap());
    assert!(!dispatch(&j, &other, B, 0, NOW).unwrap());
}

#[test]
fn pruned_charges_support_longer_or_shorter_cooldowns_after_restart_and_remap() {
    let (dir, j, r) = setup();
    let latest = NOW + DEFAULT_COOLDOWN;
    reserve(&j, &r, A, NOW);
    assert!(j.start_proactive_post(&r, A, NOW).unwrap());
    j.record_post(&r, "confirmed", &own(&r, "500"), Some(A), NOW)
        .unwrap();
    reserve(&j, &r, B, latest);
    assert!(j.start_proactive_post(&r, B, latest).unwrap());
    // Simulate a database that still holds its offers from before the upgrade.
    j.db()
        .unwrap()
        .execute("DROP TABLE proactive_channel_charges", [])
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let at = latest + RETENTION + PROACTIVE_TTL;
    j.maintain(at).unwrap();
    let counts: (i64, i64, i64) = j.db().unwrap().query_row(
        "SELECT (SELECT count(*) FROM proactive_offers),count(*),max(last_dispatch) FROM proactive_channel_charges",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(counts, (0, 1, latest));
    assert_eq!(
        j.reserve_proactive(&r, B, TEXT, at).unwrap(),
        ProactiveReservation::Outcome(json!({"state":"unknown"}))
    );
    drop(j);

    let j = Journal::open(&dir.path().join("state")).unwrap();
    let other = remap(&r);
    j.reconcile_proactive_routes(&[&other], at).unwrap();
    assert!(!j.offer_proactive(&other, C, None, i64::MAX, at).unwrap());
    let elapsed = at - latest;
    assert!(j.offer_proactive(&other, C, None, elapsed, at).unwrap());
    claim(&j, &other, C, at);
    assert!(!dispatch(&j, &other, C, elapsed + 1, at).unwrap());
    assert!(dispatch(&j, &other, C, elapsed, at).unwrap());
}

#[test]
fn upgrade_discards_a_retained_refusal_before_archiving_its_charge() {
    let (dir, j, r) = setup();
    reserve(&j, &r, A, NOW);
    assert!(j.start_proactive_post(&r, A, NOW).unwrap());
    let refusal = json!({"state":"refused","reason":"forbidden"});
    j.finish_send(&r, A, &refusal, NOW).unwrap();
    // This schema already tracked activity, but kept the charge on refusal.
    {
        let db = j.db().unwrap();
        db.execute("DROP TABLE proactive_channel_charges", [])
            .unwrap();
        db.execute(
            "UPDATE proactive_offers SET last_dispatch=?1 WHERE id=?2",
            params![NOW, A],
        )
        .unwrap();
    }
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let later = NOW + RETENTION + PROACTIVE_TTL;
    assert!(j.offer_proactive(&r, B, None, 30 * 86_400, later).unwrap());
}

#[test]
fn a_late_definite_no_write_releases_only_its_own_unsettled_charge() {
    for rate_limited in [true, false] {
        let (_dir, j, r) = setup();
        reserve(&j, &r, A, NOW);
        assert!(j.start_proactive_post(&r, A, NOW).unwrap());
        j.finish_send(&r, A, &json!({"state":"unknown"}), NOW)
            .unwrap();
        let later = NOW + RETENTION + PROACTIVE_TTL;
        reserve(&j, &r, B, later);
        assert!(j.start_proactive_post(&r, B, later).unwrap());
        let at = later + RETENTION + PROACTIVE_TTL;
        j.maintain(at).unwrap();
        assert!(!j.offer_proactive(&r, C, None, at - NOW, at).unwrap());
        if rate_limited {
            assert!(j.post_rejected(&r, B, at).unwrap());
        }
        j.finish_send(
            &r,
            B,
            &json!({"state":"refused","reason":"unavailable"}),
            at,
        )
        .unwrap();
        assert!(!j.offer_proactive(&r, C, None, at - NOW + 1, at).unwrap());
        assert!(j.offer_proactive(&r, C, None, at - NOW, at).unwrap());
    }
}

#[test]
fn dispatch_and_429_retry_charge_the_channel_until_the_last_possible_write() {
    let (dir, j, r) = setup();
    let other = remap(&r);
    reserve(&j, &r, A, NOW);
    reserve(&j, &other, B, NOW);
    assert!(j.start_proactive_post(&r, A, NOW).unwrap());
    assert!(!j.start_proactive_post(&r, A, NOW).unwrap());
    assert!(!j.start_proactive_post(&other, B, NOW).unwrap());
    assert!(j.post_rejected(&r, A, NOW + 1).unwrap());
    let retry = NOW + 10;
    assert!(j.start_proactive_post(&r, A, retry).unwrap());
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    j.reconcile_proactive_routes(&[&other], retry + 1).unwrap();
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, NOW + DEFAULT_COOLDOWN)
            .unwrap(),
        ProactiveReservation::Outcome(json!({"state":"unknown"}))
    );
    assert!(
        !j.start_proactive_post(&r, A, NOW + DEFAULT_COOLDOWN)
            .unwrap()
    );
    assert!(
        !j.offer_proactive(
            &other,
            C,
            None,
            DEFAULT_COOLDOWN,
            retry + DEFAULT_COOLDOWN - 1
        )
        .unwrap()
    );
    reserve(&j, &other, C, retry + DEFAULT_COOLDOWN);
    assert!(
        j.start_proactive_post(&other, C, retry + DEFAULT_COOLDOWN)
            .unwrap()
    );
}

#[test]
fn releasing_one_provisional_dispatch_preserves_the_winning_charge() {
    for confirmed in [false, true] {
        let (dir, j, r) = setup();
        let other = remap(&r);
        reserve(&j, &r, A, NOW);
        reserve(&j, &other, B, NOW);
        assert!(j.start_proactive_post(&r, A, NOW).unwrap());
        assert!(j.post_rejected(&r, A, NOW + 1).unwrap());
        assert!(j.start_proactive_post(&other, B, NOW + 1).unwrap());
        assert!(!j.start_proactive_post(&r, A, NOW + 2).unwrap());
        let stale = json!({"state":"refused","reason":"stale"});
        assert_eq!(j.finish_send(&r, A, &stale, NOW + 2).unwrap(), stale);
        if confirmed {
            j.record_post(&other, "winner", &own(&other, "500"), Some(B), NOW + 2)
                .unwrap();
            assert!(!j.post_rejected(&other, B, NOW + 3).unwrap());
            assert_eq!(
                j.finish_send(&other, B, &stale, NOW + 3).unwrap()["state"],
                "posted"
            );
        }
        drop(j);
        let j = Journal::open(&dir.path().join("state")).unwrap();
        assert!(
            !j.offer_proactive(&r, C, None, DEFAULT_COOLDOWN, NOW + DEFAULT_COOLDOWN)
                .unwrap()
        );
        assert!(
            j.offer_proactive(&r, C, None, DEFAULT_COOLDOWN, NOW + 1 + DEFAULT_COOLDOWN)
                .unwrap()
        );
    }
}

#[test]
fn late_http_and_gateway_receipts_link_only_a_matching_dispatched_standalone() {
    for gateway_first in [true, false] {
        let (_dir, j, r) = setup();
        reserve(&j, &r, A, NOW);
        j.record_post(&r, "too early", &own(&r, "29"), Some(A), NOW)
            .unwrap();
        let head = j.peek(&r, NOW).unwrap().unwrap();
        assert!(j.claim(&r, head.id, NOW).unwrap());
        j.accept(head.id, "early receipt", NOW).unwrap();
        assert!(j.start_proactive_post(&r, A, NOW).unwrap());
        let later = NOW + RETENTION + PROACTIVE_TTL;
        let unknown = json!({"state":"unknown"});
        j.finish_send(&r, A, &unknown, NOW).unwrap();
        j.reconcile_proactive_routes(&[], NOW + 1).unwrap();
        j.maintain(later).unwrap();
        let mut wrong = own(&r, "30");
        wrong["reply_to"] = "11".into();
        j.record_post(&r, "reply", &wrong, Some(A), later).unwrap();
        let mut pin = own(&r, "31");
        pin["type"] = 6.into();
        j.record_post(&r, "pin", &pin, Some(A), later).unwrap();
        let foreign = Route {
            channel_id: "999".into(),
            ..r.clone()
        };
        j.record_post(
            &foreign,
            "another channel",
            &own(&foreign, "32"),
            Some(A),
            later,
        )
        .unwrap();
        assert_eq!(
            j.reserve_proactive(&r, A, TEXT, later).unwrap(),
            ProactiveReservation::Outcome(unknown.clone())
        );
        let own = own(&r, "33");
        for nonce in if gateway_first {
            [None, Some(A)]
        } else {
            [Some(A), None]
        } {
            let observed = if nonce.is_some() {
                remap(&r)
            } else {
                r.clone()
            };
            j.record_post(&observed, "confirmed", &own, nonce, later)
                .unwrap();
        }
        let expected = json!({"state":"posted","channel_id":r.channel_id,"message_id":"33","reply_to":null,"text":own["text"]});
        assert_eq!(j.finish_send(&r, A, &unknown, later).unwrap(), expected);
        assert_eq!(
            j.reserve_proactive(&r, A, TEXT, later).unwrap(),
            ProactiveReservation::Outcome(expected)
        );
        assert_eq!(
            j.reserve_proactive(&remap(&r), A, TEXT, later).unwrap(),
            refused("invalid")
        );
        let deliveries: i64 = j
            .db()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM envelopes WHERE message_id='33'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        // A nonce-free create on the original route remains ordinary passive traffic.
        assert_eq!(deliveries, i64::from(gateway_first));
        assert!(j.post_author(&remap(&r), "33").unwrap().is_none());
    }
}

#[test]
fn pruning_old_schedules_and_offers_preserves_unknown_replay() {
    let (_dir, j, r) = setup();
    let due = NOW + 60;
    j.take_proactive_tick(&r, NOW, due).unwrap();
    reserve(&j, &r, A, NOW);
    assert!(j.start_proactive_post(&r, A, NOW).unwrap());
    let unknown = json!({"state":"unknown"});
    j.finish_send(&r, A, &unknown, NOW).unwrap();
    let later = NOW + PROACTIVE_TTL + RETENTION;
    j.reconcile_proactive_routes(&[], due + RETENTION).unwrap();
    j.maintain(later).unwrap();
    let counts: (i64, i64) = j.db().unwrap().query_row(
        "SELECT (SELECT count(*) FROM proactive_schedules), (SELECT count(*) FROM proactive_offers)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(counts, (0, 0));
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, later).unwrap(),
        ProactiveReservation::Outcome(unknown)
    );
}

#[test]
fn pruned_attempt_cannot_revive_its_spent_offer_on_clock_regression() {
    let (_dir, j, r) = setup();
    reserve(&j, &r, A, NOW);
    j.finish_send(&r, A, &json!({"state":"refused","reason":"filtered"}), NOW)
        .unwrap();
    j.maintain(NOW + RETENTION).unwrap();
    assert_eq!(
        j.reserve_proactive(&r, A, "replacement", NOW + 1).unwrap(),
        refused("expired")
    );
    assert!(!j.start_proactive_post(&r, A, NOW + 1).unwrap());
}

#[test]
fn version_two_standalone_receipts_keep_their_owner_without_granting_an_attempt() {
    let (dir, j, r) = setup();
    let original = own(&r, "30");
    let receipt = j.record_post(&r, "legacy", &original, None, NOW).unwrap();
    let head = j.peek(&r, NOW).unwrap().unwrap();
    assert!(j.claim(&r, head.id, NOW).unwrap());
    j.accept(head.id, "original echo", NOW).unwrap();
    assert_eq!(j.reserve_send(&r, "31", A, TEXT, NOW).unwrap(), None);
    j.db()
        .unwrap()
        .execute_batch(
            "DROP TABLE proactive_offers; DROP TABLE proactive_schedules; PRAGMA user_version=2;",
        )
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.reserve_send(&r, "31", A, TEXT, NOW).unwrap(),
        Some(json!({"state":"refused","reason":"interrupted_before_post"}))
    );
    assert_eq!(
        j.reserve_proactive(&r, A, TEXT, NOW).unwrap(),
        refused("invalid")
    );
    assert_eq!(
        j.record_post(&r, "legacy", &original, None, NOW).unwrap(),
        receipt
    );
    assert!(j.peek(&r, NOW).unwrap().is_none());
    assert_eq!(j.post_author(&r, "30").unwrap(), Some("8301".into()));
    assert!(j.post_author(&remap(&r), "30").unwrap().is_none());
    reserve(&j, &r, B, NOW);
    assert!(j.start_proactive_post(&r, B, NOW).unwrap());
    let mut missing_parent = own(&r, "32");
    missing_parent.as_object_mut().unwrap().remove("reply_to");
    j.record_post(&r, "unspecified parent", &missing_parent, Some(B), NOW)
        .unwrap();
    assert_eq!(
        j.reserve_proactive(&r, B, TEXT, NOW).unwrap(),
        ProactiveReservation::Outcome(json!({"state":"pending"}))
    );
}
