use super::*;
use serde_json::json;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;

const NOW: i64 = 1_767_225_600;

fn reaction_add(user: &str) -> reactions::Change<'_> {
    reactions::Change::Add {
        user,
        key: "👍",
        emoji: json!({"id":null,"name":"👍"}),
        burst: false,
    }
}

#[test]
fn reaction_batches_span_targets_but_never_cross_routes_or_change_message_history() {
    let (root, j, room) = setup();
    let other = route("8100", 2);
    let add = |message, user, at| {
        j.reaction(&room, message, reaction_add(user), NOW + at)
            .unwrap()
    };
    add("20", "30", 0);
    add("20", "30", 5);
    add("20", "31", 6);
    add("21", "31", 9);
    assert!(j.peek(&room, NOW + 9).unwrap().is_none());
    assert!(j.peek(&other, NOW + 10).unwrap().is_none());
    let j = j.reopen_for_test(&root.path().join("state"));
    let batch = head(&j, &room, NOW + 10);
    assert_eq!(batch.body["event"], "reactions");
    let changes = &batch.body["targets"]["20"];
    assert_eq!(changes.as_array().unwrap().len(), 2);
    assert_eq!(changes[0]["observed_at_unix"], NOW);
    assert_eq!(batch.body["targets"]["21"][0]["user_id"], "31");
    assert!(j.claim_item(&room, &batch, NOW + 10).unwrap());
    j.accept(batch.id, "m1", NOW + 10).unwrap();
    j.reaction(&room, "20", reaction_add("30"), NOW + 11)
        .unwrap();
    assert!(j.peek(&room, NOW + 21).unwrap().is_none());
    assert_eq!(
        j.target_state(&room, "20", NOW + 21).unwrap(),
        "unavailable"
    );
    assert_eq!(
        j.db()
            .unwrap()
            .query_row("SELECT count(*) FROM message_observations", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn reaction_withdrawals_cancel_pending_and_survive_an_uncertain_delivery() {
    use reactions::Change::Clear;
    let (root, j, room) = setup();
    // Crash recovery records the real restart time.
    let now = crate::now_seconds();
    j.reaction(&room, "20", reaction_add("30"), now).unwrap();
    j.reaction(&room, "20", Clear { key: None }, now + 2)
        .unwrap();
    assert!(j.peek(&room, now + 15).unwrap().is_none());
    j.reaction(&room, "20", reaction_add("30"), now + 20)
        .unwrap();
    let old = head(&j, &room, now + 30);
    j.reaction(&room, "20", Clear { key: None }, now + 31)
        .unwrap();
    assert!(!j.claim_item(&room, &old, now + 32).unwrap());
    assert!(j.peek(&room, now + 45).unwrap().is_none());
    j.reaction(&room, "20", reaction_add("30"), now + 50)
        .unwrap();
    let batch = head(&j, &room, now + 60);
    assert!(j.claim_item(&room, &batch, now + 60).unwrap());
    j.reaction(&room, "20", Clear { key: None }, now + 61)
        .unwrap();
    let j = j.reopen_for_test(&root.path().join("state"));
    assert!(j.peek(&room, now + 70).unwrap().is_none());
    let removal = head(&j, &room, now + 71);
    assert_eq!(removal.body["targets"]["20"][0]["action"], "remove");
    assert!(j.claim_item(&room, &removal, now + 71).unwrap());
    j.settle(removal.id, Delivery::Retry, now + 71).unwrap();
    assert_eq!(head(&j, &room, now + 73).id, removal.id);
    j.reaction(&room, "20", reaction_add("30"), now + 74)
        .unwrap();
    assert!(j.peek(&room, now + 90).unwrap().is_none());
}

#[test]
fn reaction_batch_bounds_storms_and_rechecks_an_edited_question_before_claim() {
    let (_root, j, room) = setup();
    for i in 100..165 {
        j.reaction(&room, "20", reaction_add(&i.to_string()), NOW)
            .unwrap();
    }
    let batch = head(&j, &room, NOW + 10);
    assert_eq!(batch.body["targets"]["20"].as_array().unwrap().len(), 64);
    assert!(j.claim_item(&room, &batch, NOW + 10).unwrap());
    j.accept(batch.id, "m1", NOW + 10).unwrap();
    assert!(j.peek(&room, NOW + 19).unwrap().is_none());
    let last = head(&j, &room, NOW + 20);
    assert_eq!(last.body["targets"]["20"][0]["user_id"], "164");
    let mut edit = envelope(&room, "update", "20");
    edit["text"] = "A different question?".into();
    edit["author_is_bot"] = true.into();
    j.enqueue(&room, "edited", &edit, NOW + 21).unwrap();
    assert!(!j.claim_item(&room, &last, NOW + 21).unwrap());
    assert_eq!(row(&j, last.id), Some(("superseded".into(), false)));
}

#[test]
fn reaction_edit_during_send_preserves_withdrawals_for_accepted_or_uncertain_wakes() {
    for outcome in [Delivery::Accepted, Delivery::Unknown] {
        let (_root, j, room) = setup();
        j.reaction(&room, "20", reaction_add("30"), NOW).unwrap();
        let batch = head(&j, &room, NOW + 10);
        assert!(j.claim_item(&room, &batch, NOW + 10).unwrap());
        let mut edit = envelope(&room, "update", "20");
        edit["edited_timestamp"] = "2026-01-01T00:00:11.123456Z".into();
        edit["author_is_bot"] = true.into();
        let mut raw = json!({"id":"20","guild_id":room.guild_id,"content":edit["text"],"edited_timestamp":edit["edited_timestamp"]});
        j.enqueue(
            &room,
            &crate::intake::author_revision(&raw, None),
            &edit,
            NOW + 11,
        )
        .unwrap();
        j.settle(batch.id, outcome, NOW + 12).unwrap();
        let update = head(&j, &room, NOW + 12);
        assert!(j.claim_item(&room, &update, NOW + 12).unwrap());
        j.accept(update.id, "m1", NOW + 12).unwrap();
        j.reaction(
            &room,
            "20",
            reactions::Change::Clear { key: None },
            NOW + 13,
        )
        .unwrap();
        let withdrawal = head(&j, &room, NOW + 23);
        assert_eq!(withdrawal.body["targets"]["20"][0]["action"], "remove");
        use reactions::ReactionContext::{Current, Unverified};
        let check = |raw: &Value| j.reaction_context(&room, raw, None, NOW + 23).unwrap();
        raw["edited_timestamp"] = Value::Null;
        assert_eq!(check(&raw), Unverified);
        raw["edited_timestamp"] = "2026-01-01T00:00:11.123Z".into();
        assert_eq!(
            check(&raw),
            Current {
                edited: Some(NOW + 11)
            }
        );
        raw["content"] = "Different question".into();
        assert_eq!(check(&raw), Unverified);
    }
}

#[test]
fn reaction_backpressure_does_not_evict_an_older_message() {
    let (_root, j, room) = setup();
    for i in 1..BACKLOG {
        let create = envelope(&room, "create", &i.to_string());
        j.enqueue(&room, "new", &create, NOW).unwrap();
    }
    j.reaction(&room, "300", reaction_add("30"), NOW).unwrap();
    let first = head(&j, &room, NOW + 10);
    let create = envelope(&room, "create", "299");
    j.enqueue(&room, "new", &create, NOW + 11).unwrap();
    assert_eq!(head(&j, &room, NOW + 11).id, first.id);
    assert_eq!(row(&j, first.id), Some(("pending".into(), true)));
    assert!(j.claim_item(&room, &first, NOW + 11).unwrap());
    j.accept(first.id, "m1", NOW + 11).unwrap();
    let _ = j.peek(&room, NOW + 12).unwrap();
    assert_eq!(
        j.db()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM envelopes WHERE event='reactions' AND state='pending'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

#[test]
fn reaction_retry_after_edit_cannot_answer_the_replacement_question() {
    let (_root, j, room) = setup();
    for id in ["20", "21"] {
        j.reaction(&room, id, reaction_add("30"), NOW).unwrap();
    }
    let batch = head(&j, &room, NOW + 10);
    assert!(j.claim_item(&room, &batch, NOW + 10).unwrap());
    let mut edit = envelope(&room, "update", "20");
    edit["author_is_bot"] = true.into();
    j.enqueue(&room, "new question", &edit, NOW + 11).unwrap();
    j.settle(batch.id, Delivery::Retry, NOW + 12).unwrap();
    assert_eq!(row(&j, batch.id), Some(("superseded".into(), false)));
    let update = head(&j, &room, NOW + 13);
    assert_eq!(update.body["event"], "update");
    assert!(j.claim_item(&room, &update, NOW + 13).unwrap());
    j.accept(update.id, "m2", NOW + 13).unwrap();
    let next = head(&j, &room, NOW + 14);
    assert!(next.body["targets"].get("20").is_none());
    assert_eq!(next.body["targets"]["21"][0]["user_id"], "30");
}

#[test]
fn discarded_reaction_target_does_not_lose_a_sibling_and_pending_state_expires() {
    let (_root, j, room) = setup();
    for message in ["20", "21"] {
        j.reaction(&room, message, reaction_add("30"), NOW).unwrap();
    }
    let batch = head(&j, &room, NOW + 10);
    j.discard_reaction_target(batch.id, "20", None, NOW + 10)
        .unwrap();
    let next = head(&j, &room, NOW + 10);
    assert_ne!(next.id, batch.id);
    assert!(next.body["targets"].get("20").is_none());
    assert_eq!(next.body["targets"]["21"][0]["user_id"], "30");
    assert!(j.peek(&room, NOW + LIFETIME).unwrap().is_none());
}

#[test]
fn a_confirmed_image_refusal_survives_restart_and_changes_the_next_claim() {
    let (root, journal, route) = setup();
    let body = envelope(&route, "create", "30");
    journal.enqueue(&route, "original", &body, NOW).unwrap();
    let first = head(&journal, &route, NOW);
    assert!(journal.claim_item(&route, &first, NOW).unwrap());
    journal
        .settle(first.id, Delivery::RetryAsText, NOW)
        .unwrap();
    drop(journal);

    let journal = Journal::open(&root.path().join("state")).unwrap();
    let fallback = head(&journal, &route, NOW + 2);
    assert_eq!(fallback.id, first.id);
    assert!(fallback.image_refused);
    assert!(!journal.claim_item(&route, &first, NOW + 2).unwrap());
    assert!(journal.claim_item(&route, &fallback, NOW + 2).unwrap());
    journal.accept(fallback.id, "caption-ack", NOW + 2).unwrap();
    assert!(journal.peek(&route, NOW + 2).unwrap().is_none());
}

#[test]
fn transient_image_failures_retry_before_falling_back_across_restart() {
    let (root, journal, route) = setup();
    journal
        .enqueue(&route, "original", &envelope(&route, "create", "30"), NOW)
        .unwrap();
    for (now, delay) in [(NOW, 1), (NOW + 1, 2)] {
        let item = head(&journal, &route, now);
        assert!(!item.image_refused);
        assert!(journal.claim_item(&route, &item, now).unwrap());
        journal.settle(item.id, Delivery::RetryImage, now).unwrap();
        assert!(journal.peek(&route, now + delay - 1).unwrap().is_none());
    }
    drop(journal);
    let journal = Journal::open(&root.path().join("state")).unwrap();
    let item = head(&journal, &route, NOW + 3);
    assert!(!item.image_refused);
    assert!(journal.claim_item(&route, &item, NOW + 3).unwrap());
    journal
        .settle(item.id, Delivery::RetryImage, NOW + 3)
        .unwrap();
    assert!(head(&journal, &route, NOW + 3).image_refused);
}

fn route(channel: &str, session: u128) -> Route {
    Route {
        guild_id: "8000".into(),
        channel_id: channel.into(),
        session_id: Uuid::from_u128(session),
    }
}

pub(super) fn setup() -> (TempDir, Journal, Route) {
    let root = tempfile::tempdir().unwrap();
    let journal = Journal::open(&root.path().join("state")).unwrap();
    (root, journal, route("8100", 1))
}

pub(super) fn envelope(route: &Route, event: &str, message: &str) -> Value {
    let mut body = json!({
        "v": 1, "event": event, "guild_id": route.guild_id, "channel_id": route.channel_id,
        "message_id": message, "is_owner_message": false, "author_id": "8301"
    });
    if event != "delete" {
        body["timestamp"] = "2025-12-31T16:00:00.999999-08:00".into();
        body["text"] = "projected text".into();
        body["author_is_bot"] = (event == "posted").into();
        body["type"] = 0.into();
        body["is_direct_address"] = false.into();
    }
    body
}

// Read the same metadata available to an operator inspecting journal.sqlite3.
fn row(j: &Journal, id: i64) -> Option<(String, bool)> {
    j.db()
        .unwrap()
        .query_row(
            "SELECT state, body IS NOT NULL FROM envelopes WHERE id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .unwrap()
}

fn head(j: &Journal, r: &Route, now: i64) -> Item {
    j.peek(r, now).unwrap().unwrap()
}

#[test]
fn private_files_and_exclusive_process_lock() {
    let (root, j, _) = setup();
    let dir = root.path().join("state");
    assert_eq!(fs::metadata(&dir).unwrap().mode() & 0o7777, 0o700);
    for name in [DATABASE, "journal.lock"] {
        assert_eq!(fs::metadata(dir.join(name)).unwrap().mode() & 0o7777, 0o600);
    }
    assert!(Journal::open(&dir).is_err());
    drop(j);
    drop(Journal::open(&dir).unwrap());
    let alias = root.path().join("alias");
    symlink(&dir, &alias).unwrap();
    assert!(Journal::open(&alias).is_err());
    fs::set_permissions(dir.join(DATABASE), fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Journal::open(&dir).is_err());
}

#[test]
fn gateway_checkpoint_survives_restart_and_clock_regression() {
    let (root, j, _) = setup();
    assert_eq!(j.last_live_ms().unwrap(), 0);
    j.checkpoint_live_ms(0).unwrap();
    j.checkpoint_live_ms(99).unwrap();
    j.checkpoint_live_ms(100).unwrap();
    j.checkpoint_live_ms(0).unwrap();
    j.checkpoint_live_ms(9).unwrap();
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    assert_eq!(j.last_live_ms().unwrap(), 100);
    j.checkpoint_live_ms(u64::MAX).unwrap();
    j.checkpoint_live_ms(u64::MAX - 1).unwrap();
    assert_eq!(j.last_live_ms().unwrap(), u64::MAX);
}

#[test]
fn acceptance_saves_the_checked_muse_receipt_in_the_same_transaction() {
    let (root, j, r) = setup();
    j.enqueue(&r, "create", &envelope(&r, "create", "83"), NOW)
        .unwrap();
    let id = head(&j, &r, NOW).id;
    // A failed transition must roll its receipt back.
    assert!(j.accept(id, "unclaimed", NOW).is_err());
    assert!(j.claim(&r, id, NOW).unwrap());
    j.accept(id, "muse-message-583", NOW + 1).unwrap();
    j.accept(id, "muse-message-583", NOW + 1).unwrap();
    assert!(j.accept(id, "different", NOW + 1).is_err());
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    assert_eq!(row(&j, id), Some(("accepted".into(), false)));
    let receipt: String = j
        .db()
        .unwrap()
        .query_row(
            "SELECT muse_message_id FROM envelope_details WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(receipt, "muse-message-583");
    j.maintain(NOW + RETENTION + 1).unwrap();
    let count: i64 = j
        .db()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM envelope_details WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn late_gateway_edit_cannot_replace_a_fresher_rest_observation() {
    let (root, j, r) = setup();
    let mut d = envelope(&r, "update", "81");
    d["edited_timestamp"] = "2026-01-01T00:00:02.000002Z".into();
    d["text"] = "rest snapshot D".into();
    j.enqueue(&r, "d", &d, NOW).unwrap();
    let id = head(&j, &r, NOW).id;
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    let mut c = d.clone();
    c["edited_timestamp"] = "2025-12-31T16:00:02.000001-08:00".into();
    c["text"] = "older snapshot C".into();
    j.enqueue(&r, "c", &c, NOW + 1).unwrap();
    j.enqueue(&r, "d", &d, NOW + 2).unwrap();
    assert_eq!(head(&j, &r, NOW + 2).id, id);
    assert!(j.claim(&r, id, NOW + 2).unwrap());
    j.accept(id, "confirmed-d", NOW + 2).unwrap();
    j.enqueue(&r, "c", &c, NOW + 3).unwrap();
    assert!(j.peek(&r, NOW + 3).unwrap().is_none());
    // An actual later edit can return to a previously observed projection.
    c["edited_timestamp"] = "2026-01-01T00:00:02.000003Z".into();
    j.enqueue(&r, "c", &c, NOW + 4).unwrap();
    d["edited_timestamp"] = "2026-01-01T00:00:02.000004Z".into();
    j.enqueue(&r, "d", &d, NOW + 5).unwrap();
    let latest = head(&j, &r, NOW + 5);
    assert_eq!(latest.body, d);
    j.enqueue(&r, "d", &d, NOW + 6).unwrap();
    assert_eq!(head(&j, &r, NOW + 6).id, latest.id);
}

#[test]
fn parent_state_tracks_only_scoped_current_observations() {
    let (root, j, r) = setup();
    let mut invalid = envelope(&r, "delete", "82");
    invalid["event"] = "update".into();
    assert_eq!(j.parent_state(&r, "82").unwrap(), None);
    for state in ["filtered", "unavailable", "filtered"] {
        invalid["context_state"] = state.into();
        j.enqueue(&r, state, &invalid, NOW).unwrap();
        let gap = head(&j, &r, NOW);
        assert!(j.claim(&r, gap.id, NOW).unwrap());
        j.accept(gap.id, "passive", NOW).unwrap();
        assert_eq!(j.parent_state(&r, "82").unwrap().as_deref(), Some(state));
    }
    let new_route = route(&r.channel_id, 2);
    assert_eq!(j.parent_state(&new_route, "82").unwrap(), None);
    j.enqueue(&r, "visible", &envelope(&r, "update", "82"), NOW)
        .unwrap();
    assert_eq!(j.parent_state(&r, "82").unwrap(), None);
    j.enqueue(&r, "gone", &envelope(&r, "delete", "82"), NOW)
        .unwrap();
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    assert_eq!(
        j.parent_state(&r, "82").unwrap().as_deref(),
        Some("deleted")
    );
}

fn invalidation(route: &Route, message: &str, state: &str) -> Value {
    let mut body = envelope(route, "delete", message);
    body["event"] = "update".into();
    body["context_state"] = state.into();
    body
}

#[test]
fn observed_invalidations_share_the_source_clock_but_keep_it_out_of_the_envelope() {
    let (_root, j, r) = setup();
    let mut d = envelope(&r, "create", "91");
    let d_time = "2026-01-01T00:00:01.000002Z";
    d["edited_timestamp"] = d_time.into();
    j.enqueue(&r, "d", &d, NOW).unwrap();
    let original = head(&j, &r, NOW);
    j.withhold_source(
        &r,
        original.id,
        "filtered",
        Some("2026-01-01T00:00:01.000001Z"),
        NOW,
    )
    .unwrap();
    let mut invalid = invalidation(&r, "91", "filtered");
    j.enqueue_observed(
        &r,
        "filtered c",
        &invalid,
        Some("2025-12-31T16:00:01.000001-08:00"),
        NOW,
    )
    .unwrap();
    let mut replay = d.clone();
    replay["event"] = "update".into();
    j.enqueue(&r, "d", &replay, NOW).unwrap();
    let pending = head(&j, &r, NOW);
    assert_eq!(pending.id, original.id);
    assert_eq!(pending.body, d);
    assert!(pending.matches_revision("d"));
    assert_eq!(j.parent_state(&r, "91").unwrap(), None);

    let newer = "2026-01-01T00:00:01.000004Z";
    invalid["edited_timestamp"] = newer.into();
    j.enqueue(&r, "filtered e", &invalid, NOW + 1).unwrap();
    let e = head(&j, &r, NOW + 1);
    assert!(e.body.get("edited_timestamp").is_none());
    assert_eq!(e.body["context_state"], "filtered");
    assert!(j.claim(&r, e.id, NOW + 1).unwrap());
    j.accept(e.id, "e-receipt", NOW + 1).unwrap();
    replay["edited_timestamp"] = "2026-01-01T00:00:01.000003Z".into();
    j.enqueue(&r, "older body", &replay, NOW + 2).unwrap();
    assert!(j.peek(&r, NOW + 2).unwrap().is_none());
    assert_eq!(
        j.parent_state(&r, "91").unwrap().as_deref(),
        Some("filtered")
    );

    replay["edited_timestamp"] = "2026-01-01T00:00:01.000005Z".into();
    j.enqueue(&r, "new body", &replay, NOW + 3).unwrap();
    let unavailable = invalidation(&r, "91", "unavailable");
    j.enqueue_observed(&r, "fetch failed", &unavailable, None, NOW + 4)
        .unwrap();
    assert_eq!(head(&j, &r, NOW + 4).body, unavailable);
}

#[test]
fn rest_replacement_keeps_one_pending_create_and_the_gateway_replay_is_silent() {
    let (_root, j, r) = setup();
    j.enqueue(&r, "b1", &envelope(&r, "create", "92"), NOW)
        .unwrap();
    let b1 = head(&j, &r, NOW);
    assert!(b1.matches_revision("b1"));
    assert!(!b1.matches_revision("b2"));
    let mut b2 = envelope(&r, "update", "92");
    b2["text"] = "REST B2".into();
    b2["is_direct_address"] = true.into();
    j.replace_observed(&r, b1.id, "b2", &b2, None, NOW + 1)
        .unwrap();
    let latest = head(&j, &r, NOW + 1);
    assert_ne!(latest.id, b1.id);
    assert!(latest.matches_revision("b2"));
    assert_eq!(latest.body["event"], "create");
    assert_eq!(latest.body["text"], "REST B2");
    assert_eq!(latest.body["is_direct_address"], true);

    // Both preflight responses started with the same obsolete B1 snapshot.
    j.replace_observed(
        &r,
        b1.id,
        "stale",
        &invalidation(&r, "92", "filtered"),
        None,
        NOW + 2,
    )
    .unwrap();
    j.withhold_source(&r, b1.id, "deleted", None, NOW + 2)
        .unwrap();
    assert_eq!(j.parent_state(&r, "92").unwrap(), None);
    assert!(j.claim(&r, latest.id, NOW + 2).unwrap());
    j.accept(latest.id, "b2-receipt", NOW + 2).unwrap();
    j.enqueue(&r, "b2", &b2, NOW + 3).unwrap();
    assert!(j.peek(&r, NOW + 3).unwrap().is_none());
}

#[test]
fn rest_can_confirm_an_older_untimed_projection_or_replace_a_passive_update() {
    let (_root, j, r) = setup();
    let mut a = envelope(&r, "update", "93");
    a["text"] = "A".into();
    let mut b = a.clone();
    b["text"] = "B".into();
    j.enqueue(&r, "a", &a, NOW).unwrap();
    j.enqueue(&r, "b", &b, NOW).unwrap();
    let pending = head(&j, &r, NOW);
    j.replace_observed(&r, pending.id, "a", &a, None, NOW)
        .unwrap();
    let restored = head(&j, &r, NOW);
    assert_eq!(restored.body, a);
    let unavailable = invalidation(&r, "93", "unavailable");
    j.replace_observed(&r, restored.id, "unavailable", &unavailable, None, NOW)
        .unwrap();
    let gap = head(&j, &r, NOW);
    assert_eq!(gap.body, unavailable);
    let filtered = invalidation(&r, "93", "filtered");
    j.replace_observed(&r, gap.id, "filtered", &filtered, None, NOW)
        .unwrap();
    assert_eq!(row(&j, gap.id), Some(("superseded".into(), false)));
    assert_eq!(head(&j, &r, NOW).body, filtered);
}

#[test]
fn withheld_parent_visibility_survives_restart_without_an_extra_chat_event() {
    for reason in ["filtered", "unavailable", "deleted"] {
        let (root, j, r) = setup();
        j.enqueue(&r, "parent", &envelope(&r, "create", "94"), NOW)
            .unwrap();
        let parent = head(&j, &r, NOW);
        let mut child = envelope(&r, "create", "95");
        child["reply_to"] = "94".into();
        child["reply_context"] = json!({"state":"available", "text":"stale embedded quote"});
        j.enqueue(&r, "child", &child, NOW).unwrap();
        let t2 = "2026-01-01T00:00:02Z";
        j.withhold_source(
            &r,
            parent.id,
            reason,
            (reason != "deleted").then_some(t2),
            NOW + 1,
        )
        .unwrap();
        assert_eq!(row(&j, parent.id), Some(("discarded".into(), false)));
        drop(j);
        let j = Journal::open(&root.path().join("state")).unwrap();
        let next = head(&j, &r, NOW + 2);
        assert_eq!(next.body["message_id"], "95");
        assert_eq!(
            j.parent_state(&r, next.body["reply_to"].as_str().unwrap())
                .unwrap()
                .as_deref(),
            Some(reason)
        );
        assert!(j.claim(&r, next.id, NOW + 2).unwrap());
        j.accept(next.id, "child-receipt", NOW + 2).unwrap();
        let mut fresh = envelope(&r, "update", "94");
        fresh["edited_timestamp"] = "2026-01-01T00:00:01Z".into();
        j.enqueue(&r, "late", &fresh, NOW + 3).unwrap();
        assert!(j.peek(&r, NOW + 3).unwrap().is_none());
        fresh["edited_timestamp"] = "2026-01-01T00:00:03Z".into();
        j.enqueue(&r, "restored", &fresh, NOW + 4).unwrap();
        if reason == "deleted" {
            j.enqueue(&r, "delete", &envelope(&r, "delete", "94"), NOW + 5)
                .unwrap();
            assert!(j.peek(&r, NOW + 5).unwrap().is_none());
        } else {
            assert_eq!(head(&j, &r, NOW + 4).body, fresh);
            assert_eq!(j.parent_state(&r, "94").unwrap(), None);
        }
    }
}

#[test]
fn actual_delete_after_preflight_404_still_invalidates_previously_delivered_context_once() {
    let (_root, j, r) = setup();
    j.enqueue(&r, "original", &envelope(&r, "create", "96"), NOW)
        .unwrap();
    let first = head(&j, &r, NOW);
    assert!(j.claim(&r, first.id, NOW).unwrap());
    j.accept(first.id, "original-receipt", NOW).unwrap();
    j.enqueue(&r, "edit", &envelope(&r, "update", "96"), NOW + 1)
        .unwrap();
    j.withhold_source(&r, head(&j, &r, NOW + 1).id, "deleted", None, NOW + 1)
        .unwrap();
    assert!(j.peek(&r, NOW + 1).unwrap().is_none());
    let deleted = envelope(&r, "delete", "96");
    j.enqueue(&r, "delete", &deleted, NOW + 2).unwrap();
    let remove = head(&j, &r, NOW + 2);
    assert_eq!(remove.body, deleted);
    assert!(j.claim(&r, remove.id, NOW + 2).unwrap());
    j.accept(remove.id, "delete-receipt", NOW + 2).unwrap();
    j.enqueue(&r, "delete", &deleted, NOW + 3).unwrap();
    assert!(j.peek(&r, NOW + 3).unwrap().is_none());
}

#[test]
fn unseen_deletion_leaves_only_a_scoped_seven_day_tombstone() {
    let (root, j, r) = setup();
    j.note_unseen_delete(&r, "84", NOW).unwrap();
    j.note_unseen_delete(&r, "84", NOW + 1).unwrap();
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    assert_eq!(
        j.parent_state(&r, "84").unwrap().as_deref(),
        Some("deleted")
    );
    assert_eq!(
        j.parent_state(&route(&r.channel_id, 2), "84").unwrap(),
        None
    );
    assert!(j.admitted_author(&r, "84").unwrap().is_none());
    j.enqueue(&r, "late", &envelope(&r, "create", "84"), NOW + 1)
        .unwrap();
    assert!(j.peek(&r, NOW + 1).unwrap().is_none());
    j.maintain(NOW + RETENTION).unwrap();
    assert_eq!(j.parent_state(&r, "84").unwrap(), None);
}

#[test]
fn full_database_rejects_new_work_without_losing_the_committed_head() {
    let (_root, j, r) = setup();
    let first = envelope(&r, "create", "61");
    j.enqueue(&r, "v1", &first, NOW).unwrap();
    {
        let db = j.db().unwrap();
        let page_size: i64 = db
            .pragma_query_value(None, "page_size", |r| r.get(0))
            .unwrap();
        let cap: i64 = db
            .pragma_query_value(None, "max_page_count", |r| r.get(0))
            .unwrap();
        assert_eq!(page_size * cap, DATABASE_BYTES);
        let used: i64 = db
            .pragma_query_value(None, "page_count", |r| r.get(0))
            .unwrap();
        db.pragma_update(None, "max_page_count", used).unwrap();
    }
    let mut oversized = envelope(&r, "update", "61");
    oversized["text"] = "x".repeat(60 * 1024).into();
    let err = j.enqueue(&r, "v2", &oversized, NOW).unwrap_err();
    assert_eq!(
        err.downcast_ref::<rusqlite::Error>()
            .unwrap()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull)
    );
    assert_eq!(head(&j, &r, NOW).body, first);
}

#[test]
fn route_scope_is_immutable_and_replay_cannot_retarget_a_session() {
    let (_root, j, old) = setup();
    let new = route(&old.channel_id, 2);
    let sibling = route("8101", 3);
    let body = envelope(&old, "create", "91");
    j.enqueue(&old, "a", &body, NOW).unwrap();
    let id = head(&j, &old, NOW).id;
    assert!(j.enqueue(&sibling, "a", &body, NOW).is_err());
    let other_guild = Route {
        guild_id: "8001".into(),
        ..old.clone()
    };
    for r in [&new, &sibling, &other_guild] {
        assert!(!j.claim(r, id, NOW).unwrap());
        assert!(j.author(r, "91").unwrap().is_none());
        assert!(j.peek(r, NOW).unwrap().is_none());
    }
    j.enqueue(&new, "a", &body, NOW).unwrap();
    j.enqueue(&new, "b", &body, NOW).unwrap();
    assert!(j.peek(&new, NOW).unwrap().is_none());
    assert_eq!(head(&j, &old, NOW).body, body);
    j.enqueue(&new, "c", &envelope(&new, "create", "92"), NOW)
        .unwrap();
    assert_eq!(head(&j, &new, NOW).body["message_id"], "92");
    assert_eq!(j.author(&old, "91").unwrap().as_deref(), Some("8301"));
}

#[test]
fn only_one_caller_claims_the_fifo_head_and_retry_blocks_its_route() {
    let (_root, j, r) = setup();
    let j = Arc::new(j);
    let sibling = route("8101", 2);
    for msg in ["20", "10"] {
        j.enqueue(&r, "same", &envelope(&r, "create", msg), NOW)
            .unwrap();
    }
    j.enqueue(&sibling, "same", &envelope(&sibling, "create", "30"), NOW)
        .unwrap();
    let first = head(&j, &r, NOW);
    assert_eq!(first.body["message_id"], "20");
    assert!(!j.claim(&r, first.id + 1, NOW).unwrap());
    std::thread::scope(|s| {
        let threads: Vec<_> = (0..8)
            .map(|_| s.spawn(|| j.claim(&r, first.id, NOW).unwrap()))
            .collect();
        assert_eq!(
            threads
                .into_iter()
                .map(|t| t.join().unwrap() as usize)
                .sum::<usize>(),
            1
        );
    });
    assert!(j.peek(&r, NOW).unwrap().is_none());
    assert_eq!(head(&j, &sibling, NOW).body["message_id"], "30");
    j.settle(first.id, Delivery::Retry, NOW).unwrap();
    assert!(j.peek(&r, NOW).unwrap().is_none());
    assert!(!j.claim(&r, first.id, NOW).unwrap());
    assert_eq!(head(&j, &r, NOW + 1).id, first.id);
    assert!(j.claim(&r, first.id, NOW + 1).unwrap());
    j.settle(first.id, Delivery::Unknown, NOW + 1).unwrap();
    assert_eq!(row(&j, first.id), Some(("unknown".into(), false)));
    assert!(j.settle(first.id, Delivery::Retry, NOW + 1).is_err());
    assert_eq!(head(&j, &r, NOW + 1).body["message_id"], "10");
}

#[test]
fn restart_closes_only_in_flight_envelopes_and_retains_no_settled_text() {
    let (root, j, r) = setup();
    let dir = root.path().join("state");
    let mut first = envelope(&r, "create", "21");
    let marker = "PRIVATE-BODY-FIXTURE-".repeat(600);
    first["text"] = marker.clone().into();
    j.enqueue(&r, "v1", &first, NOW).unwrap();
    j.enqueue(&r, "v1", &envelope(&r, "update", "22"), NOW)
        .unwrap();
    let id = head(&j, &r, NOW).id;
    assert!(j.claim(&r, id, NOW).unwrap());
    drop(j);
    let j = Journal::open(&dir).unwrap();
    assert_eq!(row(&j, id), Some(("unknown".into(), false)));
    assert!(
        !fs::read(dir.join(DATABASE))
            .unwrap()
            .windows(60)
            .any(|b| b == &marker.as_bytes()[..60])
    );
    j.enqueue(&r, "v1", &first, NOW).unwrap();
    let next = head(&j, &r, NOW);
    assert_eq!(next.body["message_id"], "22");
    assert!(j.claim(&r, next.id, NOW).unwrap());
    j.settle(next.id, Delivery::Accepted, NOW).unwrap();
    assert_eq!(row(&j, next.id), Some(("accepted".into(), false)));
    let recovered_at: i64 = j
        .db()
        .unwrap()
        .query_row(
            "SELECT settled_at FROM envelopes WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    j.maintain(recovered_at + RETENTION).unwrap();
    assert_eq!(row(&j, id), None);
}

#[test]
fn expires_at_the_creation_boundary_and_maintenance_purges_the_idle_journal() {
    let (_root, j, r) = setup();
    let now = NOW + LIFETIME - 1;
    let body = envelope(&r, "create", "31");
    j.enqueue(&r, "v1", &body, now).unwrap();
    let id = head(&j, &r, now).id;
    assert!(!j.claim(&r, id, now + 1).unwrap());
    assert_eq!(row(&j, id), Some(("expired".into(), false)));
    j.enqueue(&r, "v2", &body, now + 2).unwrap();
    j.enqueue(&r, "stale", &envelope(&r, "create", "30"), now + 2)
        .unwrap();
    assert!(j.peek(&r, now + 2).unwrap().is_none());
    // Edits and deletions may concern old messages. Their queue age starts at intake.
    let update = envelope(&r, "update", "32");
    j.enqueue(&r, "v1", &update, now + 2).unwrap();
    let update_id = head(&j, &r, now + 2).id;
    j.maintain(now + 2 + LIFETIME).unwrap();
    assert_eq!(row(&j, update_id), Some(("expired".into(), false)));
    j.maintain(now + RETENTION).unwrap();
    assert!(j.author(&r, "31").unwrap().is_some());
    j.maintain(now + 1 + RETENTION).unwrap();
    assert!(j.author(&r, "31").unwrap().is_none());
    j.maintain(now + 2 + LIFETIME + RETENTION).unwrap();
    assert_eq!(row(&j, update_id), None);
    j.enqueue(&r, "v1", &update, now + 2 + LIFETIME + RETENTION)
        .unwrap();
    assert!(head(&j, &r, now + 2 + LIFETIME + RETENTION).id > update_id);
}

#[test]
fn overflow_settles_oldest_unsent_preserving_an_in_flight_head() {
    let (_root, j, r) = setup();
    let sibling = route("8101", 2);
    j.enqueue(&sibling, "v", &envelope(&sibling, "delete", "90"), NOW)
        .unwrap();
    j.enqueue(&r, "v", &envelope(&r, "delete", "1"), NOW)
        .unwrap();
    let first = head(&j, &r, NOW).id;
    assert!(j.claim(&r, first, NOW).unwrap());
    for i in 2..=BACKLOG + 1 {
        j.enqueue(&r, "v", &envelope(&r, "delete", &i.to_string()), NOW)
            .unwrap();
    }
    assert_eq!(row(&j, first), Some(("in_flight".into(), true)));
    assert_eq!(row(&j, first + 1), Some(("overflow".into(), false)));
    j.enqueue(&r, "v", &envelope(&r, "delete", "2"), NOW)
        .unwrap();
    assert_eq!(row(&j, first + 2), Some(("pending".into(), true)));
    j.settle(first, Delivery::Discard, NOW).unwrap();
    assert_eq!(head(&j, &r, NOW).body["message_id"], "3");
    assert_eq!(head(&j, &sibling, NOW).body["message_id"], "90");
}

#[test]
fn new_revisions_replace_only_unsent_text_and_preserve_passive_invalidations() {
    let (_root, j, r) = setup();
    let create = envelope(&r, "create", "41");
    j.enqueue(&r, "a", &create, NOW).unwrap();
    let id = head(&j, &r, NOW).id;
    let update = envelope(&r, "update", "41");
    // A full update can repeat a create while changing names or counters.
    j.enqueue(&r, "a", &update, NOW).unwrap();
    j.enqueue(&r, "duplicate create", &envelope(&r, "posted", "41"), NOW)
        .unwrap();
    assert!(j.claim(&r, id, NOW).unwrap());
    j.settle(id, Delivery::Accepted, NOW).unwrap();
    assert!(j.peek(&r, NOW).unwrap().is_none());
    j.enqueue(&r, "b", &update, NOW).unwrap();
    let edit_id = head(&j, &r, NOW).id;
    j.enqueue(&r, "c", &update, NOW).unwrap();
    assert_eq!(row(&j, edit_id), Some(("superseded".into(), false)));
    let latest = head(&j, &r, NOW).id;
    // Replays of older observations cannot remove the current pending edit.
    j.enqueue(&r, "b", &update, NOW).unwrap();
    assert_eq!(head(&j, &r, NOW).id, latest);
    let mut invalid = envelope(&r, "delete", "41");
    invalid["event"] = "update".into();
    invalid["context_state"] = "filtered".into();
    j.enqueue(&r, "filtered:d", &invalid, NOW).unwrap();
    assert!(!j.claim(&r, latest, NOW).unwrap());
    j.enqueue(&r, "e", &update, NOW).unwrap();
    j.enqueue(&r, "delete", &envelope(&r, "delete", "41"), NOW)
        .unwrap();
    let gap = head(&j, &r, NOW);
    assert_eq!(gap.body["context_state"], "filtered");
    assert!(j.claim(&r, gap.id, NOW).unwrap());
    j.settle(gap.id, Delivery::Accepted, NOW).unwrap();
    assert_eq!(head(&j, &r, NOW).body["event"], "delete");
    j.enqueue(&r, "late", &update, NOW).unwrap();
    j.enqueue(&r, "late", &create, NOW).unwrap();
    let deleted = head(&j, &r, NOW).id;
    assert!(j.claim(&r, deleted, NOW).unwrap());
    j.settle(deleted, Delivery::Accepted, NOW).unwrap();
    assert!(j.peek(&r, NOW).unwrap().is_none());
}

#[test]
fn later_invalidation_keeps_claimed_outcomes_and_prevents_retrying_obsolete_text() {
    for (delivery, state) in [
        (Delivery::Retry, "superseded"),
        (Delivery::Accepted, "accepted"),
        (Delivery::Unknown, "unknown"),
    ] {
        let (_root, j, r) = setup();
        j.enqueue(&r, "a", &envelope(&r, "create", "51"), NOW)
            .unwrap();
        let id = head(&j, &r, NOW).id;
        assert!(j.claim(&r, id, NOW).unwrap());
        j.enqueue(&r, "d", &envelope(&r, "delete", "51"), NOW)
            .unwrap();
        assert!(j.peek(&r, NOW).unwrap().is_none());
        j.settle(id, delivery, NOW).unwrap();
        assert_eq!(row(&j, id), Some((state.into(), false)));
        assert_eq!(head(&j, &r, NOW).body["event"], "delete");
    }
}

#[test]
fn pending_create_moves_to_latest_edit_position_with_current_classification() {
    let (root, j, r) = setup();
    let mut original = envelope(&r, "create", "71");
    original["is_direct_address"] = true.into();
    original["mentions"] = json!([{"id": "8400"}]);
    j.enqueue(&r, "original", &original, NOW).unwrap();
    let stale_peek = head(&j, &r, NOW);
    let mut edit = envelope(&r, "update", "71");
    edit["is_direct_address"] = true.into();
    edit["edited_timestamp"] = "2026-01-01T00:00:01Z".into();
    j.enqueue(&r, "first edit", &edit, NOW + 1).unwrap();
    assert!(!j.claim(&r, stale_peek.id, NOW + 1).unwrap());
    assert_eq!(head(&j, &r, NOW + 1).body["event"], "create");
    drop(j);
    let j = Journal::open(&root.path().join("state")).unwrap();
    let other = envelope(&r, "create", "72");
    j.enqueue(&r, "other", &other, NOW + 2).unwrap();
    let mut latest = edit.clone();
    latest["is_direct_address"] = false.into();
    latest["edited_timestamp"] = "2026-01-01T00:00:03Z".into();
    latest["display_name"] = "Current name".into();
    latest["text"] = "Corrected question".into();
    j.enqueue(&r, "latest edit", &latest, NOW + 3).unwrap();
    j.enqueue(&r, "original", &original, NOW + 4).unwrap();
    j.enqueue(&r, "first edit", &edit, NOW + 4).unwrap();
    j.enqueue(&r, "latest edit", &latest, NOW + 4).unwrap();

    let first = head(&j, &r, NOW + 4);
    assert_eq!(first.body, other);
    assert!(j.claim(&r, first.id, NOW + 4).unwrap());
    j.settle(first.id, Delivery::Accepted, NOW + 4).unwrap();
    let corrected = head(&j, &r, NOW + 4);
    latest["event"] = "create".into();
    assert_eq!(corrected.body, latest);
    assert!(j.claim(&r, corrected.id, NOW + 4).unwrap());
    j.settle(corrected.id, Delivery::Accepted, NOW + 4).unwrap();
    assert!(j.peek(&r, NOW + 4).unwrap().is_none());
}

#[test]
fn replacement_inherits_original_expiry_and_a_known_unsent_backoff() {
    let (_root, j, r) = setup();
    let near_expiry = NOW + LIFETIME - 2;
    j.enqueue(&r, "original", &envelope(&r, "create", "73"), near_expiry)
        .unwrap();
    let id = head(&j, &r, near_expiry).id;
    assert!(j.claim(&r, id, near_expiry).unwrap());
    j.settle(id, Delivery::Retry, near_expiry).unwrap();
    let mut edit = envelope(&r, "update", "73");
    // A later timestamp in the replacement must never extend an admitted target.
    edit["timestamp"] = "2026-01-02T00:00:00Z".into();
    j.enqueue(&r, "edited", &edit, near_expiry).unwrap();
    assert!(j.peek(&r, near_expiry).unwrap().is_none());
    let corrected = head(&j, &r, near_expiry + 1);
    assert_eq!(corrected.body["event"], "create");
    assert!(!j.claim(&r, corrected.id, NOW + LIFETIME).unwrap());
    j.enqueue(&r, "edited again", &edit, NOW + LIFETIME)
        .unwrap();
    assert_eq!(head(&j, &r, NOW + LIFETIME).body["event"], "update");
}

#[test]
fn edits_after_claim_acceptance_or_unknown_outcome_stay_passive() {
    for outcome in [Some(Delivery::Accepted), Some(Delivery::Unknown), None] {
        let (_root, j, r) = setup();
        j.enqueue(&r, "original", &envelope(&r, "create", "74"), NOW)
            .unwrap();
        let id = head(&j, &r, NOW).id;
        assert!(j.claim(&r, id, NOW).unwrap());
        if let Some(outcome) = outcome {
            j.settle(id, outcome, NOW).unwrap();
        }
        let edit = envelope(&r, "update", "74");
        j.enqueue(&r, "edited", &edit, NOW + 1).unwrap();
        if outcome.is_none() {
            assert!(j.peek(&r, NOW + 1).unwrap().is_none());
            j.settle(id, Delivery::Retry, NOW + 1).unwrap();
        }
        assert_eq!(head(&j, &r, NOW + 1).body, edit);
    }
}

#[test]
fn removed_or_ineligible_creates_cannot_lend_reply_eligibility_to_an_edit() {
    let (_root, j, r) = setup();
    let mut invalid = envelope(&r, "delete", "75");
    invalid["event"] = "update".into();
    invalid["context_state"] = "filtered".into();
    j.enqueue(&r, "original", &envelope(&r, "create", "75"), NOW)
        .unwrap();
    j.enqueue(&r, "filtered", &invalid, NOW).unwrap();
    let gap = head(&j, &r, NOW);
    j.enqueue(&r, "edited", &envelope(&r, "update", "75"), NOW)
        .unwrap();
    assert!(j.claim(&r, gap.id, NOW).unwrap());
    j.settle(gap.id, Delivery::Accepted, NOW).unwrap();
    assert_eq!(head(&j, &r, NOW).body["event"], "update");

    let new = route(&r.channel_id, 2);
    j.enqueue(&r, "original", &envelope(&r, "create", "76"), NOW)
        .unwrap();
    let edit = envelope(&new, "update", "76");
    j.enqueue(&new, "edited", &edit, NOW).unwrap();
    assert_eq!(head(&j, &new, NOW).body, edit);

    for (key, value) in [
        ("author_is_bot", json!(true)),
        ("type", json!(6)),
        ("author_id", json!("8999")),
    ] {
        let (_root, j, r) = setup();
        let mut create = envelope(&r, "create", "77");
        create[key] = value;
        j.enqueue(&r, "original", &create, NOW).unwrap();
        let edit = envelope(&r, "update", "77");
        j.enqueue(&r, "edited", &edit, NOW).unwrap();
        assert_eq!(head(&j, &r, NOW).body, edit);
    }
}
