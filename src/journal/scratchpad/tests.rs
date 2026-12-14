use super::*;
use crate::journal::tests::{envelope, setup};
use std::sync::{Arc, Barrier};
use uuid::Uuid;

const NOW: i64 = 1_767_225_600;
const AUTHOR: &str = "8301";
const BOT: &str = "8401";
const SEND: &str = "00000000-0000-4000-8000-000000000001";
const NOTE: &str = "00000000-0000-4000-8000-000000000002";
const REV: &str = "original-revision";

fn confirm_reply(j: &Journal, r: &Route, source: &str, send: &str, post: &str, bot: &str) {
    j.enqueue(r, REV, &envelope(r, "create", source), NOW)
        .unwrap();
    assert!(
        j.reserve_send(r, source, send, "reply", NOW)
            .unwrap()
            .is_none()
    );
    assert!(j.start_post(r, source, send, REV, None, NOW).unwrap());
    let mut posted = envelope(r, "posted", post);
    posted["author_id"] = bot.into();
    posted["type"] = 19.into();
    posted["reply_to"] = source.into();
    assert_eq!(
        j.record_post(r, "receipt", &posted, Some(send), NOW)
            .unwrap()["state"],
        "posted"
    );
}

fn add(person: Option<&str>) -> Mutation {
    Mutation::Add {
        kind: "decision".into(),
        text: "use the smaller queue".into(),
        person_id: person.map(String::from),
    }
}

fn apply(j: &Journal, r: &Route, note: &str, change: Mutation, now: i64) -> Value {
    j.apply_note(r, "30", SEND, note, AUTHOR, REV, change, now)
        .unwrap()
}

#[test]
fn only_a_linked_ordinary_reply_and_the_current_live_author_revision_authorize_changes() {
    let (_dir, j, r) = setup();
    j.enqueue(&r, REV, &envelope(&r, "create", "30"), NOW)
        .unwrap();
    let mut passive = envelope(&r, "posted", "90");
    passive["author_id"] = BOT.into();
    passive["type"] = 19.into();
    passive["reply_to"] = "30".into();
    j.record_post(&r, "passive", &passive, None, NOW).unwrap();
    for phase in ["silent", "reserved", "started", "unknown"] {
        match phase {
            "reserved" => {
                j.reserve_send(&r, "30", SEND, "reply", NOW).unwrap();
            }
            "started" => {
                assert!(j.start_post(&r, "30", SEND, REV, None, NOW).unwrap());
            }
            "unknown" => {
                j.finish_send(&r, SEND, &json!({"state":"unknown"}), NOW)
                    .unwrap();
            }
            _ => {}
        }
        assert_eq!(apply(&j, &r, NOTE, add(None), NOW), refused("unavailable"));
        assert!(j.note_reply_author(&r, "30", SEND, NOW).unwrap().is_none());
    }
    passive["message_id"] = "91".into();
    j.record_post(&r, "confirmed", &passive, Some(SEND), NOW)
        .unwrap();
    assert_eq!(
        j.note_reply_author(&r, "30", SEND, NOW).unwrap().as_deref(),
        Some(BOT)
    );
    assert_eq!(
        j.apply_note(&r, "99", SEND, NOTE, AUTHOR, REV, add(None), NOW)
            .unwrap(),
        refused("unavailable")
    );
    assert_eq!(
        j.apply_note(&r, "30", SEND, NOTE, "8888", REV, add(None), NOW)
            .unwrap(),
        refused("stale")
    );
    assert_eq!(
        j.apply_note(&r, "30", SEND, NOTE, AUTHOR, "old", add(None), NOW)
            .unwrap(),
        refused("stale")
    );
    assert_eq!(
        apply(&j, &r, NOTE, add(Some("8888")), NOW),
        refused("invalid")
    );
    assert_eq!(
        apply(&j, &r, NOTE, add(None), NOW),
        json!({"state":"added","note_id":NOTE})
    );
    assert_eq!(
        apply(&j, &r, NOTE, Mutation::Pin, NOW + LIFETIME),
        refused("expired")
    );
}

#[test]
fn a_refused_draft_or_a_confirmed_standalone_cannot_authorize_a_note() {
    let (_dir, j, r) = setup();
    assert!(j.offer_proactive(&r, SEND, None, 0, NOW).unwrap());
    assert_eq!(
        j.reserve_proactive(&r, SEND, "standalone", NOW).unwrap(),
        ProactiveReservation::Claimed { latest: None },
    );
    assert!(j.start_proactive_post(&r, SEND, NOW).unwrap());
    let mut post = envelope(&r, "posted", "90");
    post["author_id"] = BOT.into();
    post["reply_to"] = Value::Null;
    assert_eq!(
        j.record_post(&r, "standalone", &post, Some(SEND), NOW)
            .unwrap()["state"],
        "posted"
    );
    j.enqueue(&r, REV, &envelope(&r, "create", "30"), NOW)
        .unwrap();
    assert_eq!(apply(&j, &r, NOTE, add(None), NOW), refused("unavailable"));
    let cancelled = Uuid::from_u128(82).to_string();
    j.reserve_send(&r, "30", &cancelled, "draft", NOW).unwrap();
    j.finish_send(&r, &cancelled, &refused("stale"), NOW)
        .unwrap();
    assert_eq!(
        j.apply_note(&r, "30", &cancelled, NOTE, AUTHOR, REV, add(None), NOW)
            .unwrap(),
        refused("unavailable"),
    );
    assert!(j.note_candidates(&r, &[], NOW).unwrap().is_empty());
}

#[test]
fn validation_counts_scalars_and_rejects_empty_or_multiline_notes() {
    assert!(valid_note_text(&"📝".repeat(300)));
    assert!(!valid_note_text(&"📝".repeat(301)));
    for text in [
        "",
        "  ",
        "a\nb",
        "a\rb",
        "a\u{85}b",
        "a\u{2028}b",
        "a\u{2029}b",
        "a\0b",
    ] {
        assert!(!valid_note_text(text));
    }
}

#[test]
fn restart_upgrade_and_retention_preserve_pin_and_exact_source_without_extending_other_notes() {
    let (dir, j, r) = setup();
    confirm_reply(&j, &r, "30", SEND, "90", BOT);
    j.db().unwrap().execute_batch(
        "DROP TABLE scratchpad_notes; ALTER TABLE reply_targets DROP COLUMN note_revoked_id; PRAGMA user_version=3;"
    ).unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert!(j.note_candidates(&r, &[AUTHOR], NOW).unwrap().is_empty());
    let second = Uuid::from_u128(3).to_string();
    for note in [NOTE, &second] {
        assert_eq!(apply(&j, &r, note, add(None), NOW)["state"], "added");
    }
    let send = Uuid::from_u128(4).to_string();
    confirm_reply(&j, &r, "31", &send, "92", BOT);
    assert_eq!(
        j.apply_note(&r, "31", &send, NOTE, AUTHOR, REV, Mutation::Pin, NOW)
            .unwrap(),
        json!({"state":"pinned","note_id":NOTE})
    );
    let both = j.note_candidates(&r, &[], NOW).unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[0].note_id, NOTE);
    assert!(both[0].pinned);
    assert_eq!(both[1].expires_at, Some(NOW + RETENTION));
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let later = NOW + 2 * RETENTION + 1;
    j.maintain(later).unwrap();
    let remaining = j.confirm_notes(&r, &both, later).unwrap();
    assert_eq!(remaining, &both[..1]);
    assert_eq!(remaining[0].source_message_id, "30");
    assert_eq!(remaining[0].source_revision, REV);
    assert_eq!(remaining[0].expires_at, None);
    j.note_unseen_delete(&r, "30", later).unwrap();
    assert!(j.confirm_notes(&r, &remaining, later).unwrap().is_empty());
}

#[test]
fn notes_stay_with_their_route_person_and_credential() {
    let (_dir, j, r) = setup();
    confirm_reply(&j, &r, "30", SEND, "90", BOT);
    assert_eq!(
        apply(&j, &r, NOTE, add(Some(AUTHOR)), NOW)["state"],
        "added"
    );
    let candidates = j.note_candidates(&r, &["92", AUTHOR], NOW).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].person_id.as_deref(), Some(AUTHOR));
    assert!(j.note_candidates(&r, &["92"], NOW).unwrap().is_empty());
    let other_routes = [
        Route {
            guild_id: "8900".into(),
            ..r.clone()
        },
        Route {
            channel_id: "8200".into(),
            ..r.clone()
        },
        Route {
            session_id: Uuid::from_u128(2),
            ..r.clone()
        },
    ];
    for (index, other) in other_routes.into_iter().enumerate() {
        let send = Uuid::from_u128(100 + index as u128).to_string();
        let source = "31";
        confirm_reply(&j, &other, source, &send, "91", BOT);
        assert_eq!(
            j.apply_note(
                &other,
                source,
                &send,
                NOTE,
                AUTHOR,
                REV,
                Mutation::Resolve,
                NOW
            )
            .unwrap(),
            refused("unavailable")
        );
        assert_eq!(
            j.apply_note(
                &other,
                source,
                &send,
                NOTE,
                AUTHOR,
                REV,
                add(Some(AUTHOR)),
                NOW
            )
            .unwrap(),
            refused("invalid")
        );
        assert!(
            j.note_candidates(&other, &[AUTHOR], NOW)
                .unwrap()
                .is_empty()
        );
        assert!(
            j.confirm_notes(&other, &candidates, NOW)
                .unwrap()
                .is_empty()
        );
        assert!(j.note_for_pin(&other, NOTE, NOW).unwrap().is_none());
    }
    let other_bot = Uuid::from_u128(89).to_string();
    confirm_reply(&j, &r, "41", &other_bot, "99", "8888");
    for change in [Mutation::Pin, Mutation::Resolve] {
        assert_eq!(
            j.apply_note(&r, "41", &other_bot, NOTE, AUTHOR, REV, change, NOW)
                .unwrap(),
            refused("unavailable")
        );
    }
    assert_eq!(j.confirm_notes(&r, &candidates, NOW).unwrap(), candidates);
}

#[test]
fn concurrent_adds_deduplicate_and_resolution_cannot_be_replayed_as_creation() {
    let (_dir, j, r) = setup();
    let j = Arc::new(j);
    let barrier = Arc::new(Barrier::new(8));
    confirm_reply(&j, &r, "30", SEND, "90", BOT);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                barrier.wait();
                assert_eq!(
                    apply(&j, &r, NOTE, add(None), NOW),
                    json!({"state":"added","note_id":NOTE})
                );
            });
        }
    });
    let pending = j.note_candidates(&r, &[AUTHOR], NOW).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        apply(&j, &r, NOTE, add(Some(AUTHOR)), NOW),
        refused("invalid")
    );
    for _ in 0..2 {
        assert_eq!(
            apply(&j, &r, NOTE, Mutation::Resolve, NOW),
            json!({"state":"resolved","note_id":NOTE})
        );
    }
    assert_eq!(apply(&j, &r, NOTE, add(None), NOW), refused("invalid"));
    assert_eq!(
        apply(&j, &r, NOTE, Mutation::Pin, NOW),
        refused("unavailable")
    );
    assert!(j.confirm_notes(&r, &pending, NOW).unwrap().is_empty());
    let scrubbed: bool = j.db().unwrap().query_row(
        "SELECT text IS NULL AND resolve_send_id=?1 AND resolve_reply_to='30' FROM scratchpad_notes WHERE note_id=?2",params![SEND,NOTE],|r|r.get(0)
    ).unwrap();
    assert!(scrubbed);
}

#[test]
fn equal_time_observations_rest_withdrawals_and_replays_cannot_restore_a_pin() {
    for event in [
        "delete",
        "filtered",
        "edit",
        "forward",
        "withhold",
        "rest",
        "conflicting-create",
    ] {
        let (_dir, j, r) = setup();
        confirm_reply(&j, &r, "30", SEND, "90", BOT);
        assert_eq!(apply(&j, &r, NOTE, add(None), NOW)["state"], "added");
        assert_eq!(apply(&j, &r, NOTE, Mutation::Pin, NOW)["state"], "pinned");
        let pending = j.note_candidates(&r, &[], NOW).unwrap();
        let mut update = envelope(&r, "update", "30");
        match event {
            "delete" => j
                .enqueue(&r, "deleted", &envelope(&r, "delete", "30"), NOW)
                .unwrap(),
            "filtered" => {
                update["context_state"] = "filtered".into();
                j.enqueue(&r, "blocked", &update, NOW).unwrap();
            }
            "edit" => j.enqueue(&r, "changed", &update, NOW).unwrap(),
            "forward" => {
                update["reference_kind"] = "forward".into();
                j.enqueue(&r, REV, &update, NOW).unwrap();
            }
            "withhold" => j
                .withhold_source(
                    &r,
                    j.peek(&r, NOW).unwrap().unwrap().id,
                    "filtered",
                    None,
                    NOW,
                )
                .unwrap(),
            "rest" => j.withdraw_note_source(&r, &pending[0], NOW).unwrap(),
            _ => j
                .enqueue(&r, "changed", &envelope(&r, "create", "30"), NOW)
                .unwrap(),
        }
        j.enqueue(&r, REV, &envelope(&r, "create", "30"), NOW)
            .unwrap();
        assert!(
            j.confirm_notes(&r, &pending, NOW).unwrap().is_empty(),
            "{event}"
        );
        for id in [NOTE, &Uuid::from_u128(6).to_string()] {
            assert_eq!(
                apply(&j, &r, id, add(None), NOW)["state"],
                "refused",
                "{event}"
            );
        }
        assert!(j.note_candidates(&r, &[AUTHOR], NOW).unwrap().is_empty());
    }
}

#[test]
fn a_stale_withheld_create_does_not_revoke_a_newer_source_even_after_history_expires() {
    let (_dir, j, r) = setup();
    let edited = "2026-01-01T00:00:00.000002Z";
    let older = "2025-12-31T16:00:00.000001-08:00";
    let mut source = envelope(&r, "create", "30");
    source["edited_timestamp"] = edited.into();
    j.enqueue(&r, REV, &source, NOW).unwrap();
    confirm_reply(&j, &r, "30", SEND, "90", BOT);
    assert_eq!(apply(&j, &r, NOTE, add(None), NOW)["state"], "added");
    j.withdraw_scratchpad_message(&r, "30", Some(older), NOW)
        .unwrap();
    assert_eq!(apply(&j, &r, NOTE, Mutation::Pin, NOW)["state"], "pinned");
    let pinned = j.note_candidates(&r, &[], NOW).unwrap();
    j.maintain(NOW + LIFETIME).unwrap();
    let later = NOW + LIFETIME + RETENTION;
    j.maintain(later).unwrap();
    assert!(j.admitted_author(&r, "30").unwrap().is_none());
    j.withdraw_scratchpad_message(&r, "30", Some(older), later)
        .unwrap();
    assert_eq!(j.confirm_notes(&r, &pinned, later).unwrap(), pinned);
    j.withdraw_scratchpad_message(&r, "30", Some(edited), later)
        .unwrap();
    assert!(j.confirm_notes(&r, &pinned, later).unwrap().is_empty());
}

#[test]
fn capacity_refuses_without_eviction_and_the_candidate_order_is_bounded_and_stable() {
    let (_dir, j, r) = setup();
    confirm_reply(&j, &r, "30", SEND, "90", BOT);
    let ids: Vec<_> = (1..=PAD_LIMIT + 1)
        .map(|i| Uuid::from_u128(i as u128).to_string())
        .collect();
    for id in &ids[..PAD_LIMIT as usize] {
        assert_eq!(apply(&j, &r, id, add(None), NOW)["state"], "added");
    }
    let extra = ids.last().unwrap();
    assert_eq!(apply(&j, &r, extra, add(None), NOW), refused("unavailable"));
    assert_eq!(
        apply(&j, &r, extra, add(Some(AUTHOR)), NOW)["state"],
        "added"
    );
    let before_pin = j.note_candidates(&r, &[], NOW).unwrap();
    assert_eq!(before_pin.len(), CANDIDATES);
    assert_eq!(before_pin[0].note_id, ids[19]);
    assert_eq!(
        apply(&j, &r, &ids[0], Mutation::Pin, NOW)["state"],
        "pinned"
    );
    assert_eq!(j.note_candidates(&r, &[], NOW).unwrap()[0].note_id, ids[0]);
    // Fill the bounded replay budget with text-free tombstones.
    j.db()
        .unwrap()
        .execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
         INSERT INTO scratchpad_notes(note_id,guild_id,channel_id,session_id,source_message_id,
            source_revision,source_author_id,bot_id,kind,add_send_id,added_at,retired_at,state)
         SELECT 'old-'||i,'1','2','x','3','r','4','5','note','s',?2,?2,'resolved' FROM n",
            params![ROW_LIMIT - PAD_LIMIT - 1, NOW],
        )
        .unwrap();
    assert_eq!(
        apply(
            &j,
            &r,
            &Uuid::from_u128(80).to_string(),
            add(Some(AUTHOR)),
            NOW
        ),
        refused("unavailable")
    );
    assert_eq!(j.note_candidates(&r, &[], NOW).unwrap()[0].note_id, ids[0]);
}
