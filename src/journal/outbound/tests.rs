use super::*;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::TempDir;

const NOW: i64 = 1_767_225_600;
const FIRST: &str = "00000000-0000-4000-8000-000000000001";
const SECOND: &str = "00000000-0000-4000-8000-000000000002";
const THIRD: &str = "00000000-0000-4000-8000-000000000003";

fn setup() -> (TempDir, Journal, Route) {
    let root = tempfile::tempdir().unwrap();
    let journal = Journal::open(&root.path().join("state")).unwrap();
    (
        root,
        journal,
        Route {
            guild_id: "10".into(),
            channel_id: "20".into(),
            session_id: Uuid::from_u128(1),
            intake_mode: Default::default(),
        },
    )
}

fn body(route: &Route, id: &str, event: &str, bot: bool) -> Value {
    json!({"v":1, "guild_id":route.guild_id, "channel_id":route.channel_id, "message_id":id,
        "event":event, "author_id":if bot {"40"} else {"41"}, "author_is_bot":bot,
        "timestamp":"2026-01-01T00:00:00Z", "type":if bot {19} else {0}, "text":"exact☃\ntext",
        "reply_to":if bot {Some("30")} else {None}, "is_direct_address":false, "is_owner_message":false})
}

fn admit(j: &Journal, r: &Route) {
    j.enqueue(r, "original", &body(r, "30", "create", false), NOW)
        .unwrap();
}

fn reserve(j: &Journal, r: &Route, id: &str) {
    assert_eq!(j.reserve_send(r, "30", id, "digest", NOW).unwrap(), None);
}

fn start(j: &Journal, r: &Route, id: &str) {
    reserve(j, r, id);
    assert!(j.start_post(r, "30", id, "original", None, NOW).unwrap());
}

fn settle_head(j: &Journal, r: &Route) {
    let head = j.peek(r, NOW).unwrap().unwrap();
    assert!(j.claim(r, head.id, NOW).unwrap());
    j.accept(head.id, "accepted", NOW).unwrap();
}

#[test]
fn a_passive_bot_or_an_edit_cannot_grant_a_target() {
    let (_dir, j, r) = setup();
    j.enqueue(&r, "edit", &body(&r, "29", "update", false), NOW)
        .unwrap();
    j.enqueue(&r, "old", &body(&r, "29", "create", false), NOW)
        .unwrap();
    assert_eq!(j.target_state(&r, "29", NOW).unwrap(), "unavailable");
    let mut bot = body(&r, "28", "create", true);
    bot["reply_to"] = Value::Null;
    j.enqueue(&r, "bot", &bot, NOW).unwrap();
    assert_eq!(j.target_state(&r, "28", NOW).unwrap(), "unavailable");
    admit(&j, &r);
    let remap = Route {
        session_id: Uuid::from_u128(2),
        ..r.clone()
    };
    assert!(!j.target_matches(&remap, "30", "original", NOW).unwrap());
    assert!(j.target_matches(&r, "30", "original", NOW).unwrap());
    let mut update = body(&r, "30", "update", false);
    update["timestamp"] = "2026-01-01T03:00:00Z".into();
    j.enqueue(&r, "corrected", &update, NOW + 1).unwrap();
    assert!(!j.target_matches(&r, "30", "original", NOW + 1).unwrap());
    assert!(j.target_matches(&r, "30", "corrected", NOW + 1).unwrap());
    assert_eq!(j.target_state(&r, "30", NOW + LIFETIME).unwrap(), "expired");
}

#[test]
fn edit_after_delivery_or_post_start_invalidates_eligibility() {
    for claimed in [true, false] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        if claimed {
            settle_head(&j, &r);
        } else {
            start(&j, &r, FIRST);
        }
        j.enqueue(&r, "edit", &body(&r, "30", "update", false), NOW + 1)
            .unwrap();
        assert_eq!(j.target_state(&r, "30", NOW + 1).unwrap(), "stale");
        assert!(!j.target_matches(&r, "30", "edit", NOW + 1).unwrap());
    }
}

#[test]
fn overflow_deletion_and_filter_disable_the_final_post_transition() {
    for reason in ["expired", "deleted", "filtered"] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        reserve(&j, &r, FIRST);
        match reason {
            "expired" => {
                for i in 100..100 + BACKLOG {
                    j.enqueue(&r, "item", &body(&r, &i.to_string(), "create", false), NOW)
                        .unwrap();
                }
            }
            "deleted" => j.note_unseen_delete(&r, "30", NOW).unwrap(),
            _ => {
                let head = j.peek(&r, NOW).unwrap().unwrap();
                j.withhold_source(&r, head.id, reason, None, NOW).unwrap();
            }
        }
        assert_eq!(j.target_state(&r, "30", NOW).unwrap(), reason);
        assert!(
            !j.start_post(&r, "30", FIRST, "original", None, NOW)
                .unwrap()
        );
    }
}

#[test]
fn migration_does_not_turn_an_old_queue_or_an_edit_into_authority() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    // Recreate the previous schema while preserving its original pending row.
    j.db()
        .unwrap()
        .execute_batch(
            "DROP TABLE outbound_entries; DROP TABLE reply_targets; PRAGMA user_version=0;",
        )
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    admit(&j, &r);
    assert_eq!(j.target_state(&r, "30", NOW).unwrap(), "unavailable");
    let head = j.peek(&r, NOW).unwrap().unwrap();
    j.replace_observed(
        &r,
        head.id,
        "edit",
        &body(&r, "30", "update", false),
        None,
        NOW,
    )
    .unwrap();
    assert!(!j.target_matches(&r, "30", "edit", NOW).unwrap());
}

#[test]
fn restart_reconciles_only_dispatched_attempts_and_retains_unknowns() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    reserve(&j, &r, FIRST);
    start(&j, &r, SECOND);
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.reserve_send(&r, "30", FIRST, "digest", NOW)
            .unwrap()
            .unwrap(),
        json!({"state":"refused","reason":"interrupted_before_post"})
    );
    assert_eq!(
        j.reserve_send(&r, "30", SECOND, "digest", NOW)
            .unwrap()
            .unwrap(),
        json!({"state":"unknown"})
    );
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    j.maintain(wall + RETENTION + 1).unwrap();
    let rows = j.entries(&r, "30", 0, 50).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, json!({"state":"unknown","send_id":SECOND}));
}

#[test]
fn image_digest_commits_with_dispatch_and_survives_restart_and_receipt_linkage() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    reserve(&j, &r, FIRST);
    reserve(&j, &r, SECOND);
    let hash = [0xabu8; 32];
    assert!(
        !j.start_post(&r, "30", FIRST, "other revision", Some(&hash), NOW)
            .unwrap()
    );
    assert!(
        j.start_post(&r, "30", SECOND, "original", Some(&hash), NOW)
            .unwrap()
    );
    assert!(j.post_rejected(&r, SECOND, NOW).unwrap());
    assert!(
        !j.start_post(&r, "30", SECOND, "original", Some(&[1; 32]), NOW)
            .unwrap()
    );
    assert!(
        j.start_post(&r, "30", SECOND, "original", Some(&hash), NOW)
            .unwrap()
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let rows = j.entries(&r, "30", 0, 10).unwrap();
    assert_eq!(
        rows[0].1,
        json!({"state":"refused","reason":"interrupted_before_post","send_id":FIRST})
    );
    assert_eq!(
        rows[1].1,
        json!({"state":"unknown","send_id":SECOND,"attachment_sha256":"ab".repeat(32)})
    );
    let mut post = body(&r, "50", "posted", true);
    post["attachments"] =
        json!([{"id":"60","filename":"image.png","size":70,"content_type":"image/png"}]);
    j.record_post(&r, "image", &post, Some(SECOND), NOW)
        .unwrap();
    let rows = j.entries(&r, "30", 0, 10).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].1["attachment_sha256"], "ab".repeat(32));
    assert_eq!(rows[1].1["attachments"], post["attachments"]);
    assert_eq!(rows[1].1["message_id"], "50");
}

#[test]
fn version_one_text_reservations_survive_the_image_migration() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    start(&j, &r, FIRST);
    j.db()
        .unwrap()
        .execute_batch(
            "ALTER TABLE outbound_entries DROP COLUMN attachment_sha256; PRAGMA user_version=1;",
        )
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.reserve_send(&r, "30", FIRST, "digest", NOW).unwrap(),
        Some(json!({"state":"unknown"}))
    );
    assert_eq!(
        j.entries(&r, "30", 0, 10).unwrap()[0].1,
        json!({"state":"unknown","send_id":FIRST})
    );
}

#[test]
fn racing_reservations_have_one_owner_and_compare_all_arguments() {
    let (_dir, j, r) = setup();
    let j = Arc::new(j);
    let gate = Barrier::new(8);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    gate.wait();
                    j.reserve_send(&r, "30", FIRST, "digest", NOW).unwrap()
                })
            })
            .collect();
        let states: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        assert_eq!(states.iter().filter(|v| v.is_none()).count(), 1);
        assert!(
            states
                .iter()
                .flatten()
                .all(|v| v == &json!({"state":"pending"}))
        );
    });
    let other = Route {
        session_id: Uuid::from_u128(2),
        ..r.clone()
    };
    for (route, parent, digest) in [
        (&r, "31", "digest"),
        (&other, "30", "digest"),
        (&r, "30", "different"),
    ] {
        assert_eq!(
            j.reserve_send(route, parent, FIRST, digest, NOW)
                .unwrap()
                .unwrap()["state"],
            "refused"
        );
        assert!(
            j.entries(route, parent, 0, 50)
                .unwrap()
                .iter()
                .all(|(_, v)| v.get("text").is_none())
        );
    }
}

#[test]
fn http_and_gateway_share_one_receipt_and_echo_even_without_a_nonce() {
    for gateway_first in [true, false] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        settle_head(&j, &r);
        // The echo carries a file, so the attempt must have staged it.
        reserve(&j, &r, FIRST);
        assert!(
            j.start_post(&r, "30", FIRST, "original", Some(&[2; 32]), NOW)
                .unwrap()
        );
        let mut post = body(&r, "50", "posted", true);
        post["attachments"] = json!([{"id":"60","filename":"image.png","size":70,"width":124}]);
        let ids = if gateway_first {
            [None, Some(FIRST)]
        } else {
            [Some(FIRST), None]
        };
        for id in ids {
            let result = j.record_post(&r, "own", &post, id, NOW).unwrap();
            assert_eq!(result["text"], post["text"]);
            assert_eq!(result["reply_to"], "30");
            assert_eq!(result["attachments"], post["attachments"]);
        }
        let rows = j.entries(&r, "30", 0, 50).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1["send_id"], FIRST);
        assert_eq!(rows[0].1["message_id"], "50");
        assert_eq!(
            j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
                .unwrap()["state"],
            "posted"
        );
        assert_eq!(j.peek(&r, NOW).unwrap().unwrap().body, post);
        settle_head(&j, &r);
        assert!(j.peek(&r, NOW).unwrap().is_none());
    }
}

#[test]
fn verified_text_replaces_only_an_unchanged_visible_passive_create() {
    for change in ["none", "edited", "filtered", "deleted"] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        settle_head(&j, &r);
        start(&j, &r, FIRST);
        let verified = body(&r, "50", "posted", true);
        let mut passive = verified.clone();
        passive["attachments"] = json!([{"id":"60","filename":"notes.txt","size":1}]);
        j.record_post(&r, "passive", &passive, None, NOW).unwrap();
        if change != "none" {
            let mut update = body(&r, "50", "update", true);
            match change {
                "edited" => update["text"] = "corrected".into(),
                "filtered" => {
                    update.as_object_mut().unwrap().remove("text");
                    update["context_state"] = "filtered".into();
                }
                _ => update["event"] = "delete".into(),
            }
            j.record_change(&r, change, &update, NOW + 1).unwrap();
        }
        let result = j
            .record_post(&r, "verified", &verified, Some(FIRST), NOW + 2)
            .unwrap();
        let rows = j.entries(&r, "30", 0, 50).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1["send_id"], FIRST);
        assert!(rows[0].1.get("attachments").is_none());
        assert!(result.get("attachments").is_none());
        match change {
            "none" => assert_eq!(result["text"], verified["text"]),
            "edited" => assert_eq!(result["text"], "corrected"),
            _ => {
                assert_eq!(result["context_state"], change);
                assert!(result.get("text").is_none());
            }
        }
        let echo = j.peek(&r, NOW + 2).unwrap().unwrap().body;
        assert_eq!(echo, posted_identity(false));
    }
}

#[test]
fn a_known_rejection_cannot_link_an_attempt_to_a_later_post() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    start(&j, &r, FIRST);
    let refused = json!({"state":"refused", "reason":"forbidden"});
    assert_eq!(j.finish_send(&r, FIRST, &refused, NOW).unwrap(), refused);
    let post = body(&r, "50", "posted", true);
    j.record_post(&r, "own", &post, Some(FIRST), NOW).unwrap();
    assert_eq!(
        j.reserve_send(&r, "30", FIRST, "digest", NOW).unwrap(),
        Some(refused)
    );
    let rows = j.entries(&r, "30", 0, 2).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].1["message_id"], "50");
    assert!(rows[1].1.get("send_id").is_none());
}

#[test]
fn unrelated_receipts_never_resolve_an_unknown_or_unstarted_attempt() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    start(&j, &r, FIRST);
    j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
        .unwrap();
    reserve(&j, &r, SECOND);
    start(&j, &r, THIRD);
    let post = body(&r, "50", "posted", true);
    for (id, nonce) in [("50", None), ("51", Some(SECOND)), ("52", Some(THIRD))] {
        let mut post = post.clone();
        post["message_id"] = id.into();
        j.record_post(&r, "own", &post, nonce, NOW).unwrap();
    }
    let remap = Route {
        session_id: Uuid::from_u128(99),
        ..r.clone()
    };
    j.record_post(&remap, "own", &post, None, NOW).unwrap();
    assert!(j.entries(&remap, "30", 0, 50).unwrap().is_empty());
    for foreign in [
        Route {
            guild_id: "11".into(),
            ..remap.clone()
        },
        Route {
            channel_id: "21".into(),
            ..remap.clone()
        },
    ] {
        let own = body(&foreign, "54", "posted", true);
        j.record_post(&foreign, "independent", &own, Some(FIRST), NOW)
            .unwrap();
        assert_eq!(j.peek(&foreign, NOW).unwrap().unwrap().body, own);
    }
    let mut wrong = post;
    wrong["message_id"] = "53".into();
    wrong["reply_to"] = "39".into();
    j.record_post(&r, "wrong parent", &wrong, Some(FIRST), NOW)
        .unwrap();
    let rows = j.entries(&r, "30", 0, 50).unwrap();
    assert_eq!(rows.len(), 5);
    assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert_eq!(j.entries(&r, "30", rows[1].0, 2).unwrap(), rows[2..4]);
    assert_eq!(rows[0].1["state"], "unknown");
    assert_eq!(rows[1].1["state"], "pending");
    assert_eq!(rows[4].1["message_id"], "52");
    assert_eq!(rows[4].1["send_id"], THIRD);
    j.maintain(NOW + RETENTION).unwrap();
    assert_eq!(j.entries(&r, "30", 0, 50).unwrap().len(), 2);
    assert_eq!(j.post_state(&r, "50").unwrap(), None);
}

#[test]
fn a_revoked_proactive_grant_recovers_its_receipt_without_an_echo() {
    let (dir, j, route) = setup();
    j.reserve_context_send(&route, None, &[], FIRST, "draft", NOW)
        .unwrap();
    assert!(j.start_context_post(&route, FIRST, &[], None, NOW).unwrap());
    version_six(&j);
    j.db().unwrap().execute(
        "INSERT INTO proactive_offers(id,guild_id,channel_id,session_id,issued_at,expires_at,state)
         VALUES (?1,?2,?3,?4,?5,?6,'revoked')",
        params![FIRST, route.guild_id, route.channel_id, route.session_id.to_string(), NOW, NOW+60],
    ).unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let mut own = body(&route, "50", "posted", true);
    own["type"] = 0.into();
    own["reply_to"] = Value::Null;
    for nonce in [Some(FIRST), None, Some(FIRST)] {
        j.record_post(&route, "late", &own, nonce, NOW + 2).unwrap();
    }
    let result = j
        .finish_send(&route, FIRST, &json!({"state":"unknown"}), NOW + 2)
        .unwrap();
    assert_eq!(result["message_id"], "50");
    assert_eq!(result["text"], own["text"]);
    assert!(j.peek(&route, NOW + 2).unwrap().is_none());
    own["message_id"] = "51".into();
    j.record_post(&route, "independent", &own, Some(SECOND), NOW + 2)
        .unwrap();
    assert_eq!(j.peek(&route, NOW + 2).unwrap().unwrap().body, own);
}

#[test]
fn remapped_reply_preserves_the_canonical_edit_without_a_late_echo() {
    for edited_on_original in [true, false] {
        let (_dir, j, route) = setup();
        let replacement = Route {
            session_id: Uuid::from_u128(2),
            ..route.clone()
        };
        admit(&j, &route);
        settle_head(&j, &route);
        start(&j, &route, FIRST);
        let mut edit = body(&route, "50", "update", true);
        edit["text"] = "new text".into();
        j.enqueue(
            if edited_on_original {
                &route
            } else {
                &replacement
            },
            "edit",
            &edit,
            NOW,
        )
        .unwrap();
        let own = body(&route, "50", "posted", true);
        j.record_post(&replacement, "late create", &own, Some(FIRST), NOW)
            .unwrap();
        let receipt = j
            .finish_send(&route, FIRST, &json!({"state":"unknown"}), NOW)
            .unwrap();
        assert_eq!(receipt["text"], edit["text"]);
        if edited_on_original {
            assert_eq!(j.peek(&route, NOW).unwrap().unwrap().body, edit);
            settle_head(&j, &route);
        }
        assert!(j.peek(&route, NOW).unwrap().is_none());
        assert!(j.peek(&replacement, NOW).unwrap().is_none());
        assert_eq!(j.post_author(&replacement, "50").unwrap(), None);
    }
}

#[tokio::test]
async fn gateway_reconciles_only_verified_replies_after_restart_and_remap() {
    use crate::config::Config;
    use crate::discord::Discord;
    use crate::gateway::Dispatch;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use tokio::sync::mpsc;

    for text in ["visible", "withheld"] {
        let (dir, j, original) = setup();
        admit(&j, &original);
        settle_head(&j, &original);
        start(&j, &original, FIRST);
        drop(j);
        let j = Arc::new(Journal::open(&dir.path().join("state")).unwrap());
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            bot_token = "fixture-credential"
            owner_user_id = "41"
            muse_skills_dir = "skills"
            private_phrases = ["withheld"]
            [guilds."10".channels]
            "20" = "00000000-0000-0000-0000-000000000002"
        "#,
        )
        .unwrap();
        let config = Arc::new(Config::load(&path, None).unwrap());
        let replacement = &config.routes["20"];
        let discord = Arc::new(Discord::loopback(config.clone(), 1));
        let ingest = |raw: Value| {
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(Dispatch {
                bot_id: "40".into(),
                kind: "MESSAGE_CREATE".into(),
                data: raw,
            })
            .unwrap();
            drop(tx);
            crate::intake::run(config.clone(), discord.clone(), j.clone(), rx)
        };
        let raw = json!({
            "guild_id":"10","channel_id":"20","id":"85","author":{"id":"40","bot":true},
            "message_reference":{"guild_id":"10","channel_id":"20","message_id":"30"},
            "type":19,"timestamp":"2099-01-01T00:00:00Z","content":text,
            "nonce":URL_SAFE_NO_PAD.encode(Uuid::try_parse(FIRST).unwrap().as_bytes())
        });
        for (index, (field, value)) in [
            ("guild_id", json!("11")),
            ("channel_id", json!("21")),
            ("author", json!({"id":"42","bot":true})),
            ("author", json!({"id":"40","bot":false})),
            ("referenced_message", json!({"id":"31","channel_id":"20"})),
            (
                "message_reference",
                json!({"message_id":"30","channel_id":"21"}),
            ),
            (
                "message_reference",
                json!({"message_id":"31","channel_id":"20"}),
            ),
            ("message_snapshots", json!({})),
            ("flags", json!("invalid")),
            ("id", json!("29")),
        ]
        .into_iter()
        .enumerate()
        {
            let mut bad = raw.clone();
            bad["id"] = (50 + index).to_string().into();
            bad[field] = value;
            ingest(bad).await.unwrap();
            assert_eq!(
                j.reserve_send(&original, "30", FIRST, "digest", crate::now_seconds())
                    .unwrap(),
                Some(json!({"state":"unknown"})),
                "{field}"
            );
        }
        // Accepted passive traffic keeps its current audience.
        if text == "visible" {
            assert!(j.peek(replacement, crate::now_seconds()).unwrap().is_some());
        }
        while let Some(head) = j.peek(replacement, crate::now_seconds()).unwrap() {
            assert!(j.claim(replacement, head.id, crate::now_seconds()).unwrap());
            j.accept(head.id, "accepted", crate::now_seconds()).unwrap();
        }
        ingest(raw.clone()).await.unwrap();
        ingest(raw).await.unwrap();
        let receipt = j
            .reserve_send(&original, "30", FIRST, "digest", crate::now_seconds())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["state"], "posted");
        assert_eq!(receipt["message_id"], "85");
        assert_eq!(receipt["reply_to"], "30");
        if text == "visible" {
            assert_eq!(receipt["text"], text);
        } else {
            assert_eq!(receipt["context_state"], "filtered");
            assert!(receipt.get("text").is_none());
        }
        assert_eq!(j.post_author(replacement, "85").unwrap(), None);
        assert!(j.peek(replacement, crate::now_seconds()).unwrap().is_none());
        assert!(j.peek(&original, crate::now_seconds()).unwrap().is_none());
    }
}

#[test]
fn late_nonce_corrects_passive_ownership_without_replaying_the_original_text() {
    let (_dir, j, original) = setup();
    let current = Route {
        session_id: Uuid::from_u128(2),
        ..original.clone()
    };
    admit(&j, &original);
    settle_head(&j, &original);
    start(&j, &original, FIRST);
    let own = body(&current, "50", "posted", true);
    j.record_post(&current, "passive", &own, None, NOW).unwrap();
    let mut edit = body(&current, "50", "update", true);
    edit["text"] = "edited".into();
    j.record_change(&current, "edit", &edit, NOW + 1).unwrap();
    j.record_post(&current, "verified", &own, Some(FIRST), NOW + 2)
        .unwrap();
    let receipt = j
        .finish_send(&original, FIRST, &json!({"state":"unknown"}), NOW + 2)
        .unwrap();
    assert_eq!(receipt["text"], edit["text"]);
    assert_eq!(
        j.post_author(&original, "50").unwrap().as_deref(),
        Some("40")
    );
    assert!(j.post_author(&current, "50").unwrap().is_none());
    assert!(j.peek(&original, NOW + 2).unwrap().is_none());
    assert!(j.peek(&current, NOW + 2).unwrap().is_none());
}

#[test]
fn receipts_do_not_restore_content_after_edit_filter_or_delete() {
    let (_dir, j, r) = setup();
    let post = body(&r, "50", "posted", true);
    j.record_post(&r, "own", &post, None, NOW).unwrap();
    let mut edit = body(&r, "50", "update", true);
    edit["edited_timestamp"] = "2026-01-01T00:00:01.000005Z".into();
    edit["text"] = "corrected".into();
    j.record_change(&r, "edit", &edit, NOW + 1).unwrap();
    let mut older = edit.clone();
    older["edited_timestamp"] = "2026-01-01T00:00:01.000004Z".into();
    older["text"] = "old edit".into();
    j.enqueue(&r, "older", &older, NOW + 2).unwrap();
    assert_eq!(
        j.record_post(&r, "own", &post, None, NOW + 2).unwrap()["text"],
        "corrected"
    );
    let mut hide = body(&r, "50", "update", true);
    hide.as_object_mut().unwrap().remove("text");
    hide["context_state"] = "filtered".into();
    j.enqueue_observed(&r, "private", &hide, Some("2026-01-01T00:00:03Z"), NOW + 3)
        .unwrap();
    let replay = j.record_post(&r, "own", &post, None, NOW + 3).unwrap();
    assert_eq!(replay["context_state"], "filtered");
    assert!(replay.get("text").is_none());
    j.record_change(&r,"delete",&json!({"event":"delete","message_id":"50","guild_id":"10","channel_id":"20","author_id":"40"}),NOW+4).unwrap();
    let replay = j.record_post(&r, "own", &post, None, NOW + 5).unwrap();
    assert_eq!(replay["context_state"], "deleted");
    assert!(replay.get("text").is_none());
    assert_eq!(j.post_state(&r, "50").unwrap().as_deref(), Some("deleted"));
    assert_eq!(j.entries(&r, "30", 0, 50).unwrap()[0].1["state"], "deleted");
}

#[test]
fn identity_only_receipts_resolve_send_without_an_echo() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    settle_head(&j, &r);
    start(&j, &r, FIRST);
    let hidden = json!({"event":"posted","guild_id":"10","channel_id":"20","message_id":"50","reply_to":"30","author_id":"40","context_state":"filtered"});
    let result = j
        .record_post(&r, "private", &hidden, Some(FIRST), NOW)
        .unwrap();
    assert_eq!(result["message_id"], "50");
    assert_eq!(result["context_state"], "filtered");
    assert_eq!(j.post_author(&r, "50").unwrap().as_deref(), Some("40"));
    j.record_post(
        &r,
        "visible replay",
        &body(&r, "50", "posted", true),
        None,
        NOW,
    )
    .unwrap();
    assert!(j.peek(&r, NOW).unwrap().is_none());
    assert!(
        j.entries(&r, "30", 0, 50).unwrap()[0]
            .1
            .get("text")
            .is_none()
    );
}

#[test]
fn failed_echo_insertion_rolls_back_receipt_and_link() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    start(&j, &r, FIRST);
    j.db().unwrap().execute_batch("CREATE TEMP TRIGGER fail_echo BEFORE INSERT ON envelopes WHEN NEW.event='posted' BEGIN SELECT RAISE(ABORT,'test echo failure'); END").unwrap();
    assert!(
        j.record_post(&r, "own", &body(&r, "50", "posted", true), Some(FIRST), NOW)
            .is_err()
    );
    assert_eq!(j.post_state(&r, "50").unwrap(), None);
    let kept = j.entries(&r, "30", 0, 50).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].1["state"], "pending");
}

#[test]
fn legacy_bot_posts_preserve_only_reconstructable_identity_and_projection() {
    let (dir, j, r) = setup();
    let first = body(&r, "50", "posted", true);
    let second = body(&r, "51", "posted", true);
    j.enqueue(&r, "one", &first, NOW).unwrap();
    settle_head(&j, &r);
    j.enqueue(&r, "two", &second, NOW).unwrap();
    j.db()
        .unwrap()
        .execute_batch(
            "DROP TABLE outbound_entries; DROP TABLE reply_targets; PRAGMA user_version=0;",
        )
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(j.post_author(&r, "50").unwrap().as_deref(), Some("40"));
    let migrated = j.entries(&r, "30", 0, 50).unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(migrated[0].1["message_id"], "51");
    assert_eq!(migrated[0].1["text"], second["text"]);

    // A verified update recovers the missing parent and current text.
    let mut correction = body(&r, "50", "update", true);
    correction["text"] = "new text".into();
    correction["edited_timestamp"] = "2026-01-01T00:00:02Z".into();
    j.record_change(&r, "edit", &correction, NOW + 2).unwrap();
    let replay = j.record_post(&r, "one", &first, None, NOW + 3).unwrap();
    assert_eq!(replay["reply_to"], "30");
    assert_eq!(replay["text"], "new text");
    assert_eq!(j.entries(&r, "30", 0, 50).unwrap().len(), 2);
    let remap = Route {
        session_id: Uuid::from_u128(99),
        ..r.clone()
    };
    assert_eq!(j.post_author(&remap, "50").unwrap(), None);
}

#[test]
fn a_late_filtered_create_cannot_overwrite_or_cancel_a_newer_edit() {
    for have_receipt in [true, false] {
        let (_dir, j, r) = setup();
        let own = body(&r, "50", "posted", true);
        if have_receipt {
            j.record_post(&r, "one", &own, None, NOW).unwrap();
        }
        let mut correction = body(&r, "50", "update", true);
        correction["text"] = "current unfiltered answer".into();
        correction["edited_timestamp"] = "2026-01-01T00:00:02Z".into();
        j.enqueue(&r, "edit", &correction, NOW + 2).unwrap();
        let hidden = json!({"event":"posted","guild_id":"10","channel_id":"20","message_id":"50","reply_to":"30","author_id":"40","context_state":"filtered"});
        let response = j
            .record_post(&r, "filtered", &hidden, None, NOW + 3)
            .unwrap();
        assert!(response.get("text").is_none());
        assert_eq!(
            j.entries(&r, "30", 0, 50).unwrap()[0].1["text"],
            correction["text"]
        );
        if have_receipt {
            let receipt = j.peek(&r, NOW + 3).unwrap().unwrap();
            assert_eq!(receipt.body, posted_identity(false));
            assert!(j.claim_item(&r, &receipt, NOW + 3).unwrap());
            j.accept(receipt.id, "posted", NOW + 3).unwrap();
        }
        let safe_edit = j.peek(&r, NOW + 3).unwrap().unwrap();
        assert_eq!(safe_edit.body, correction);
        assert!(j.claim_item(&r, &safe_edit, NOW + 3).unwrap());
        j.accept(safe_edit.id, "edit", NOW + 3).unwrap();
        assert!(j.peek(&r, NOW + 3).unwrap().is_none());
    }
}

#[test]
fn filtered_invalidations_discard_extra_input_and_use_only_the_visibility_for_deduplication() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    let mut invalid = body(&r, "30", "update", false);
    invalid["context_state"] = "filtered".into();
    let private = "must-be-absent-from-the-journal";
    invalid["text"] = private.into();
    invalid["attachments"] = json!([{"filename":private}]);
    j.enqueue(&r, private, &invalid, NOW).unwrap();
    let head = j.peek(&r, NOW).unwrap().unwrap();
    assert!(head.body.get("text").is_none());
    assert!(head.body.get("attachments").is_none());
    assert!(!head.matches_revision(private));
    drop(j);
    let bytes = fs::read(dir.path().join("state").join(DATABASE)).unwrap();
    assert!(
        !bytes
            .windows(private.len())
            .any(|w| w == private.as_bytes())
    );
}

#[test]
fn a_legacy_duplicate_can_recover_an_exact_receipt_without_another_echo() {
    for (revision, expected_text) in [("original", Some("exact☃\ntext")), ("different", None)] {
        let (dir, j, r) = setup();
        let own = body(&r, "50", "posted", true);
        j.record_post(&r, "original", &own, None, NOW).unwrap();
        settle_head(&j, &r);
        j.db()
            .unwrap()
            .execute_batch(
                "DROP TABLE outbound_entries; DROP TABLE reply_targets; PRAGMA user_version=0;",
            )
            .unwrap();
        drop(j);
        let j = Journal::open(&dir.path().join("state")).unwrap();
        let matched = j.record_post(&r, revision, &own, None, NOW + 1).unwrap();
        assert_eq!(matched["text"].as_str(), expected_text);
        assert_eq!(matched["reply_to"], "30");
        assert!(j.peek(&r, NOW + 1).unwrap().is_none());
    }
}

fn posted_identity(owner: bool) -> Value {
    json!({"v":1,"event":"posted","guild_id":"10","channel_id":"20","message_id":"50",
        "author_id":"40","author_is_bot":true,"is_owner_message":owner,"reply_to":"30"})
}

#[test]
fn immediate_delete_preserves_one_safe_confirmation_in_the_original_fifo_slot() {
    let (_dir, j, r) = setup();
    let mut post = body(&r, "50", "posted", true);
    post["is_owner_message"] = true.into();
    post["attachments"] = json!([{"filename":"withdrawn.png"}]);
    post["reply_context"] = json!({"text":"withdrawn quote"});
    j.record_post(&r, "original", &post, None, NOW).unwrap();
    let stale = j.peek(&r, NOW).unwrap().unwrap();
    admit(&j, &r);
    let deletion = json!({"v":1,"event":"delete","guild_id":"10","channel_id":"20","message_id":"50","author_id":"40","is_owner_message":true});
    j.record_change(&r, "delete", &deletion, NOW).unwrap();
    j.record_post(&r, "original", &post, None, NOW).unwrap();
    assert!(!j.claim_item(&r, &stale, NOW).unwrap());
    let receipt = j.peek(&r, NOW).unwrap().unwrap();
    assert_eq!(receipt.id, stale.id);
    assert_eq!(receipt.body, posted_identity(true));
    assert!(j.claim_item(&r, &receipt, NOW).unwrap());
    j.accept(receipt.id, "posted", NOW).unwrap();
    assert_eq!(j.peek(&r, NOW).unwrap().unwrap().body["event"], "create");
    settle_head(&j, &r);
    assert_eq!(j.peek(&r, NOW).unwrap().unwrap().body, deletion);
    settle_head(&j, &r);
    assert!(j.peek(&r, NOW).unwrap().is_none());
}

#[test]
fn preflight_withholding_keeps_post_backoff_and_rejects_stale_preflight_and_gateway_replays() {
    for state in ["filtered", "unavailable", "deleted"] {
        let (_dir, j, r) = setup();
        let post = body(&r, "50", "posted", true);
        j.record_post(&r, "original", &post, None, NOW).unwrap();
        let stale = j.peek(&r, NOW).unwrap().unwrap();
        assert!(j.claim_item(&r, &stale, NOW).unwrap());
        j.settle(stale.id, Delivery::Retry, NOW).unwrap();
        j.withhold_source(&r, stale.id, state, None, NOW).unwrap();

        let mut old_edit = post.clone();
        old_edit["event"] = "update".into();
        j.enqueue(&r, "original", &old_edit, NOW).unwrap();
        j.replace_observed(&r, stale.id, "stale preflight", &old_edit, None, NOW)
            .unwrap();
        j.withhold_source(&r, stale.id, "unavailable", None, NOW)
            .unwrap();
        j.record_post(&r, "original", &post, None, NOW).unwrap();
        assert!(j.peek(&r, NOW).unwrap().is_none());
        assert!(!j.claim_item(&r, &stale, NOW + 1).unwrap());
        let receipt = j.peek(&r, NOW + 1).unwrap().unwrap();
        assert_eq!(receipt.id, stale.id);
        assert_eq!(receipt.body, posted_identity(false));
        assert_eq!(j.parent_state(&r, "50").unwrap().as_deref(), Some(state));
        assert!(j.claim_item(&r, &receipt, NOW + 1).unwrap());
        j.accept(receipt.id, "posted", NOW + 1).unwrap();
        assert!(j.peek(&r, NOW + 1).unwrap().is_none());
    }
}

#[test]
fn withdrawn_post_does_not_extend_its_lifetime_or_duplicate_an_inflight_delivery() {
    for outcome in [Delivery::Accepted, Delivery::Unknown, Delivery::Retry] {
        let (_dir, j, r) = setup();
        let post = body(&r, "50", "posted", true);
        j.record_post(&r, "original", &post, None, NOW).unwrap();
        let head = j.peek(&r, NOW).unwrap().unwrap();
        assert!(j.claim_item(&r, &head, NOW).unwrap());
        let mut edited = body(&r, "50", "update", true);
        edited["text"] = "safe new text".into();
        j.record_change(&r, "edit", &edited, NOW + 2).unwrap();
        j.settle(head.id, outcome, NOW + 2).unwrap();
        j.record_post(&r, "original", &post, None, NOW + 2).unwrap();
        if outcome == Delivery::Retry {
            assert!(j.peek(&r, NOW + 2).unwrap().is_none());
            let retry = j.peek(&r, NOW + 3).unwrap().unwrap();
            assert_eq!(retry.id, head.id);
            assert_eq!(retry.body, posted_identity(false));
            assert!(!j.claim_item(&r, &head, NOW + 3).unwrap());
            // A pending identity expires at the original create's deadline.
            assert!(!j.claim_item(&r, &retry, NOW + LIFETIME).unwrap());
        }
        let now = if outcome == Delivery::Retry {
            NOW + LIFETIME
        } else {
            NOW + 2
        };
        let change = j.peek(&r, now).unwrap().unwrap();
        assert_eq!(change.body, edited);
        assert!(j.claim_item(&r, &change, now).unwrap());
        j.accept(change.id, "edit", now).unwrap();
        assert!(j.peek(&r, now).unwrap().is_none());
    }
}

#[test]
fn revision_state_preserves_withdrawal_reasons_for_both_matching_and_stale_reads() {
    let (_dir, j, r) = setup();
    assert_eq!(
        j.target_revision_state(&r, "30", "original", NOW).unwrap(),
        "unavailable"
    );
    admit(&j, &r);
    assert_eq!(
        j.target_revision_state(&r, "30", "original", NOW).unwrap(),
        "active"
    );
    assert_eq!(
        j.target_revision_state(&r, "30", "different", NOW).unwrap(),
        "stale"
    );
    let head = j.peek(&r, NOW).unwrap().unwrap();
    j.withhold_source(&r, head.id, "filtered", None, NOW)
        .unwrap();
    for revision in ["original", "different"] {
        assert_eq!(
            j.target_revision_state(&r, "30", revision, NOW).unwrap(),
            "filtered"
        );
    }
    j.note_unseen_delete(&r, "30", NOW).unwrap();
    assert_eq!(
        j.target_revision_state(&r, "30", "original", NOW).unwrap(),
        "deleted"
    );
    j.enqueue(&r, "second", &body(&r, "31", "create", false), NOW)
        .unwrap();
    assert_eq!(
        j.target_revision_state(&r, "31", "different", NOW + LIFETIME)
            .unwrap(),
        "expired"
    );
}

#[test]
fn first_receipt_after_a_change_confirms_identity_once_in_either_transport_order() {
    for prior in ["edited", "deleted", "filtered"] {
        for nonce_first in [true, false] {
            let (_dir, j, r) = setup();
            admit(&j, &r);
            settle_head(&j, &r);
            start(&j, &r, FIRST);
            j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
                .unwrap();
            let original = body(&r, "50", "posted", true);
            let mut edit = body(&r, "50", "update", true);
            match prior {
                "deleted" => j.note_unseen_delete(&r, "50", NOW).unwrap(),
                "filtered" => {
                    edit = json!({"v":1, "guild_id":"10", "channel_id":"20", "message_id":"50",
                        "author_id":"40", "is_owner_message":false, "event":"update", "context_state":"filtered"});
                    j.enqueue(&r, "filter", &edit, NOW).unwrap();
                }
                _ => {
                    edit["text"] = "corrected".into();
                    j.enqueue(&r, "edit", &edit, NOW).unwrap();
                }
            }
            for nonce in if nonce_first {
                [Some(FIRST), None]
            } else {
                [None, Some(FIRST)]
            } {
                let reply = j
                    .record_post(&r, "original", &original, nonce, NOW)
                    .unwrap();
                assert_eq!(reply["state"], "posted");
                if prior == "edited" {
                    assert_eq!(reply["text"], "corrected");
                } else {
                    assert_eq!(reply["context_state"], prior);
                    assert!(reply.get("text").is_none());
                }
            }
            assert_eq!(j.entries(&r, "30", 0, 50).unwrap()[0].1["send_id"], FIRST);
            if prior != "edited" {
                assert_eq!(j.parent_state(&r, "50").unwrap().as_deref(), Some(prior));
            }
            if prior != "deleted" {
                assert_eq!(j.peek(&r, NOW).unwrap().unwrap().body, edit);
                settle_head(&j, &r);
            }
            assert_eq!(
                j.peek(&r, NOW).unwrap().unwrap().body,
                posted_identity(false)
            );
            settle_head(&j, &r);
            j.record_post(&r, "original", &original, Some(FIRST), NOW)
                .unwrap();
            assert!(j.peek(&r, NOW).unwrap().is_none());
        }
    }
}

#[test]
fn late_identity_cannot_block_preflight_withdrawal_of_an_earlier_edit() {
    let (_dir, j, r) = setup();
    let edit = body(&r, "50", "update", true);
    j.enqueue(&r, "edit", &edit, NOW).unwrap();
    let pending = j.peek(&r, NOW).unwrap().unwrap();
    j.record_post(&r, "original", &body(&r, "50", "posted", true), None, NOW)
        .unwrap();
    j.withhold_source(&r, pending.id, "filtered", None, NOW)
        .unwrap();
    assert!(!j.claim_item(&r, &pending, NOW).unwrap());
    assert_eq!(
        j.parent_state(&r, "50").unwrap().as_deref(),
        Some("filtered")
    );
    assert_eq!(
        j.peek(&r, NOW).unwrap().unwrap().body,
        posted_identity(false)
    );
    assert!(
        j.entries(&r, "30", 0, 50).unwrap()[0]
            .1
            .get("text")
            .is_none()
    );
}

#[test]
fn late_confirmation_keeps_a_delivered_deletion_authoritative() {
    let (_dir, j, r) = setup();
    let deleted = json!({"event":"delete","guild_id":"10","channel_id":"20","message_id":"50","author_id":"40"});
    j.enqueue(&r, "delete", &deleted, NOW).unwrap();
    settle_head(&j, &r);
    let post = body(&r, "50", "posted", true);
    assert_eq!(
        j.record_post(&r, "original", &post, None, NOW).unwrap()["context_state"],
        "deleted"
    );
    assert_eq!(
        j.parent_state(&r, "50").unwrap().as_deref(),
        Some("deleted")
    );
    j.enqueue(&r, "old edit", &body(&r, "50", "update", true), NOW + 1)
        .unwrap();
    let head = j.peek(&r, NOW + 1).unwrap().unwrap();
    assert_eq!(head.body, posted_identity(false));
    assert!(j.claim_item(&r, &head, NOW + 1).unwrap());
    j.accept(head.id, "posted", NOW + 1).unwrap();
    assert!(j.peek(&r, NOW + 1).unwrap().is_none());
    assert_eq!(j.post_state(&r, "50").unwrap().as_deref(), Some("deleted"));
}

#[test]
fn a_retained_identity_cannot_restore_text_after_the_deletion_expires() {
    let (_dir, journal, route) = setup();
    let original = body(&route, "50", "posted", true);
    journal
        .record_post(&route, "original", &original, None, NOW)
        .unwrap();
    let pending = journal.peek(&route, NOW).unwrap().unwrap();
    journal
        .withhold_source(&route, pending.id, "deleted", None, NOW + 1)
        .unwrap();
    let receipt = journal.peek(&route, NOW + 3).unwrap().unwrap();
    assert_eq!(receipt.body, posted_identity(false));
    assert!(journal.claim_item(&route, &receipt, NOW + 3).unwrap());
    journal.accept(receipt.id, "confirmed", NOW + 3).unwrap();

    // The post and tombstone expire two seconds before its acknowledgement.
    let now = NOW + RETENTION + 2;
    journal.maintain(now).unwrap();
    assert!(journal.entries(&route, "30", 0, 5).unwrap().is_empty());
    let replay = journal
        .record_post(&route, "original", &original, None, now)
        .unwrap();
    assert_eq!(replay["context_state"], "unavailable");
    let entries = journal.entries(&route, "30", 0, 5).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(replay.get("text").is_none() && entries[0].1.get("text").is_none());
    assert!(journal.peek(&route, now).unwrap().is_none());
}

// Restore the pre-upgrade schema around the test data.
fn version_six(j: &Journal) {
    j.db()
        .unwrap()
        .execute_batch(
            "DROP INDEX dispatch_expiry;
         DROP INDEX channel_dispatch;
         ALTER TABLE outbound_entries DROP COLUMN dispatch_at_us;
         ALTER TABLE outbound_entries DROP COLUMN legacy_standalone_echo;
         ALTER TABLE reply_targets DROP COLUMN is_bot;
         PRAGMA user_version=6;
         CREATE TABLE IF NOT EXISTS proactive_activity (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            future_id TEXT NOT NULL, quiet_until INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id, session_id, future_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_quiet_until ON proactive_activity(quiet_until);
         CREATE TABLE IF NOT EXISTS proactive_schedules (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            next_at INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id, session_id)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS proactive_offers (
            id TEXT PRIMARY KEY NOT NULL,
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            latest TEXT, issued_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
            state TEXT NOT NULL DEFAULT 'offered' CHECK (state IN ('offered','spent','revoked')),
            last_dispatch INTEGER
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_route_offers
            ON proactive_offers(guild_id,channel_id,session_id,expires_at);
         CREATE INDEX IF NOT EXISTS proactive_channel_dispatch
            ON proactive_offers(guild_id,channel_id,last_dispatch) WHERE last_dispatch IS NOT NULL;
         CREATE TABLE IF NOT EXISTS proactive_channel_charges (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, last_dispatch INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_offer_age ON proactive_offers(expires_at);",
        )
        .unwrap();
}

#[test]
fn schema_six_preserves_linkage_notes_pending_work_and_legacy_standalones() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    start(&j, &r, FIRST);
    let own = body(&r, "50", "posted", true);
    j.record_post(&r, "first", &own, Some(FIRST), NOW).unwrap();
    let note = Uuid::from_u128(11).to_string();
    let added = j
        .apply_note(
            &r,
            "30",
            FIRST,
            &note,
            "41",
            "original",
            scratchpad::Mutation::Add {
                kind: "note".into(),
                text: "retained".into(),
                person_id: None,
            },
            NOW,
        )
        .unwrap();
    assert_eq!(added["state"], "added");
    reserve(&j, &r, SECOND);
    j.reserve_context_send(&r, None, &[], THIRD, "old", NOW)
        .unwrap();
    assert!(j.start_context_post(&r, THIRD, &[], None, NOW).unwrap());
    let mut passive = own.clone();
    passive["message_id"] = "51".into();
    passive["reply_to"] = Value::Null;
    passive["type"] = 0.into();
    j.record_post(&r, "passive", &passive, None, NOW).unwrap();
    j.checkpoint_live_ms(123).unwrap();
    version_six(&j);
    j.db().unwrap().execute(
        "INSERT INTO proactive_offers(id,guild_id,channel_id,session_id,issued_at,expires_at,state)
         VALUES (?1,?2,?3,?4,?5,?6,'spent')",
        params![THIRD, r.guild_id, r.channel_id, r.session_id.to_string(), NOW, NOW+60],
    ).unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(j.target_is_bot(&r, "30").unwrap(), Some(false));
    assert_eq!(j.last_live_ms().unwrap(), 123);
    assert_eq!(j.peek(&r, NOW).unwrap().unwrap().body["message_id"], "30");
    assert_eq!(j.note_candidates(&r, &[], NOW).unwrap()[0].text, "retained");
    let read = j.post_by_send_id(&r, FIRST).unwrap().unwrap();
    assert_eq!(read["message_id"], "50");
    assert_eq!(read["text"], own["text"]);
    assert_eq!(
        j.note_reply_author(&r, "30", FIRST, NOW)
            .unwrap()
            .as_deref(),
        Some("40")
    );
    assert_eq!(
        j.post_by_send_id(&r, SECOND).unwrap().unwrap()["reason"],
        "interrupted_before_post"
    );
    assert_eq!(
        j.post_by_send_id(&r, THIRD).unwrap().unwrap()["state"],
        "unknown"
    );
    // A passive standalone has no send UUID, including when observed again.
    j.record_post(&r, "passive", &passive, None, NOW + 1)
        .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, THIRD).unwrap().unwrap()["state"],
        "unknown"
    );
    passive["message_id"] = "52".into();
    j.record_post(&r, "legacy", &passive, Some(THIRD), NOW + 2)
        .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, THIRD).unwrap().unwrap()["message_id"],
        "52"
    );
    assert!(
        j.note_reply_author(&r, "30", THIRD, NOW + 2)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        j.apply_note(
            &r,
            "30",
            THIRD,
            &note,
            "41",
            "original",
            scratchpad::Mutation::Pin,
            NOW + 2
        )
        .unwrap()["state"],
        "refused"
    );
    let db = j.db().unwrap();
    let version: i64 = db
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 8);
    for table in [
        "proactive_activity",
        "proactive_schedules",
        "proactive_offers",
        "proactive_channel_charges",
    ] {
        assert!(!db.table_exists(None, table).unwrap());
    }
}

#[test]
fn admitted_peers_can_supply_citations_and_never_supply_note_sources() {
    let (dir, j, r) = setup();
    let mut peer = body(&r, "45", "create", true);
    peer["is_agent_trigger"] = true.into();
    j.enqueue(&r, "peer", &peer, NOW).unwrap();
    let mut edit = peer.clone();
    edit["event"] = "update".into();
    j.enqueue(&r, "peer-edit", &edit, NOW + 1).unwrap();
    let head = j.peek(&r, NOW + 1).unwrap().unwrap();
    assert_eq!(head.body["event"], "create");
    assert_eq!(head.body["is_agent_trigger"], true);
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(j.target_is_bot(&r, "45").unwrap(), Some(true));
    let other = Route {
        session_id: Uuid::from_u128(3),
        ..r.clone()
    };
    assert_eq!(j.target_is_bot(&other, "45").unwrap(), None);
    j.reserve_send(&r, "45", FIRST, "peer reply", NOW + 2)
        .unwrap();
    assert!(
        j.start_post(&r, "45", FIRST, "peer-edit", None, NOW + 2)
            .unwrap()
    );
    let mut own = body(&r, "46", "posted", true);
    own["reply_to"] = "45".into();
    own["author_id"] = "44".into();
    j.record_post(&r, "own", &own, Some(FIRST), NOW + 2)
        .unwrap();
    assert_eq!(j.note_reply_author(&r, "45", FIRST, NOW + 2).unwrap(), None);
    let result = j
        .apply_note(
            &r,
            "45",
            FIRST,
            SECOND,
            "40",
            "peer-edit",
            scratchpad::Mutation::Add {
                kind: "note".into(),
                text: "from bot".into(),
                person_id: None,
            },
            NOW + 2,
        )
        .unwrap();
    assert_eq!(result["state"], "refused");
    assert!(j.note_candidates(&r, &[], NOW + 2).unwrap().is_empty());
    assert_eq!(j.target_state(&r, "45", NOW + LIFETIME).unwrap(), "expired");
    assert_eq!(j.target_is_bot(&r, "45").unwrap(), Some(true));
}

#[test]
fn corrections_before_delivery_preserve_the_create_without_renewing_used_citations() {
    for bot in [false, true] {
        let (_dir, j, r) = setup();
        let mut source = body(&r, "30", "create", false);
        if bot {
            source["author_is_bot"] = true.into();
            source["is_agent_trigger"] = true.into();
        }
        j.enqueue(&r, "original", &source, NOW).unwrap();
        start(&j, &r, FIRST);
        j.finish_send(
            &r,
            FIRST,
            &json!({"state":"refused","reason":"forbidden"}),
            NOW,
        )
        .unwrap();
        source["event"] = "update".into();
        for correction in ["corrected", "final"] {
            source["text"] = correction.into();
            j.enqueue(&r, correction, &source, NOW + 1).unwrap();
            let item = j.peek(&r, NOW + 1).unwrap().unwrap();
            assert_eq!(item.body["event"], "create");
            assert_eq!(item.body["text"], correction);
            assert_eq!(item.body["is_agent_trigger"] == true, bot);
            assert_eq!(j.target_state(&r, "30", NOW + 1).unwrap(), "stale");
        }
    }
}

#[test]
fn a_corrected_pending_source_cannot_change_author_kind_or_promote_a_background_create() {
    for (before, after) in [
        (None, Some(true)),
        (Some(false), Some(true)),
        (Some(true), Some(false)),
        (Some(true), None),
    ] {
        for same_revision in [true, false] {
            let (_dir, j, r) = setup();
            let mut original = body(&r, "45", "create", true);
            original["author_is_bot"] = (before != Some(false)).into();
            if before == Some(true) {
                original["is_agent_trigger"] = true.into();
            }
            j.enqueue(&r, "same", &original, NOW).unwrap();
            let head = j.peek(&r, NOW).unwrap().unwrap();
            let mut changed = original.clone();
            changed["event"] = "update".into();
            changed["author_is_bot"] = (after != Some(false)).into();
            if after == Some(true) {
                changed["is_agent_trigger"] = true.into();
            } else {
                changed.as_object_mut().unwrap().remove("is_agent_trigger");
            }
            let revision = if same_revision { "same" } else { "new" };
            j.replace_observed(&r, head.id, revision, &changed, None, NOW + 1)
                .unwrap();
            let next = j.peek(&r, NOW + 1).unwrap().unwrap().body;
            if before.is_none() && same_revision {
                assert_eq!(next, original);
            } else {
                assert_eq!(next["event"], "update");
            }
            assert!(next.get("is_agent_trigger").is_none());
            assert!(!j.target_matches(&r, "45", revision, NOW + 1).unwrap());
            assert_eq!(j.target_is_bot(&r, "45").unwrap(), before);
        }
    }
}
