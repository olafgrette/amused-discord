//! Ordinary sends that cite several human sources, with or without a reply.
use super::*;
use tempfile::TempDir;

const NOW: i64 = 1_767_225_600;
const FIRST: &str = "00000000-0000-4000-8000-000000000001";
const SECOND: &str = "00000000-0000-4000-8000-000000000002";
const THIRD: &str = "00000000-0000-4000-8000-000000000003";
const CONTEXT: [&str; 2] = ["30", "31"];

fn test_route() -> Route {
    Route {
        guild_id: "10".into(),
        channel_id: "20".into(),
        session_id: Uuid::from_u128(1),
        intake_mode: Default::default(),
    }
}

fn setup() -> (TempDir, Journal, Route) {
    let root = tempfile::tempdir().unwrap();
    let journal = Journal::open(&root.path().join("state")).unwrap();
    (root, journal, test_route())
}

fn human(route: &Route, id: &str, author: &str) -> Value {
    json!({"v":1, "guild_id":route.guild_id, "channel_id":route.channel_id, "message_id":id,
        "event":"create", "author_id":author, "author_is_bot":false,
        "timestamp":"2026-01-01T00:00:00Z", "type":0, "text":"question", "reply_to":null,
        "is_direct_address":false, "is_owner_message":false})
}

fn admit(j: &Journal, r: &Route) {
    j.enqueue(r, "rev30", &human(r, "30", "41"), NOW).unwrap();
    j.enqueue(r, "rev31", &human(r, "31", "42"), NOW).unwrap();
}

fn revisions() -> Vec<(&'static str, String)> {
    vec![("30", "rev30".into()), ("31", "rev31".into())]
}

#[test]
fn mentions_only_rechecks_an_uncited_arrow_at_dispatch() {
    let (_dir, j, mut route) = setup();
    route.intake_mode = crate::config::IntakeMode::MentionsOrReplies;
    let mut source = human(&route, "30", "41");
    source["is_direct_address"] = true.into();
    j.enqueue(&route, "before", &source, NOW).unwrap();
    let item = j.peek(&route, NOW).unwrap().unwrap();
    assert!(j.claim_item(&route, &item, NOW).unwrap());
    j.accept(item.id, "ack", NOW).unwrap();
    j.reserve_context_send(&route, Some("30"), &[], FIRST, "arrow", NOW)
        .unwrap();
    let dispatch = || {
        j.dispatch_post(&route, FIRST, &[], None, 1, || micros(NOW))
            .unwrap()
    };
    assert_eq!(dispatch(), PostDispatch::Ready(Some(NOW + LIFETIME)));
    assert!(j.post_rejected(&route, FIRST, NOW).unwrap());
    source["event"] = "update".into();
    j.enqueue(&route, "after", &source, NOW).unwrap();
    assert_eq!(dispatch(), PostDispatch::Changed);
}

fn room_post(route: &Route, id: &str) -> Value {
    json!({"v":1, "guild_id":route.guild_id, "channel_id":route.channel_id, "message_id":id,
        "event":"posted", "author_id":"40", "author_is_bot":true,
        "timestamp":"2026-01-01T00:00:00Z", "type":0, "text":"answer", "reply_to":null,
        "is_direct_address":false, "is_owner_message":false})
}

fn reserve_room(j: &Journal, r: &Route, id: &str) {
    assert_eq!(
        j.reserve_context_send(r, None, &CONTEXT, id, "room", NOW)
            .unwrap(),
        None
    );
}

fn expected_file(filename: &str, mime: &str, width: u32, height: u32) -> ExpectedFile {
    ExpectedFile {
        filename: filename.into(),
        content_type: mime.into(),
        size: 70,
        width,
        height,
    }
}

fn upload() -> StagedUpload {
    StagedUpload {
        sha256: [7; 32],
        file: expected_file("image.png", "image/png", 8, 6),
    }
}

/// The raw Discord attachment for `upload()`.
fn raw_file(id: &str) -> Value {
    json!({"id":id,"filename":"image.png","content_type":"image/png","size":70,"width":8,"height":6})
}

fn raw_files(count: usize) -> Value {
    Value::Array(
        (0..count)
            .map(|i| raw_file(&(60 + i).to_string()))
            .collect(),
    )
}

fn start_room(j: &Journal, r: &Route, id: &str, image: Option<&StagedUpload>) -> bool {
    j.start_context_post(r, id, &revisions(), image, NOW)
        .unwrap()
}

fn sent(rows: &[(i64, Value)]) -> Vec<(&str, &str)> {
    rows.iter()
        .map(|(_, v)| {
            (
                v["send_id"].as_str().unwrap_or(""),
                v["message_id"].as_str().unwrap_or(""),
            )
        })
        .collect()
}

#[test]
fn a_room_post_and_its_follow_up_are_recovered_through_every_cited_source() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    assert!(start_room(&j, &r, FIRST, None));
    let posted = j
        .record_post(&r, "own", &room_post(&r, "50"), Some(FIRST), NOW)
        .unwrap();
    assert_eq!(posted["reply_to"], Value::Null);
    assert_eq!(posted["message_id"], "50");
    // The confirmed post does not stale either source.
    for source in CONTEXT {
        assert_eq!(j.target_state(&r, source, NOW).unwrap(), "active");
    }
    reserve_room(&j, &r, SECOND);
    assert!(start_room(&j, &r, SECOND, None));
    assert_eq!(
        j.finish_send(&r, SECOND, &json!({"state":"unknown"}), NOW)
            .unwrap()["state"],
        "unknown"
    );
    for source in CONTEXT {
        let rows = j.entries(&r, source, 0, 50).unwrap();
        assert_eq!(sent(&rows), [(FIRST, "50"), (SECOND, "")]);
        assert_eq!(rows[0].1["reply_to"], Value::Null);
        assert_eq!(rows[1].1, json!({"state":"unknown","send_id":SECOND}));
    }
    assert!(j.entries(&r, "32", 0, 50).unwrap().is_empty());
    // A replay returns the recorded outcome. It cannot start a second POST.
    assert_eq!(
        j.reserve_context_send(&r, None, &CONTEXT, FIRST, "room", NOW)
            .unwrap()
            .unwrap()["state"],
        "posted"
    );
    assert!(!start_room(&j, &r, FIRST, None));
    // Nor does it extend their window.
    for source in CONTEXT {
        assert_eq!(
            j.target_state(&r, source, NOW + LIFETIME).unwrap(),
            "expired"
        );
    }
}

#[test]
fn a_reply_with_context_keeps_its_parent_separate_from_authorization() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    assert_eq!(
        j.reserve_context_send(&r, Some("32"), &CONTEXT, FIRST, "reply", NOW)
            .unwrap(),
        None
    );
    // The visible parent and the cited set are both part of the reservation.
    for (parent, context) in [(None, &CONTEXT[..]), (Some("32"), &CONTEXT[1..])] {
        assert_eq!(
            j.reserve_context_send(&r, parent, context, FIRST, "reply", NOW)
                .unwrap()
                .unwrap()["reason"],
            "invalid"
        );
    }
    assert!(!j.start_post(&r, "30", FIRST, "rev30", None, NOW).unwrap());
    assert!(start_room(&j, &r, FIRST, None));
    let mut post = room_post(&r, "50");
    post["type"] = 19.into();
    post["reply_to"] = "32".into();
    assert_eq!(
        j.record_post(&r, "own", &post, Some(FIRST), NOW).unwrap()["reply_to"],
        "32"
    );
    for source in ["30", "31", "32"] {
        assert_eq!(
            sent(&j.entries(&r, source, 0, 50).unwrap()),
            [(FIRST, "50")]
        );
    }
}

#[test]
fn every_source_must_be_current_when_the_post_starts() {
    for change in ["edit", "delete", "expire", "unadmitted"] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        let context: &[&str] = if change == "unadmitted" {
            &["30", "31", "32"]
        } else {
            &CONTEXT
        };
        j.reserve_context_send(&r, None, context, FIRST, "room", NOW)
            .unwrap();
        let mut current: Vec<(&str, String)> = revisions();
        let mut now = NOW;
        match change {
            "edit" => {
                let mut update = human(&r, "31", "42");
                update["event"] = "update".into();
                j.enqueue(&r, "edited", &update, NOW).unwrap();
            }
            "delete" => j.note_unseen_delete(&r, "31", NOW).unwrap(),
            "expire" => now += LIFETIME,
            _ => current.push(("32", "rev32".into())),
        }
        assert!(
            !j.start_context_post(&r, FIRST, &current, None, now)
                .unwrap(),
            "{change}"
        );
    }
}

#[test]
fn start_requires_exactly_the_reserved_normalized_context() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    let reversed = vec![("31", "rev31".into()), ("30", "rev30".into())];
    let subset = vec![("30", "rev30".to_string())];
    for wrong in [reversed, subset] {
        assert!(j.start_context_post(&r, FIRST, &wrong, None, NOW).is_err());
    }
    // An unnormalized or inconsistent reservation is a caller error.
    for (parent, context) in [
        (None, &["31", "30"][..]),
        (None, &["30", "30"][..]),
        (Some("032"), &CONTEXT[..]),
        (None, &["030"][..]),
    ] {
        assert!(
            j.reserve_context_send(&r, parent, context, SECOND, "room", NOW)
                .is_err()
        );
    }
    let many: Vec<String> = (100..151).map(|i| i.to_string()).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    assert!(
        j.reserve_context_send(&r, None, &many, SECOND, "room", NOW)
            .is_err()
    );
    assert!(
        j.reserve_context_send(&r, None, &many[..50], SECOND, "room", NOW)
            .unwrap()
            .is_none()
    );
    assert!(start_room(&j, &r, FIRST, None));
}

#[test]
fn send_ids_are_unique_across_routes_and_citation_sets() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    let other = Route {
        session_id: Uuid::from_u128(2),
        ..r.clone()
    };
    assert_eq!(
        j.reserve_context_send(&other, None, &CONTEXT, FIRST, "room", NOW)
            .unwrap()
            .unwrap()["reason"],
        "invalid"
    );
    assert_eq!(
        j.reserve_context_send(&r, None, &[], FIRST, "room", NOW)
            .unwrap()
            .unwrap()["reason"],
        "invalid"
    );
    assert_eq!(
        j.reserve_context_send(&other, None, &[], THIRD, "hello", NOW)
            .unwrap(),
        None
    );
    assert!(
        j.start_context_post(&other, THIRD, &[("30", "rev30".into())], None, NOW)
            .unwrap_err()
            .to_string()
            .contains("context mismatch")
    );
}

#[test]
fn standalone_attachments_must_match_the_attempt() {
    let image = upload();
    let file = raw_file("60");
    for (staged, files, links) in [
        (None, json!([]), true),
        (None, json!([file]), false),
        (Some(&image), json!([file]), true),
        (Some(&image), json!([file, file]), false),
        (None, json!("malformed"), false),
    ] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        reserve_room(&j, &r, FIRST);
        assert!(start_room(&j, &r, FIRST, staged));
        let mut post = room_post(&r, "50");
        post["attachments"] = files.clone();
        j.record_post(&r, "own", &post, Some(FIRST), NOW).unwrap();
        let state = j
            .finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
            .unwrap()["state"]
            .clone();
        assert_eq!(state == "posted", links, "{staged:?} {files}");
    }
}

#[test]
fn a_confirmed_room_post_authorizes_notes_only_for_its_cited_sources() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    j.enqueue(&r, "rev32", &human(&r, "32", "43"), NOW).unwrap();
    reserve_room(&j, &r, FIRST);
    assert!(start_room(&j, &r, FIRST, None));
    assert_eq!(j.note_reply_author(&r, "30", FIRST, NOW).unwrap(), None);
    j.record_post(&r, "own", &room_post(&r, "50"), Some(FIRST), NOW)
        .unwrap();
    for source in CONTEXT {
        assert_eq!(
            j.note_reply_author(&r, source, FIRST, NOW)
                .unwrap()
                .as_deref(),
            Some("40")
        );
    }
    assert_eq!(j.note_reply_author(&r, "32", FIRST, NOW).unwrap(), None);
    let add = |source: &str, author: &str, revision: &str, note: &str| {
        j.apply_note(
            &r,
            source,
            FIRST,
            note,
            author,
            revision,
            scratchpad::Mutation::Add {
                kind: "note".into(),
                text: "cited".into(),
                person_id: None,
            },
            NOW,
        )
        .unwrap()["state"]
            .clone()
    };
    assert_eq!(add("31", "42", "rev31", SECOND), "added");
    assert_eq!(add("32", "43", "rev32", THIRD), "refused");
}

#[test]
fn migration_binds_old_attempts_to_their_reply_parent() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    for id in [FIRST, SECOND, THIRD] {
        assert_eq!(j.reserve_send(&r, "30", id, "digest", NOW).unwrap(), None);
    }
    for id in [FIRST, SECOND] {
        assert!(j.start_post(&r, "30", id, "rev30", None, NOW).unwrap());
    }
    let mut post = room_post(&r, "50");
    post["type"] = 19.into();
    post["reply_to"] = "30".into();
    j.record_post(&r, "own", &post, Some(FIRST), NOW).unwrap();
    // Recreate the version 4 schema around the confirmed, started and
    // unstarted attempts.
    j.db()
        .unwrap()
        .execute_batch("DROP TABLE outbound_context; PRAGMA user_version=4;")
        .unwrap();
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let rows = j.entries(&r, "30", 0, 50).unwrap();
    assert_eq!(sent(&rows), [(SECOND, ""), (THIRD, ""), (FIRST, "50")]);
    assert_eq!(rows[0].1["state"], "unknown");
    assert_eq!(rows[1].1["reason"], "interrupted_before_post");
    // Old and new callers replay the same legacy reservation.
    assert_eq!(
        j.reserve_send(&r, "30", FIRST, "digest", NOW)
            .unwrap()
            .unwrap()["state"],
        "posted"
    );
    assert_eq!(
        j.reserve_context_send(&r, Some("30"), &["30"], SECOND, "digest", NOW)
            .unwrap()
            .unwrap()["state"],
        "unknown"
    );
    assert_eq!(
        j.note_reply_author(&r, "30", FIRST, NOW)
            .unwrap()
            .as_deref(),
        Some("40")
    );
    let version: i64 = j
        .db()
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 8);
}

#[test]
fn a_remapped_route_cannot_borrow_a_room_post_or_its_sources() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    assert!(start_room(&j, &r, FIRST, None));
    let remap = Route {
        session_id: Uuid::from_u128(2),
        ..r.clone()
    };
    // The nonce correlates the echo to the original route.
    assert_eq!(
        j.record_post(&remap, "own", &room_post(&r, "50"), Some(FIRST), NOW)
            .unwrap()["state"],
        "unknown"
    );
    assert_eq!(sent(&j.entries(&r, "30", 0, 50).unwrap()), [(FIRST, "50")]);
    assert!(j.entries(&remap, "30", 0, 50).unwrap().is_empty());
    assert!(
        !j.start_context_post(&remap, FIRST, &revisions(), None, NOW)
            .unwrap()
    );
}

fn filtered_echo(route: &Route, id: &str) -> Value {
    json!({"event":"posted", "context_state":"filtered", "guild_id":route.guild_id,
        "channel_id":route.channel_id, "message_id":id, "author_id":"40", "reply_to":null})
}

#[test]
fn the_raw_file_count_must_match_a_standalone_attempt_exactly() {
    let image = upload();
    let file = raw_file("60");
    let mut visible = room_post(&test_route(), "50");
    visible["attachments"] = json!([file]);
    let mut text = room_post(&test_route(), "50");
    text["attachments"] = json!([]);
    let mut malformed = text.clone();
    malformed["attachments"] = json!("malformed");
    let hidden = filtered_echo(&test_route(), "50");
    for (staged, body, raw, links) in [
        (None, &text, 0, true),
        (None, &hidden, 0, true),
        (None, &hidden, 1, false),
        (None, &text, 1, false),
        (None, &malformed, 0, false),
        (Some(&image), &visible, 1, true),
        (Some(&image), &hidden, 1, true),
        (Some(&image), &hidden, 0, false),
        (Some(&image), &text, 0, false),
        (Some(&image), &visible, 2, false),
        (Some(&image), &visible, 0, false),
    ] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        reserve_room(&j, &r, FIRST);
        assert!(start_room(&j, &r, FIRST, staged));
        let result = j
            .record_post_with_files(&r, "own", body, Some(FIRST), Some(&raw_files(raw)), NOW)
            .unwrap();
        let state = j
            .finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
            .unwrap()["state"]
            .clone();
        assert_eq!(state == "posted", links, "{staged:?} {body} {raw}");
        if body.get("context_state").is_some() {
            // A withheld echo discloses only its identity, matched or not.
            let rows = j.entries(&r, "30", 0, 50).unwrap();
            for view in rows.iter().map(|(_, v)| v).chain([&result]) {
                assert!(view.get("text").is_none() && view.get("attachments").is_none());
            }
            assert_eq!(result["context_state"], "filtered");
        }
    }
}

#[test]
fn a_projected_withheld_receipt_cannot_confirm_a_standalone_attempt() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    assert!(start_room(&j, &r, FIRST, None));
    j.record_post(&r, "own", &filtered_echo(&r, "50"), Some(FIRST), NOW)
        .unwrap();
    assert_eq!(
        j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
            .unwrap()["state"],
        "unknown"
    );
}

#[test]
fn a_filtered_echo_with_a_file_cannot_confirm_an_uncited_text_post() {
    let (_dir, j, r) = setup();
    assert_eq!(
        j.reserve_context_send(&r, None, &[], THIRD, "hello", NOW)
            .unwrap(),
        None
    );
    assert!(j.start_context_post(&r, THIRD, &[], None, NOW).unwrap());
    let filtered = j
        .record_post_with_files(
            &r,
            "own",
            &filtered_echo(&r, "50"),
            Some(THIRD),
            Some(&raw_files(1)),
            NOW,
        )
        .unwrap();
    assert!(filtered.get("attachments").is_none() && filtered.get("text").is_none());
    assert_eq!(
        j.reserve_context_send(&r, None, &[], THIRD, "hello", NOW)
            .unwrap(),
        Some(json!({"state":"pending"}))
    );
    j.record_post_with_files(&r, "own", &filtered_echo(&r, "51"), Some(THIRD), None, NOW)
        .unwrap();
    assert_eq!(
        j.reserve_context_send(&r, None, &[], THIRD, "hello", NOW)
            .unwrap(),
        Some(json!({"state":"posted", "channel_id":"20",
            "message_id":"51", "reply_to":null, "context_state":"filtered"}))
    );
}

fn reply_echo(route: &Route, id: &str, parent: &str, hidden: bool) -> Value {
    let mut echo = if hidden {
        filtered_echo(route, id)
    } else {
        room_post(route, id)
    };
    echo["type"] = 19.into();
    echo["reply_to"] = parent.into();
    echo
}

#[test]
fn an_extra_upload_cannot_confirm_a_text_reply_or_grant_a_note() {
    for hidden in [true, false] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        assert_eq!(
            j.reserve_context_send(&r, Some("31"), &CONTEXT, FIRST, "reply", NOW)
                .unwrap(),
            None
        );
        assert!(start_room(&j, &r, FIRST, None));
        let mut echo = reply_echo(&r, "50", "31", hidden);
        if !hidden {
            echo["attachments"] = json!([raw_file("60")]);
        }
        let seen = j
            .record_post_with_files(&r, "own", &echo, Some(FIRST), Some(&raw_files(1)), NOW)
            .unwrap();
        assert!(seen.get("attachment_sha256").is_none());
        for source in CONTEXT {
            assert_eq!(j.note_reply_author(&r, source, FIRST, NOW).unwrap(), None);
        }
        assert_eq!(
            j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
                .unwrap()["state"],
            "unknown"
        );
        // The genuine text-only echo still confirms the attempt.
        let genuine = reply_echo(&r, "51", "31", hidden);
        j.record_post_with_files(&r, "own", &genuine, Some(FIRST), None, NOW)
            .unwrap();
        assert_eq!(
            j.note_reply_author(&r, "30", FIRST, NOW)
                .unwrap()
                .as_deref(),
            Some("40")
        );
    }
}

#[test]
fn a_staged_image_is_confirmed_only_by_its_own_metadata_even_after_restart() {
    let wrong = |key: &str, value: Value| {
        let mut file = raw_file("60");
        file[key] = value;
        file
    };
    let mut missing_id = raw_file("60");
    missing_id.as_object_mut().unwrap().remove("id");
    let mut no_size = raw_file("60");
    no_size.as_object_mut().unwrap().remove("size");
    let mut optional = raw_file("60");
    for key in ["content_type", "width", "height"] {
        optional.as_object_mut().unwrap().remove(key);
    }
    for hidden in [true, false] {
        for (file, links) in [
            (raw_file("60"), true),
            (optional.clone(), true),
            (
                json!({"id":"60","filename":"notes.txt","size":1,"content_type":"text/plain"}),
                false,
            ),
            (wrong("filename", "image.jpg".into()), false),
            (wrong("size", 71.into()), false),
            (wrong("content_type", "image/jpeg".into()), false),
            (wrong("width", 9.into()), false),
            (wrong("height", 7.into()), false),
            (wrong("id", "060".into()), false),
            (missing_id.clone(), false),
            (no_size.clone(), false),
        ] {
            let (dir, j, r) = setup();
            admit(&j, &r);
            reserve_room(&j, &r, FIRST);
            assert!(start_room(&j, &r, FIRST, Some(&upload())));
            drop(j);
            let j = Journal::open(&dir.path().join("state")).unwrap();
            let mut echo = if hidden {
                filtered_echo(&r, "50")
            } else {
                room_post(&r, "50")
            };
            if !hidden {
                echo["attachments"] = json!([file]);
            }
            let raw = json!([file]);
            j.record_post_with_files(&r, "own", &echo, Some(FIRST), Some(&raw), NOW)
                .unwrap();
            // Recovery through either source shows the digest only with its proof.
            for source in CONTEXT {
                let rows = j.entries(&r, source, 0, 50).unwrap();
                let linked = rows.iter().find(|(_, v)| v["send_id"] == FIRST).unwrap();
                assert_eq!(linked.1["state"] == "posted", links, "{file} {hidden}");
                // The attempt keeps its own digest either way.
                assert!(linked.1.get("attachment_sha256").is_some());
                assert_eq!(linked.1.get("message_id").is_some(), links);
                if hidden {
                    assert!(rows.iter().all(|(_, v)| v.get("attachments").is_none()
                        && v.get("filename").is_none()
                        && v.get("text").is_none()));
                }
            }
        }
    }
}

#[test]
fn measured_images_keep_their_dimensions_and_only_gif_normalizes_its_mime() {
    for (name, mime, legacy) in [
        ("image.png", "image/png", true),
        ("image.jpg", "image/jpeg", true),
        ("image.gif", "image/gif", false),
    ] {
        let expected = expected_file(name, mime, 8, 6);
        let mut file = json!({"id":"60", "filename":name, "size":70});
        assert!(expected.proven_by(&file));
        file["width"] = 8.into();
        file["height"] = 6.into();
        file["content_type"] = mime.into();
        assert!(expected.proven_by(&file));
        for variant in [mime.to_ascii_uppercase(), format!("{mime}; version=1")] {
            file["content_type"] = variant.into();
            assert_eq!(expected.proven_by(&file), !legacy, "{file}");
        }
        file["content_type"] = Value::Null;
        for (key, wrong) in [("width", json!(7)), ("height", json!(0))] {
            let mut mismatch = file.clone();
            mismatch[key] = wrong;
            assert!(!expected.proven_by(&mismatch), "{mismatch}");
        }
    }
}

#[test]
fn video_and_document_proofs_allow_optional_unmeasured_dimensions() {
    for (name, mime) in [
        ("video.mp4", "video/mp4"),
        ("video.mov", "video/quicktime"),
        ("video.webm", "video/webm"),
        ("attachment.txt", "text/plain"),
    ] {
        let expected = expected_file(name, mime, 0, 0);
        let mut file = json!({"id":"60", "filename":name, "size":70});
        assert!(expected.proven_by(&file));
        file["content_type"] = format!("{}; charset=utf-8", mime.to_ascii_uppercase()).into();
        file["width"] = Value::Null;
        file["height"] = 1080.into();
        assert!(expected.proven_by(&file));
        file["width"] = 1920.into();
        assert!(expected.proven_by(&file));
        for wrong in [json!(0), json!(-1), json!("1920"), json!(1.5), json!(true)] {
            file["height"] = wrong;
            assert!(!expected.proven_by(&file), "{file}");
        }
        file["height"] = Value::Null;
        for wrong in [
            json!("application/octet-stream"),
            json!("image/jpeg"),
            json!(false),
        ] {
            file["content_type"] = wrong;
            assert!(!expected.proven_by(&file), "{file}");
        }
    }
}

#[test]
fn a_generic_upload_allows_discord_to_detect_a_concrete_media_type() {
    let expected = expected_file("attachment.bin", "application/octet-stream", 0, 0);
    let mut file = json!({"id":"60", "filename":"attachment.bin", "size":70});
    for detected in [
        "application/octet-stream",
        "text/plain; charset=utf-8",
        "application/vnd.example+zip",
        "audio/mpeg",
    ] {
        file["content_type"] = detected.into();
        assert!(expected.proven_by(&file), "{file}");
    }
    for (key, wrong) in [
        ("filename", json!("attachment.mp3")),
        ("size", json!(69)),
        ("id", json!("060")),
    ] {
        let mut mismatch = file.clone();
        mismatch[key] = wrong;
        assert!(!expected.proven_by(&mismatch), "{mismatch}");
    }
    for invalid in [
        "",
        "text",
        "text/",
        "/plain",
        "text/*",
        "text/plain/zip",
        "text/bad type",
    ] {
        file["content_type"] = invalid.into();
        assert!(!expected.proven_by(&file), "{file}");
    }
}

#[test]
fn a_late_file_receipt_recovers_an_unknown_send_and_replays_after_restart() {
    for (name, mime, reported) in [
        ("video.mp4", "video/mp4", "VIDEO/MP4"),
        ("video.mp4", "video/mp4", "audio/mp4"),
        ("video.mp4", "video/mp4", "application/mp4"),
        ("video.webm", "video/webm", "audio/webm"),
        ("video.m4v", "video/mp4", "video/x-m4v"),
        ("audio.m4a", "audio/mp4", "audio/x-m4a"),
        ("audio.flac", "audio/flac", "audio/x-flac"),
        ("video.mkv", "video/x-matroska", "video/matroska"),
        ("audio.ogg", "audio/ogg", "video/ogg"),
        ("audio.wav", "audio/wav", "audio/x-wav"),
        ("audio.ogg", "audio/ogg", "application/ogg"),
        ("attachment.csv", "text/csv", "text/plain; charset=utf-8"),
        ("attachment.md", "text/markdown", "TEXT/PLAIN"),
        ("attachment.json", "application/json", "text/plain"),
        ("attachment.bin", "application/octet-stream", "image/webp"),
    ] {
        let (dir, j, r) = setup();
        admit(&j, &r);
        reserve_room(&j, &r, FIRST);
        let staged = StagedUpload {
            sha256: [7; 32],
            file: expected_file(name, mime, 0, 0),
        };
        assert!(start_room(&j, &r, FIRST, Some(&staged)));
        let j = j.reopen_for_test(&dir.path().join("state"));
        let mut file = json!({"id":"60", "filename":name, "size":71, "content_type":reported,
            "width":320, "height":240});
        let echo = |j: &Journal, message: &str, file: &Value| {
            j.record_post_with_files(
                &r,
                "own",
                &filtered_echo(&r, message),
                Some(FIRST),
                Some(&json!([file])),
                NOW,
            )
            .unwrap()
        };
        echo(&j, "50", &file);
        assert_eq!(
            j.reserve_context_send(&r, None, &CONTEXT, FIRST, "room", NOW)
                .unwrap(),
            Some(json!({"state":"unknown"}))
        );
        file["size"] = 70.into();
        if name != "attachment.bin" {
            let mut mismatch = file.clone();
            mismatch["content_type"] = "image/jpeg".into();
            echo(&j, "52", &mismatch);
        }
        echo(&j, "51", &file);
        let j = j.reopen_for_test(&dir.path().join("state"));
        let replay = j
            .reserve_context_send(&r, None, &CONTEXT, FIRST, "room", NOW)
            .unwrap()
            .unwrap();
        assert_eq!(replay["state"], "posted");
        assert_eq!(replay["message_id"], "51");
        assert_eq!(replay["context_state"], "filtered");
    }
}

#[test]
fn a_version_five_image_attempt_keeps_only_its_count_and_id_evidence() {
    for (raw, links) in [
        (json!([{"id":"60","filename":"image.png"}]), true),
        (
            json!([{"id":"60","filename":"image.jpg","content_type":"image/jpeg"}]),
            true,
        ),
        (
            json!([{"id":"60","filename":"image.png","content_type":"image/png","size":9}]),
            true,
        ),
        (json!([{"id":"60","filename":"anything.bin"}]), false),
        (
            json!([{"id":"60","filename":"image.jpg","content_type":"image/png"}]),
            false,
        ),
        (
            json!([{"id":"60","filename":"image.png","content_type":"text/plain"}]),
            false,
        ),
        (json!([{"filename":"image.png"}]), false),
        (raw_files(2), false),
        (json!([]), false),
        (Value::Null, false),
    ] {
        let (dir, j, r) = setup();
        admit(&j, &r);
        reserve_room(&j, &r, FIRST);
        assert!(start_room(&j, &r, FIRST, Some(&upload())));
        // Recreate a version 5 started image attempt, which had no metadata.
        j.db()
            .unwrap()
            .execute_batch(
                "ALTER TABLE outbound_entries DROP COLUMN attachment_meta; PRAGMA user_version=5;",
            )
            .unwrap();
        drop(j);
        let j = Journal::open(&dir.path().join("state")).unwrap();
        j.record_post_with_files(
            &r,
            "own",
            &filtered_echo(&r, "50"),
            Some(FIRST),
            Some(&raw),
            NOW,
        )
        .unwrap();
        let row = &j.entries(&r, "31", 0, 50).unwrap()[0].1;
        assert_eq!(row["state"] == "posted", links, "{raw}");
        assert_eq!(row["attachment_sha256"], "07".repeat(32));
    }
}

#[test]
fn a_rate_limited_retry_cannot_swap_the_staged_upload() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    reserve_room(&j, &r, FIRST);
    assert!(start_room(&j, &r, FIRST, Some(&upload())));
    assert!(j.post_rejected(&r, FIRST, NOW).unwrap());
    let mut bytes = upload();
    bytes.sha256 = [8; 32];
    let mut resized = upload();
    resized.file.width += 1;
    for other in [None, Some(&bytes), Some(&resized)] {
        assert!(!start_room(&j, &r, FIRST, other));
    }
    assert!(start_room(&j, &r, FIRST, Some(&upload())));
}

#[test]
fn a_null_raw_upload_list_confirms_nothing() {
    for reply in [false, true] {
        let (_dir, j, r) = setup();
        admit(&j, &r);
        let parent = reply.then_some("31");
        j.reserve_context_send(&r, parent, &CONTEXT, FIRST, "text", NOW)
            .unwrap();
        assert!(start_room(&j, &r, FIRST, None));
        let echo = match parent {
            Some(parent) => reply_echo(&r, "50", parent, true),
            None => filtered_echo(&r, "50"),
        };
        j.record_post_with_files(&r, "own", &echo, Some(FIRST), Some(&Value::Null), NOW)
            .unwrap();
        assert_eq!(
            j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
                .unwrap()["state"],
            "unknown"
        );
    }
}

#[test]
fn uncited_reads_require_a_scoped_attempt_and_return_its_current_receipt() {
    let (_dir, j, r) = setup();
    let image = upload();
    j.reserve_context_send(&r, Some("90"), &[], FIRST, "image", NOW)
        .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, FIRST).unwrap(),
        Some(json!({"state":"pending", "send_id":FIRST}))
    );
    assert_eq!(j.entries(&r, "90", 0, 10).unwrap()[0].1["state"], "pending");
    assert_eq!(
        j.dispatch_post(&r, FIRST, &[], Some(&image), 2, || micros(NOW))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    let mut own = reply_echo(&r, "51", "90", false);
    own["attachments"] = raw_files(1);
    j.record_post_with_files(&r, "passive", &own, None, Some(&raw_files(1)), NOW)
        .unwrap();
    j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
        .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, FIRST).unwrap().unwrap()["state"],
        "unknown"
    );
    own["message_id"] = "52".into();
    for nonce in [Some(FIRST), None, Some(FIRST)] {
        j.record_post_with_files(&r, "own", &own, nonce, Some(&raw_files(1)), NOW)
            .unwrap();
    }
    let receipt = j.post_by_send_id(&r, FIRST).unwrap().unwrap();
    assert_eq!(receipt["message_id"], "52");
    assert_eq!(receipt["send_id"], FIRST);
    assert_eq!(receipt["attachment_sha256"], "07".repeat(32));
    assert_eq!(j.entries(&r, "90", 0, 10).unwrap()[1].1, receipt);
    assert!(j.post_by_send_id(&r, SECOND).unwrap().is_none());
    for other in [
        Route {
            session_id: Uuid::from_u128(8),
            ..r.clone()
        },
        Route {
            guild_id: "11".into(),
            ..r.clone()
        },
        Route {
            channel_id: "21".into(),
            ..r.clone()
        },
    ] {
        assert!(j.post_by_send_id(&other, FIRST).unwrap().is_none());
    }
    let gone = json!({"v":1, "event":"delete","guild_id":r.guild_id,"channel_id":r.channel_id,"message_id":"52"});
    j.record_change(&r, "gone", &gone, NOW).unwrap();
    let read = j.post_by_send_id(&r, FIRST).unwrap().unwrap();
    assert_eq!(read["state"], "deleted");
    assert!(read.get("text").is_none());
    assert_eq!(j.entries(&r, "90", 0, 10).unwrap()[1].1, read);
}

#[test]
fn uncited_receipts_require_a_known_parent_even_for_a_standalone_post() {
    let (_dir, j, r) = setup();
    j.reserve_context_send(&r, None, &[], FIRST, "room", NOW)
        .unwrap();
    assert!(j.start_context_post(&r, FIRST, &[], None, NOW).unwrap());
    let mut echo = room_post(&r, "51");
    echo.as_object_mut().unwrap().remove("reply_to");
    j.record_post(&r, "unspecified parent", &echo, Some(FIRST), NOW)
        .unwrap();
    let mut pin = room_post(&r, "52");
    pin["type"] = 6.into();
    j.record_post(&r, "pin", &pin, Some(FIRST), NOW).unwrap();
    j.record_post(
        &r,
        "wrong parent",
        &reply_echo(&r, "53", "90", false),
        Some(FIRST),
        NOW,
    )
    .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, FIRST).unwrap().unwrap()["state"],
        "pending"
    );
}

#[test]
fn dispatch_uses_the_clock_after_acquiring_the_journal() {
    let (_dir, j, r) = setup();
    admit(&j, &r);
    j.reserve_send(&r, "30", FIRST, "reply", NOW).unwrap();
    let source = [("30", "rev30".into())];
    let clock = std::cell::Cell::new(micros(NOW + LIFETIME - 1));
    let result = j
        .dispatch_post(&r, FIRST, &source, None, 1, || {
            clock.replace(micros(NOW + LIFETIME))
        })
        .unwrap();
    assert_eq!(result, PostDispatch::Changed);

    for id in [SECOND, THIRD] {
        j.reserve_context_send(&r, None, &[], id, "room", NOW + LIFETIME)
            .unwrap();
    }
    let start = NOW + LIFETIME;
    assert_eq!(
        j.dispatch_post(&r, SECOND, &[], None, 1, || micros(start))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    j.finish_send(&r, SECOND, &json!({"state":"unknown"}), start)
        .unwrap();
    clock.set(micros(start + POST_WINDOW) - 1);
    assert_eq!(
        j.dispatch_post(&r, THIRD, &[], None, 1, || clock
            .replace(micros(start + POST_WINDOW)))
            .unwrap(),
        PostDispatch::Ready(None)
    );
}

#[test]
fn a_failed_settlement_commit_is_retried_without_restarting_or_reissuing_the_post() {
    let (dir, j, r) = setup();
    j.db()
        .unwrap()
        .busy_timeout(std::time::Duration::ZERO)
        .unwrap();
    for id in [FIRST, SECOND, THIRD] {
        j.reserve_context_send(&r, None, &[], id, "room", NOW)
            .unwrap();
        assert_eq!(
            j.dispatch_post(&r, id, &[], None, 3, || micros(NOW))
                .unwrap(),
            PostDispatch::Ready(None)
        );
    }
    j.record_post(&r, "confirmed", &room_post(&r, "90"), Some(THIRD), NOW)
        .unwrap();
    let reader = Connection::open(dir.path().join("state").join(DATABASE)).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM outbound_entries")
        .unwrap();
    let unknown = json!({"state":"unknown"});
    let denied = json!({"state":"refused","reason":"forbidden"});
    let dispatched = micros(NOW) + 80_000;
    for (id, outcome) in [(FIRST, &unknown), (SECOND, &denied), (THIRD, &unknown)] {
        assert!(
            j.finish_attempt(&r, id, outcome, NOW + 1, dispatched)
                .is_err()
        );
    }
    assert!(j.post_by_send_id(&r, FIRST).is_err());
    reader.execute_batch("COMMIT").unwrap();
    assert_eq!(
        j.post_by_send_id(&r, FIRST).unwrap().unwrap()["state"],
        "unknown"
    );
    assert_eq!(
        j.post_by_send_id(&r, SECOND).unwrap().unwrap()["reason"],
        "forbidden"
    );
    assert_eq!(
        j.post_by_send_id(&r, THIRD).unwrap().unwrap()["message_id"],
        "90"
    );
    assert_eq!(
        j.reserve_context_send(&r, None, &[], FIRST, "room", NOW + 2)
            .unwrap(),
        Some(unknown)
    );
    let fresh = Uuid::from_u128(99).to_string();
    j.reserve_context_send(&r, None, &[], &fresh, "next", NOW + 60)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, &fresh, &[], None, 1, || dispatched + micros(60))
            .unwrap(),
        PostDispatch::Ready(None)
    );
}

#[test]
fn dispatch_window_begins_after_commit_and_unsettled_slots_survive_a_crash() {
    let (dir, j, r) = setup();
    for id in [FIRST, SECOND, THIRD] {
        j.reserve_context_send(&r, None, &[], id, "post", NOW)
            .unwrap();
    }
    let check = micros(NOW);
    let dispatched = check + micros(3);
    assert_eq!(
        j.dispatch_post(&r, FIRST, &[], None, 1, || check).unwrap(),
        PostDispatch::Ready(None)
    );
    // The durable reservation must never expire while the writer is in flight.
    j.maintain(NOW + 61).unwrap();
    j.finish_attempt(&r, FIRST, &json!({"state":"unknown"}), NOW + 61, dispatched)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, SECOND, &[], None, 1, || micros(NOW + 61))
            .unwrap(),
        PostDispatch::RateLimited
    );
    assert_eq!(
        j.dispatch_post(&r, THIRD, &[], None, 1, || dispatched + micros(POST_WINDOW))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    drop(j);

    let before = crate::now_micros();
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let charge = |j: &Journal| {
        j.db()
            .unwrap()
            .query_row(
                "SELECT dispatch_at_us FROM outbound_entries WHERE send_id=?1",
                [THIRD],
                |r| r.get::<_, Option<i64>>(0),
            )
            .unwrap()
    };
    let recovered = charge(&j).unwrap();
    assert!((before..=crate::now_micros()).contains(&recovered));
    assert_eq!(
        j.post_by_send_id(&r, THIRD).unwrap().unwrap()["state"],
        "unknown"
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(charge(&j), Some(recovered));
    j.maintain(recovered / MICROS_PER_SECOND + POST_WINDOW + 1)
        .unwrap();
    assert_eq!(charge(&j), None);
}

#[test]
fn fractional_window_and_cap_refusal_survive_restart_without_caller_settlement() {
    let (dir, j, r) = setup();
    let start = micros(NOW) + 800_000;
    for id in [FIRST, SECOND] {
        j.reserve_context_send(&r, None, &[], id, "room", NOW)
            .unwrap();
    }
    assert_eq!(
        j.dispatch_post(&r, FIRST, &[], None, 1, || start).unwrap(),
        PostDispatch::Ready(None)
    );
    j.finish_attempt(&r, FIRST, &json!({"state":"unknown"}), NOW + 1, start)
        .unwrap();
    j.maintain(NOW + 60).unwrap();
    let end = start + micros(POST_WINDOW);
    assert_eq!(
        j.dispatch_post(&r, SECOND, &[], None, 1, || end - 1)
            .unwrap(),
        PostDispatch::RateLimited
    );
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.post_by_send_id(&r, SECOND).unwrap().unwrap()["reason"],
        "rate_limited"
    );
    assert_eq!(
        j.reserve_context_send(&r, None, &[], SECOND, "room", NOW + 60)
            .unwrap(),
        Some(json!({"state":"refused","reason":"rate_limited"}))
    );
    j.reserve_context_send(&r, None, &[], THIRD, "room", NOW + 60)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, THIRD, &[], None, 1, || end).unwrap(),
        PostDispatch::Ready(None)
    );
}

#[test]
fn the_sliding_limit_is_shared_by_route_bindings_and_both_send_forms() {
    let (dir, j, r) = setup();
    admit(&j, &r);
    let remap = Route {
        session_id: Uuid::from_u128(2),
        ..r.clone()
    };
    j.reserve_send(&r, "30", FIRST, "reply", NOW).unwrap();
    let source = [("30", "rev30".into())];
    assert_eq!(
        j.dispatch_post(&r, FIRST, &source, None, 2, || micros(NOW))
            .unwrap(),
        PostDispatch::Ready(Some(NOW + LIFETIME))
    );
    j.record_post(
        &r,
        "first",
        &reply_echo(&r, "51", "30", false),
        Some(FIRST),
        NOW + 1,
    )
    .unwrap();
    assert_eq!(
        j.finish_attempt(&r, FIRST, &json!({"state":"unknown"}), NOW + 1, micros(NOW))
            .unwrap()["state"],
        "posted"
    );
    for id in [SECOND, THIRD] {
        j.reserve_context_send(&remap, None, &[], id, "standalone", NOW + 30)
            .unwrap();
    }
    assert_eq!(
        j.dispatch_post(&remap, SECOND, &[], None, 2, || micros(NOW + 30))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    assert_eq!(
        j.dispatch_post(&remap, THIRD, &[], None, 2, || micros(NOW + 31))
            .unwrap(),
        PostDispatch::RateLimited
    );
    j.finish_send(&remap, SECOND, &json!({"state":"unknown"}), NOW + 30)
        .unwrap();
    let refusal = json!({"state":"refused", "reason":"rate_limited"});
    assert_eq!(
        j.finish_send(&remap, THIRD, &refusal, NOW + 31).unwrap(),
        refusal
    );
    // Independent guilds and independent channels keep their own windows.
    for (n, other) in [
        Route {
            guild_id: "11".into(),
            ..r.clone()
        },
        Route {
            channel_id: "21".into(),
            ..r.clone()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let id = Uuid::from_u128(20 + n as u128).to_string();
        j.reserve_context_send(&other, None, &[], &id, "foreign", NOW + 32)
            .unwrap();
        assert_eq!(
            j.dispatch_post(&other, &id, &[], None, 1, || micros(NOW + 32))
                .unwrap(),
            PostDispatch::Ready(None)
        );
        j.finish_send(&other, &id, &json!({"state":"unknown"}), NOW + 32)
            .unwrap();
    }
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.post_by_send_id(&remap, SECOND).unwrap().unwrap()["state"],
        "unknown"
    );
    assert_eq!(
        j.reserve_context_send(&remap, None, &[], THIRD, "standalone", NOW + 59)
            .unwrap(),
        Some(refusal.clone())
    );
    let next = Uuid::from_u128(4).to_string();
    j.reserve_context_send(&remap, None, &[], &next, "standalone", NOW + 59)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&remap, &next, &[], None, 2, || micros(NOW + 59))
            .unwrap(),
        PostDispatch::RateLimited
    );
    let next = Uuid::from_u128(5).to_string();
    j.reserve_context_send(&remap, None, &[], &next, "standalone", NOW + 60)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&remap, &next, &[], None, 2, || micros(NOW + 60))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    assert_eq!(
        j.dispatch_post(&remap, THIRD, &[], None, 2, || micros(NOW + 60))
            .unwrap(),
        PostDispatch::Changed
    );
    assert_eq!(
        j.reserve_context_send(&remap, None, &[], THIRD, "standalone", NOW + 60)
            .unwrap(),
        Some(refusal)
    );
    j.finish_send(&remap, &next, &json!({"state":"unknown"}), NOW + 60)
        .unwrap();
    j.maintain(NOW + 120).unwrap();
    let charges: u32 = j
        .db()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM outbound_entries WHERE dispatch_at_us IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(charges, 0);
}

#[test]
fn concurrent_dispatch_releases_only_the_request_known_to_be_unsent() {
    let (dir, j, r) = setup();
    let ids: Vec<_> = (1..=8).map(|n| Uuid::from_u128(n).to_string()).collect();
    for id in &ids {
        j.reserve_context_send(&r, None, &[], id, "room", NOW)
            .unwrap();
    }
    let barrier = std::sync::Barrier::new(ids.len());
    let results = std::thread::scope(|threads| {
        let workers: Vec<_> = ids
            .iter()
            .map(|id| {
                threads.spawn(|| {
                    barrier.wait();
                    j.dispatch_post(&r, id, &[], None, 2, || micros(NOW))
                        .unwrap()
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|join| join.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut winning = ids
        .iter()
        .zip(&results)
        .filter(|(_, state)| **state == PostDispatch::Ready(None))
        .map(|(id, _)| id);
    let first = winning.next().unwrap();
    let second = winning.next().unwrap();
    assert!(winning.next().is_none());
    let waiting = ids
        .iter()
        .zip(&results)
        .find(|(_, state)| **state == PostDispatch::RateLimited)
        .unwrap()
        .0;
    assert_eq!(
        j.dispatch_post(&r, first, &[], None, 2, || micros(NOW))
            .unwrap(),
        PostDispatch::Changed
    );
    assert!(j.post_rejected(&r, first, NOW).unwrap());
    assert!(!j.post_rejected(&r, first, NOW).unwrap());
    assert_eq!(
        j.dispatch_post(&r, waiting, &[], None, 2, || micros(NOW))
            .unwrap(),
        PostDispatch::Changed
    );
    let new_id = Uuid::from_u128(10).to_string();
    j.reserve_context_send(&r, None, &[], &new_id, "room", NOW)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, &new_id, &[], None, 2, || micros(NOW))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    assert_eq!(
        j.dispatch_post(&r, first, &[], None, 2, || micros(NOW))
            .unwrap(),
        PostDispatch::RateLimited
    );
    // A cancellation before the request, or a definitive refusal, releases its charge.
    j.finish_send(
        &r,
        &new_id,
        &json!({"state":"refused","reason":"interrupted_before_post"}),
        NOW,
    )
    .unwrap();
    assert_eq!(
        j.post_by_send_id(&r, first).unwrap().unwrap()["reason"],
        "rate_limited"
    );
    let first = &Uuid::from_u128(11).to_string();
    j.reserve_context_send(&r, None, &[], first, "room", NOW + 1)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, first, &[], None, 2, || micros(NOW + 1))
            .unwrap(),
        PostDispatch::Ready(None)
    );
    assert!(j.post_rejected(&r, first, NOW + 1).unwrap());
    // Restart during backoff. The definite 429 left no charge; the uncertain send kept one.
    drop(j);
    let j = Journal::open(&dir.path().join("state")).unwrap();
    assert_eq!(
        j.post_by_send_id(&r, first).unwrap().unwrap()["reason"],
        "interrupted_before_post"
    );
    assert_eq!(
        j.post_by_send_id(&r, second).unwrap().unwrap()["state"],
        "unknown"
    );
    let next = Uuid::from_u128(9).to_string();
    j.reserve_context_send(&r, None, &[], &next, "room", NOW + 2)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, &next, &[], None, 1, || micros(NOW + 2))
            .unwrap(),
        PostDispatch::RateLimited
    );
    let next = Uuid::from_u128(12).to_string();
    j.reserve_context_send(&r, None, &[], &next, "room", NOW + 2)
        .unwrap();
    assert_eq!(
        j.dispatch_post(&r, &next, &[], None, 2, || micros(NOW + 2))
            .unwrap(),
        PostDispatch::Ready(None)
    );
}

#[test]
fn late_standalone_receipts_resolve_unknowns_only_on_the_original_destination() {
    for nonce_first in [true, false] {
        let (_dir, j, r) = setup();
        j.reserve_context_send(&r, None, &[], FIRST, "room", NOW)
            .unwrap();
        assert!(j.start_context_post(&r, FIRST, &[], None, NOW).unwrap());
        j.finish_send(&r, FIRST, &json!({"state":"unknown"}), NOW)
            .unwrap();
        let later = NOW + RETENTION + 1;
        j.maintain(later).unwrap();
        let remap = Route {
            session_id: Uuid::from_u128(8),
            ..r.clone()
        };
        let echo = room_post(&r, "90");
        for nonce in if nonce_first {
            [Some(FIRST), None]
        } else {
            [None, Some(FIRST)]
        } {
            let observed = if nonce.is_some() { &remap } else { &r };
            j.record_post(observed, "own", &echo, nonce, later).unwrap();
            if nonce.is_none() && !nonce_first {
                assert_eq!(
                    j.post_by_send_id(&r, FIRST).unwrap().unwrap()["state"],
                    "unknown"
                );
            }
        }
        assert_eq!(
            j.post_by_send_id(&r, FIRST).unwrap().unwrap()["message_id"],
            "90"
        );
        assert!(j.post_by_send_id(&remap, FIRST).unwrap().is_none());
        assert!(j.post_author(&remap, "90").unwrap().is_none());
        assert!(j.peek(&remap, later).unwrap().is_none());
    }
}
