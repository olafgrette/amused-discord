use super::*;
use crate::intake::author_revision_in_guild;
use crate::journal::scratchpad::Mutation;

const SEND: &str = "00000000-0000-4000-8000-000000000001";
const NOTE: &str = "00000000-0000-4000-8000-000000000002";
const OTHER: &str = "00000000-0000-4000-8000-000000000003";
const TEXT: &str = "Use the Tuesday maintenance window.";

fn human(id: &str, author: &str) -> Value {
    let mut raw = message(id, "A public message.");
    raw["author"]["id"] = author.into();
    raw["timestamp"] = "2099-01-01T00:00:00Z".into();
    raw
}

fn reply(id: &str, author: &str, parent: &Value) -> Value {
    let mut raw = human(id, author);
    raw["type"] = 19.into();
    raw["message_reference"] = json!({"channel_id":"81","message_id":parent["id"]});
    raw["referenced_message"] = parent.clone();
    raw
}

fn grant() -> [Step; 3] {
    [
        app(),
        channel("81", "80", "public"),
        perms("81", HISTORY | (1 << 11) | (1 << 15)),
    ]
}

fn get(raw: &Value) -> Step {
    http(
        &format!("GET /channels/81/messages/{}", raw["id"].as_str().unwrap()),
        200,
        raw.clone(),
    )
}

fn args(action: &str) -> Value {
    let mut args =
        json!({"channel_id":"81","reply_to":"100","send_id":SEND,"note_id":NOTE,"action":action});
    if action == "add" {
        args["kind"] = "decision".into();
        args["text"] = TEXT.into();
    }
    args
}

fn projection(peer: &Peer, raw: &Value) -> Value {
    project(
        raw,
        peer.discord.route("81").unwrap(),
        None,
        "42",
        &peer.discord.config,
    )
    .unwrap()
}

fn journal() -> (tempfile::TempDir, Journal) {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    (dir, journal)
}

fn admit(peer: &Peer, journal: &Journal, raw: &Value) -> String {
    let route = peer.discord.route("81").unwrap();
    let body = projection(peer, raw);
    let revision = author_revision_in_guild(raw, body["reply_to"].as_str(), Some(&route.guild_id));
    journal
        .enqueue(route, &revision, &body, now_seconds())
        .unwrap();
    while let Some(item) = journal.peek(route, now_seconds()).unwrap() {
        assert!(journal.claim_item(route, &item, now_seconds()).unwrap());
        journal
            .accept(item.id, "fixture-muse-id", now_seconds())
            .unwrap();
    }
    revision
}

fn confirmed(peer: &Peer, journal: &Journal, source: &Value, send_id: &str, post: &str) -> String {
    let revision = admit(peer, journal, source);
    let route = peer.discord.route("81").unwrap();
    let parent = source["id"].as_str().unwrap();
    assert!(
        journal
            .reserve_send(route, parent, send_id, "digest", now_seconds())
            .unwrap()
            .is_none()
    );
    assert!(
        journal
            .start_post(route, parent, send_id, &revision, None, now_seconds())
            .unwrap()
    );
    let body = projection(peer, &reply(post, "42", source));
    assert_eq!(
        journal
            .record_post(route, "posted", &body, Some(send_id), now_seconds())
            .unwrap()["state"],
        "posted"
    );
    revision
}

async fn call(peer: &Peer, journal: &Journal, args: &Value) -> Value {
    peer.discord
        .invoke_with_journal(
            Some(journal),
            "discord.scratchpad",
            args,
            Duration::from_secs(2),
        )
        .await
}

#[tokio::test]
async fn confirmed_public_send_add_pin_resolve_and_history() {
    let source = human("100", "84");
    let next = human("104", "87");
    let mut posted = reply("101", "42", &source);
    posted["author"]["bot"] = true.into();
    let mut steps = Vec::from(grant());
    steps.extend([
        get(&source),
        http(
            "GET /channels/81/messages?after=100&limit=51",
            200,
            json!([]),
        ),
        http("POST /channels/81/messages", 200, posted),
    ]);
    for _ in 0..2 {
        steps.extend(grant());
        steps.push(get(&source)); // add and pin use the same cited source.
    }
    steps.extend(grant());
    steps.extend([get(&next), get(&source)]);
    steps.extend(scopes());
    steps.push(http(
        "GET /channels/81/messages?limit=21",
        200,
        json!([source]),
    ));
    steps.extend(grant());
    steps.push(get(&source));
    let peer = Peer::new(steps).await;
    let (_dir, journal) = journal();
    let route = peer.discord.route("81").unwrap();
    admit(&peer, &journal, &source);
    assert_eq!(
        call(&peer, &journal, &args("add")).await["state"],
        "refused"
    );
    let sent = peer
        .discord
        .invoke_with_journal(
            Some(&journal),
            "discord.send",
            &json!({"channel_id":"81","reply_to":"100","send_id":SEND,"text":"Acknowledged."}),
            Duration::from_secs(2),
        )
        .await;
    assert_eq!(sent["state"], "posted", "{sent}");
    assert_eq!(
        call(&peer, &journal, &args("add")).await,
        json!({"state":"added","note_id":NOTE})
    );
    assert_eq!(
        call(&peer, &journal, &args("pin")).await,
        json!({"state":"pinned","note_id":NOTE})
    );
    let body = projection(&peer, &next);
    let notes = peer
        .discord
        .scratchpad_context(&journal, route, &body)
        .await;
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].text, TEXT);
    assert!(notes[0].pinned);
    let history = peer.call("discord.read", json!({"channel_id":"81"})).await;
    assert_eq!(history["messages"][0]["message_id"], "100");
    assert!(!history.to_string().contains(TEXT));
    assert_eq!(
        call(&peer, &journal, &args("resolve")).await,
        json!({"state":"resolved","note_id":NOTE})
    );
    assert!(
        peer.discord
            .scratchpad_context(&journal, route, &body)
            .await
            .is_empty()
    );
    peer.finish().await;
}

#[tokio::test]
async fn malformed_or_sensitive_mutations_are_body_free() {
    let peer = Peer::new(vec![]).await;
    let (_dir, journal) = journal();
    for (field, value) in [
        ("action", json!("lookup")),
        ("extra", json!("read")),
        ("kind", json!("task")),
        ("kind", Value::Null),
        ("person_id", Value::Null),
        ("person_id", json!("81/99")),
        ("text", json!("☃".repeat(301))),
        ("text", json!("one\u{2028}two")),
        ("text", json!("one\r\ntwo")),
        ("text", json!("   ")),
        ("reply_to", json!("0")),
        ("send_id", json!("bad")),
        ("note_id", json!("bad")),
    ] {
        let mut value_args = args("add");
        value_args[field] = value;
        assert_eq!(
            call(&peer, &journal, &value_args).await,
            json!({"state":"refused","reason":"invalid"})
        );
    }
    for action in ["pin", "resolve"] {
        let mut malformed = args(action);
        malformed["kind"] = "note".into();
        assert_eq!(
            call(&peer, &journal, &malformed).await,
            json!({"state":"refused","reason":"invalid"})
        );
    }
    for text in [
        "a private identifier",
        "https://cdn.discordapp.com/attachments/81/1/file.png?ex=abcd&is=ab&hm=cd",
        "fixture-only-token",
    ] {
        let mut secret = args("add");
        secret["text"] = text.into();
        assert_eq!(
            call(&peer, &journal, &secret).await,
            json!({"state":"refused","reason":"filtered"})
        );
    }
    peer.finish().await;
}

#[tokio::test]
async fn rejects_unverified_sources_authors_and_permissions() {
    let source = human("100", "84");
    let mut variations = vec![];
    for (key, value) in [
        ("id", json!("99")),
        ("channel_id", json!("82")),
        ("guild_id", json!("90")),
        ("webhook_id", json!("7")),
        ("type", json!(6)),
        ("content", json!("private")),
        ("flags", json!(1)),
        ("message_snapshots", json!([{}])),
        (
            "message_reference",
            json!({"channel_id":"82","message_id":"99"}),
        ),
        ("author", json!({"id":"84","bot":true})),
        ("author", json!({"id":"84","system":true})),
        ("author", json!({"id":"85"})),
        ("content", json!("revised")),
    ] {
        let mut raw = source.clone();
        raw[key] = value;
        variations.push(raw);
    }
    let mut steps = vec![];
    for raw in &variations {
        steps.extend(grant());
        steps.push(http("GET /channels/81/messages/100", 200, raw.clone()));
    }
    steps.extend(grant());
    steps.push(get(&source));
    steps.extend([app(), channel("81", "80", "public"), perms("81", 1 << 10)]);
    steps.push(http(
        "GET /applications/@me",
        200,
        json!({"flags":0,"bot":{"id":"42"}}),
    ));
    steps.extend([
        http(
            "GET /applications/@me",
            200,
            json!({"flags":1<<19,"bot":{"id":"43"}}),
        ),
        channel("81", "80", "public"),
        http(
            "GET /channels/81/permissions/member/43",
            200,
            json!({"permissions":HISTORY.to_string()}),
        ),
    ]);
    let peer = Peer::new(steps).await;
    let (_dir, journal) = journal();
    confirmed(&peer, &journal, &source, SEND, "101");
    for key in ["reply_to", "send_id", "channel_id"] {
        let mut other = args("add");
        other[key] = if key == "send_id" { OTHER } else { "82" }.into();
        assert_eq!(call(&peer, &journal, &other).await["state"], "refused");
    }
    for _ in variations {
        let result = call(&peer, &journal, &args("add")).await;
        assert_eq!(result["state"], "refused", "{result}");
        assert_eq!(result.as_object().unwrap().len(), 2);
    }
    let mut impersonated = args("add");
    impersonated["person_id"] = "85".into();
    for args in [impersonated, args("add"), args("add"), args("add")] {
        assert_eq!(call(&peer, &journal, &args).await["state"], "refused");
    }
    assert!(
        journal
            .note_candidates(
                peer.discord.route("81").unwrap(),
                &["84", "85"],
                now_seconds()
            )
            .unwrap()
            .is_empty()
    );
    peer.finish().await;
}

#[tokio::test]
async fn verified_parent_participates_and_shared_sources_are_fetched_once() {
    let source = human("100", "84");
    let parent = human("103", "84");
    let next = reply("105", "88", &parent);
    let mut mention = human("106", "88");
    mention["mentions"] = json!([{"id":"84"}]);
    let mut bot = next.clone();
    bot["referenced_message"]["author"]["bot"] = true.into();
    let mut changed = source.clone();
    changed["content"] = "changed since the add".into();
    let mut steps = Vec::from(grant());
    steps.extend([get(&next), get(&source)]);
    steps.extend(grant());
    steps.push(get(&bot));
    steps.extend(grant());
    steps.extend([get(&next), get(&changed)]);
    let peer = Peer::new(steps).await;
    let (_dir, journal) = journal();
    let revision = confirmed(&peer, &journal, &source, SEND, "101");
    let route = peer.discord.route("81").unwrap();
    for id in [NOTE, OTHER] {
        assert_eq!(
            journal
                .apply_note(
                    route,
                    "100",
                    SEND,
                    id,
                    "84",
                    &revision,
                    Mutation::Add {
                        kind: "note".into(),
                        text: TEXT.into(),
                        person_id: Some("84".into())
                    },
                    now_seconds()
                )
                .unwrap()["state"],
            "added"
        );
    }
    let mention = projection(&peer, &mention);
    let source = projection(&peer, &source);
    let body = projection(&peer, &next);
    let ctx = |trigger| peer.discord.scratchpad_context(&journal, route, trigger);
    assert!(ctx(&mention).await.is_empty());
    assert!(ctx(&source).await.is_empty());
    assert_eq!(ctx(&body).await.len(), 2);
    assert!(ctx(&body).await.is_empty());
    assert!(ctx(&body).await.is_empty());
    assert!(
        journal
            .note_candidates(route, &["84"], now_seconds())
            .unwrap()
            .is_empty()
    );
    peer.finish().await;
}

#[tokio::test]
async fn pin_with_later_reply_rechecks_original_source() {
    let source = human("100", "84");
    let later = human("200", "87");
    let mut filtered = source.clone();
    filtered["content"] = "private material".into();
    let mut steps = Vec::from(grant());
    steps.push(get(&source));
    for original in [&source, &filtered] {
        steps.extend(grant());
        steps.extend([get(&later), get(original)]);
    }
    let peer = Peer::new(steps).await;
    let (_dir, journal) = journal();
    let route = peer.discord.route("81").unwrap();
    confirmed(&peer, &journal, &source, SEND, "101");
    assert_eq!(call(&peer, &journal, &args("add")).await["state"], "added");
    confirmed(&peer, &journal, &later, OTHER, "201");
    let mut pin = args("pin");
    pin["reply_to"] = "200".into();
    pin["send_id"] = OTHER.into();
    assert_eq!(
        call(&peer, &journal, &pin).await,
        json!({"state":"pinned","note_id":NOTE})
    );
    assert_eq!(call(&peer, &journal, &pin).await["state"], "refused");
    assert!(
        journal
            .note_for_pin(route, NOTE, now_seconds())
            .unwrap()
            .is_none()
    );
    peer.finish().await;
}

#[tokio::test]
async fn stalled_lookup_keeps_note_and_deleted_pin_withdraws_it() {
    let source = human("100", "84");
    let next = human("105", "88");
    let mut steps = Vec::from(grant());
    steps.push(get(&source));
    steps.extend(grant());
    steps.push(get(&next));
    steps.push(Step("GET /channels/81/messages/100".into(), Reply::Stall));
    steps.extend(grant());
    steps.push(http(
        "GET /channels/81/messages/100",
        404,
        json!({"code":10008}),
    ));
    let peer = Peer::new(steps).await;
    let (_dir, journal) = journal();
    let route = peer.discord.route("81").unwrap();
    confirmed(&peer, &journal, &source, SEND, "101");
    assert_eq!(call(&peer, &journal, &args("add")).await["state"], "added");
    let start = Instant::now();
    let notes = tokio::time::timeout(
        Duration::from_secs(3),
        peer.discord
            .scratchpad_context(&journal, route, &projection(&peer, &next)),
    )
    .await
    .expect("optional lookup exceeded its two-second budget");
    assert!(notes.is_empty());
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(
        journal
            .note_for_pin(route, NOTE, now_seconds())
            .unwrap()
            .is_some()
    );
    assert_eq!(
        call(&peer, &journal, &args("pin")).await["state"],
        "refused"
    );
    assert!(
        journal
            .note_for_pin(route, NOTE, now_seconds())
            .unwrap()
            .is_none()
    );
    peer.finish().await;
}
