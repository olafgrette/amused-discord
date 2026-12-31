use super::*;

const NONCE: &str = "EyAsUhDkQfOXvQS5hoNzNA";

fn args() -> Value {
    json!({"channel_id":"81","send_id":SEND,"text":CONTENT})
}

fn mine() -> Value {
    let mut raw = message("110", "42", CONTENT);
    raw["author"]["bot"] = true.into();
    raw["nonce"] = NONCE.into();
    raw
}

impl Fixture {
    pub(super) async fn post(&self, args: &Value) -> Value {
        self.discord
            .invoke_with_journal(
                Some(&self.journal),
                "discord.post",
                args,
                Duration::from_secs(4),
            )
            .await
    }

    fn spawn_post(&self, request: Value) -> JoinHandle<Value> {
        let journal = self.journal.clone();
        let discord = self.discord.clone();
        tokio::spawn(async move {
            discord
                .invoke_with_journal(
                    Some(&journal),
                    "discord.post",
                    &request,
                    Duration::from_secs(4),
                )
                .await
        })
    }
}

#[tokio::test]
async fn expiry_after_commit_prevents_the_write_and_releases_capacity() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        r#"post_rate_limit_per_minute = {"81"=1}"#,
    )
    .await;
    let now = now_seconds();
    let admitted = now - 900;
    f.admit(admitted);
    f.journal
        .reserve_send(f.route(), PARENT, SEND, "reply", admitted)
        .unwrap();
    let revision = author_revision(&f.state.lock().unwrap().parent, None);
    let dispatch = f
        .journal
        .dispatch_post(f.route(), SEND, &[(PARENT, revision)], None, 1, || {
            (now - 1) * 1_000_000
        })
        .unwrap();
    let PostDispatch::Ready(expiry) = dispatch else {
        panic!("valid at reservation")
    };
    assert_eq!(expiry, Some(now));
    let mut attempt = Attempt {
        discord: &f.discord,
        journal: &f.journal,
        route: f.route(),
        send_id: SEND.into(),
        phase: Phase::Checking,
    };
    let request = f
        .discord
        .client
        .post(format!("{}/channels/81/messages", f.discord.base));
    let refusal = attempt
        .post(request, Instant::now() + Duration::from_secs(2), expiry)
        .await
        .unwrap_err();
    assert_eq!(attempt.finish(refusal), refused("expired"));
    assert!(f.state.lock().unwrap().posts.is_empty());
    let mut next = args();
    next["send_id"] = Uuid::from_u128(2).to_string().into();
    f.responses([Some((403, json!({})))]);
    assert_eq!(f.post(&next).await, refused("forbidden"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn standalone_payload_replay_and_route_scope() {
    let f = Fixture::new().await;
    let (seen, release) = f.gate("/channels/81/messages");
    f.responses([Some((200, mine()))]);
    let sender = f.spawn_post(args());
    seen.await.unwrap();
    assert_eq!(f.post(&args()).await, json!({"state":"pending"}));
    let mut changed = args();
    changed["text"] = "different".into();
    assert_eq!(f.post(&changed).await, refused("invalid"));
    release.send(()).unwrap();
    let receipt = sender.await.unwrap();
    assert_eq!(
        receipt,
        json!({"state":"posted","channel_id":"81","message_id":"110","reply_to":null,"text":CONTENT})
    );
    f.state.lock().unwrap().grant = READ_HISTORY;
    assert_eq!(f.post(&args()).await, receipt);
    let mut elsewhere = args();
    elsewhere["channel_id"] = "83".into();
    assert_eq!(f.post(&elsewhere).await, refused("forbidden"));
    f.state.lock().unwrap().grant = 1 << 10;
    assert_eq!(f.post(&args()).await, refused("forbidden"));
    let state = f.state.lock().unwrap();
    assert_eq!((state.scans, state.message_reads), (0, 0));
    assert_eq!(
        state.posts,
        vec![json!({"content":CONTENT,"nonce":NONCE,"enforce_nonce":true,
        "allowed_mentions":{"parse":[]},"flags":1<<12})]
    );
}

#[tokio::test]
async fn mentions_only_keeps_receipts_and_the_rolling_limit_without_echoes() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        "intake_mode = {'81'='mentions-or-replies'}\npost_rate_limit_per_minute = {'81'=1}",
    )
    .await;
    f.responses([Some((200, mine()))]);
    let receipt = f.post(&args()).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(f.post(&args()).await, receipt);
    let mut next = args();
    next["send_id"] = Uuid::from_u128(2).to_string().into();
    assert_eq!(f.post(&next).await, refused("rate_limited"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    assert!(f.journal.peek(f.route(), now_seconds()).unwrap().is_none());
}

#[tokio::test]
async fn mentions_only_checks_delivery_and_omits_ambient_ids_on_stale_refusals() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        "intake_mode = {'81'='mentions-or-replies'}",
    )
    .await;
    let now = now_seconds();
    f.state.lock().unwrap().parent["mentions"] = json!([{"id":"42"}]);
    f.admit(now);
    let mut arrow = super::args();
    assert_eq!(f.post(&arrow).await, refused("unavailable"));
    let item = f.journal.peek(f.route(), now).unwrap().unwrap();
    assert!(f.journal.claim_item(f.route(), &item, now).unwrap());
    f.journal.accept(item.id, "ack", now).unwrap();
    arrow["send_id"] = Uuid::from_u128(2).to_string().into();
    f.state.lock().unwrap().later = json!([message("105", "84", "ambient")]);
    assert_eq!(f.call(&arrow).await, refused("stale"));
    f.state.lock().unwrap().later = json!([]);
    arrow["send_id"] = Uuid::from_u128(3).to_string().into();
    assert_eq!(f.call(&arrow).await["state"], "posted");
    assert!(f.journal.peek(f.route(), now).unwrap().is_none());
}

#[tokio::test]
async fn mentions_only_reports_a_deleted_arrow_instead_of_retrying_after_429() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        "intake_mode = {'81'='mentions-or-replies'}",
    )
    .await;
    let now = now_seconds();
    f.state.lock().unwrap().parent["mentions"] = json!([{"id":"42"}]);
    f.admit(now);
    let item = f.journal.peek(f.route(), now).unwrap().unwrap();
    assert!(f.journal.claim_item(f.route(), &item, now).unwrap());
    f.journal.accept(item.id, "ack", now).unwrap();
    f.responses([Some((429, json!({"retry_after":0})))]);
    let (seen, release) = f.gate("/channels/81/messages");
    let sender = f.spawn_post(super::args());
    seen.await.unwrap();
    f.journal
        .note_unseen_delete(f.route(), PARENT, now)
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(sender.await.unwrap(), refused("deleted"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn directed_reply_without_citations_uses_only_the_discord_reference() {
    let f = Fixture::new().await;
    let request = super::args();
    f.journal
        .note_unseen_delete(f.route(), PARENT, now_seconds())
        .unwrap();
    assert_eq!(f.post(&request).await["state"], "posted");
    assert_eq!(f.call(&request).await, refused("invalid"));

    let mut missing = request;
    missing["send_id"] = Uuid::from_u128(1).to_string().into();
    f.responses([Some((404, json!({"code":10008})))]);
    let result = f.post(&missing).await;
    assert_eq!(result, refused("unavailable"));
    assert_eq!(f.post(&missing).await, result);
    let state = f.state.lock().unwrap();
    assert_eq!((state.scans, state.message_reads), (0, 0));
    assert_eq!(state.posts.len(), 2);
    for payload in &state.posts {
        assert_eq!(
            payload["message_reference"],
            json!({
                "type":0, "channel_id":"81", "message_id":PARENT, "fail_if_not_exists":true
            })
        );
        assert_eq!(
            payload["allowed_mentions"],
            json!({"parse":[],"replied_user":false})
        );
    }
}

#[tokio::test]
async fn explicit_context_and_legacy_implicit_parent_share_the_reservation() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let legacy = super::args();
    let mut cited = legacy.clone();
    cited["context_message_ids"] = json!([PARENT]);
    let result = f.post(&cited).await;
    assert_eq!(result["state"], "posted");
    assert_eq!(f.call(&legacy).await, result);
    assert_eq!(f.post(&legacy).await, refused("invalid"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn remapping_the_session_hides_the_old_uncited_receipt() {
    let mut f = Fixture::new().await;
    f.responses([Some((200, mine()))]);
    assert_eq!(f.post(&args()).await["state"], "posted");
    let discord = Arc::get_mut(&mut f.discord).unwrap();
    let config = Arc::get_mut(&mut discord.config).unwrap();
    config.routes.get_mut("81").unwrap().session_id = Uuid::from_u128(2);
    assert_eq!(f.post(&args()).await, refused("invalid"));
    let state = f.state.lock().unwrap();
    assert_eq!(
        (state.posts.len(), state.scans, state.message_reads),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn supplied_context_requires_one_to_fifty_unique_ids() {
    let f = Fixture::new().await;
    for invalid in [
        Value::Null,
        json!([]),
        json!([PARENT, PARENT]),
        json!([1]),
        json!(["0100"]),
        json!("100"),
        json!((1000..=1050).map(|id| id.to_string()).collect::<Vec<_>>()),
    ] {
        let mut request = super::args();
        request["context_message_ids"] = invalid;
        assert_eq!(f.post(&request).await, refused("invalid"));
    }
    assert_eq!(f.state.lock().unwrap().grants, 0);
}

#[tokio::test]
async fn posts_and_legacy_sends_share_the_dispatch_cap() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        r#"post_rate_limit_per_minute = {"81"=2}"#,
    )
    .await;
    f.admit(now_seconds());
    let mut legacy = super::args();
    f.responses([Some((403, json!({})))]);
    assert_eq!(f.call(&legacy).await, refused("forbidden"));
    legacy["send_id"] = Uuid::from_u128(1).to_string().into();
    f.responses([Some((429, json!({"retry_after":0}))), Some((200, posted()))]);
    let posted = f.call(&legacy).await;
    assert_eq!(posted["state"], "posted");
    let mut uncited = args();
    uncited["send_id"] = Uuid::from_u128(2).to_string().into();
    f.responses([None]);
    assert_eq!(f.post(&uncited).await, json!({"state":"unknown"}));
    assert_eq!(f.call(&legacy).await, posted);
    for (id, is_legacy) in [(3, true), (4, false)] {
        let mut request = if is_legacy { super::args() } else { args() };
        request["send_id"] = Uuid::from_u128(id).to_string().into();
        let result = if is_legacy {
            f.call(&request).await
        } else {
            f.post(&request).await
        };
        assert_eq!(result, refused("rate_limited"));
        if is_legacy {
            request["context_message_ids"] = json!([PARENT]);
        }
        assert_eq!(f.post(&request).await, result);
    }
    assert_eq!(f.state.lock().unwrap().posts.len(), 4);
}

#[tokio::test]
async fn uncited_429_retry_rechecks_write_permission_and_releases_its_slot() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        r#"post_rate_limit_per_minute = {"81"=1}"#,
    )
    .await;
    f.responses([Some((429, json!({"retry_after":0})))]);
    let (seen, release) = f.gate("/channels/81/messages");
    let sender = f.spawn_post(args());
    seen.await.unwrap();
    // The first POST still holds the only slot.
    let mut second = args();
    second["send_id"] = Uuid::from_u128(2).to_string().into();
    assert_eq!(f.post(&second).await, refused("rate_limited"));
    let original = f.state.lock().unwrap().grant;
    f.state.lock().unwrap().grant = READ_HISTORY;
    release.send(()).unwrap();
    assert_eq!(sender.await.unwrap(), refused("forbidden"));
    f.state.lock().unwrap().grant = original;
    // The earlier refusal remains final after the 429 frees the slot.
    assert_eq!(f.post(&second).await, refused("rate_limited"));
    let mut third = super::args();
    third["send_id"] = Uuid::from_u128(3).to_string().into();
    assert_eq!(f.post(&third).await["state"], "posted");
    let state = f.state.lock().unwrap();
    assert_eq!(
        (state.posts.len(), state.scans, state.message_reads),
        (2, 0, 0)
    );
}

#[tokio::test]
async fn retry_after_429_must_reacquire_the_slot() {
    let f = Fixture::with_settings(
        tempfile::tempdir().unwrap(),
        r#"post_rate_limit_per_minute = {"81"=1}"#,
    )
    .await;
    f.responses([Some((429, json!({"retry_after":0})))]);
    let (first, release) = f.gate("/channels/81/messages");
    let (retry, resume) = f.gate("/channels/81/permissions/member/42");
    let sender = f.spawn_post(args());
    first.await.unwrap();
    release.send(()).unwrap();
    retry.await.unwrap();
    let mut next = super::args();
    next["send_id"] = Uuid::from_u128(2).to_string().into();
    assert_eq!(f.post(&next).await["state"], "posted");
    resume.send(()).unwrap();
    assert_eq!(sender.await.unwrap(), refused("rate_limited"));
    assert_eq!(f.post(&args()).await, refused("rate_limited"));
    let state = f.state.lock().unwrap();
    assert_eq!(
        (state.posts.len(), state.scans, state.message_reads),
        (2, 0, 0)
    );
}

#[tokio::test]
async fn lost_or_invalid_receipt_never_reposts_and_nonce_echo_recovers() {
    for response in [None, Some((503, json!({}))), Some((200, posted()))] {
        let f = Fixture::new().await;
        f.responses([response]);
        assert_eq!(f.post(&args()).await, json!({"state":"unknown"}));
        assert_eq!(f.post(&args()).await, json!({"state":"unknown"}));
        let raw = mine();
        let body = project(&raw, f.route(), None, "42", &f.discord.config).unwrap();
        f.journal
            .record_post(
                f.route(),
                &author_revision(&raw, None),
                &body,
                Some(SEND),
                now_seconds(),
            )
            .unwrap();
        assert_eq!(f.post(&args()).await["state"], "posted");
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    }
}

#[tokio::test]
async fn cancellation_before_or_after_dispatch_settles_the_reservation() {
    for (path, expected) in [
        (HISTORY, refused("interrupted_before_post")),
        ("/channels/81/messages", json!({"state":"unknown"})),
    ] {
        let f = Fixture::new().await;
        let mut request = args();
        if path == HISTORY {
            f.admit(now_seconds());
            request["context_message_ids"] = json!([PARENT]);
        }
        let (seen, release) = f.gate(path);
        let sender = f.spawn_post(request.clone());
        seen.await.unwrap();
        sender.abort();
        assert!(sender.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        assert_eq!(f.post(&request).await, expected);
    }
}

#[tokio::test]
async fn filtered_arguments_and_malformed_receipts_stay_private() {
    let f = Fixture::new().await;
    let mut bad = args();
    bad["text"] = "withheld".into();
    assert_eq!(f.post(&bad).await, refused("filtered"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 0);
    for (index, (key, value)) in [
        ("type", json!(19)),
        ("author", json!({"id":"87","bot":true})),
        ("channel_id", json!("82")),
        ("guild_id", json!("99")),
        ("webhook_id", json!("42")),
        ("content", Value::Null),
        ("content", json!("")),
        ("nonce", Value::Null),
        ("nonce", json!("another")),
        (
            "message_reference",
            json!({"message_id":"100","channel_id":"81"}),
        ),
        ("message_snapshots", json!([{}])),
        ("flags", json!(1 << 14)),
        ("attachments", json!([{"id":"901"}])),
    ]
    .into_iter()
    .enumerate()
    {
        let mut request = args();
        let id = Uuid::from_u128(index as u128);
        request["send_id"] = id.to_string().into();
        let mut raw = mine();
        raw["nonce"] = URL_SAFE_NO_PAD.encode(id.as_bytes()).into();
        raw["content"] = "withheld".into();
        raw[key] = value;
        f.responses([Some((200, raw))]);
        assert_eq!(f.post(&request).await, json!({"state":"unknown"}), "{key}");
    }
}
