use super::*;
use crate::config::DEFAULT_PROACTIVE_COOLDOWN_SECONDS as DEFAULT_COOLDOWN;

const LATEST: &str = "/channels/81/messages?limit=1";
const NONCE: &str = "EyAsUhDkQfOXvQS5hoNzNA";

fn args() -> Value {
    json!({"channel_id":"81","opportunity_id":SEND,"text":CONTENT})
}

fn mine() -> Value {
    let mut raw = message("110", "42", CONTENT);
    raw["author"]["bot"] = true.into();
    raw["nonce"] = NONCE.into();
    raw
}

impl Fixture {
    async fn baseline(&self) -> SendResult<Option<String>> {
        self.discord
            .proactive_baseline(self.route(), Instant::now() + Duration::from_secs(4))
            .await
    }

    async fn offer(&self) {
        let latest = self.baseline().await.unwrap();
        assert!(
            self.journal
                .offer_proactive(
                    self.route(),
                    SEND,
                    latest.as_deref(),
                    DEFAULT_COOLDOWN,
                    now_seconds()
                )
                .unwrap()
        );
    }

    async fn proactive(&self, args: &Value) -> Value {
        self.discord
            .invoke_with_journal(
                Some(&self.journal),
                "discord.post_proactive",
                args,
                Duration::from_secs(4),
            )
            .await
    }

    fn spawn_proactive(&self) -> JoinHandle<Value> {
        let journal = self.journal.clone();
        let discord = self.discord.clone();
        tokio::spawn(async move {
            discord
                .invoke_with_journal(
                    Some(&journal),
                    "discord.post_proactive",
                    &args(),
                    Duration::from_secs(4),
                )
                .await
        })
    }
}

fn snowflake(age_seconds: i64) -> String {
    (((now_seconds() - age_seconds) * 1000 - 1_420_070_400_000) << 22).to_string()
}

#[tokio::test]
async fn fresh_foreground_create_during_last_history_response() {
    for delivered_then_deleted in [false, true] {
        let f = Fixture::new().await;
        f.offer().await;
        let (seen, release) = f.gate(LATEST);
        f.responses([Some((200, mine()))]);
        let sender = f.spawn_proactive();
        seen.await.unwrap();
        let id = snowflake(0);
        let latest = message(&id, "84", "new human message");
        {
            let mut peer = f.state.lock().unwrap();
            peer.parent = latest.clone();
            peer.later = json!([latest]);
        }
        let now = now_seconds();
        f.admit(now);
        let create = f.journal.peek(f.route(), now).unwrap().unwrap();
        if delivered_then_deleted {
            assert!(f.journal.claim(f.route(), create.id, now).unwrap());
            f.journal.accept(create.id, "create", now).unwrap();
            let deletion =
                json!({"event":"delete","guild_id":"80","channel_id":"81","message_id":id});
            f.journal
                .enqueue(f.route(), "delete", &deletion, now)
                .unwrap();
            let delete = f.journal.peek(f.route(), now).unwrap().unwrap();
            assert!(f.journal.claim(f.route(), delete.id, now).unwrap());
            f.journal.accept(delete.id, "delete", now).unwrap();
            f.state.lock().unwrap().later = json!([]);
        }
        release.send(()).unwrap();
        assert_eq!(sender.await.unwrap(), refused("stale"));
        assert_eq!(f.proactive(&args()).await, refused("stale"));
        assert!(f.state.lock().unwrap().posts.is_empty());
    }
}

#[tokio::test]
async fn offer_expiry_during_journal_commit() {
    for (lock, retry) in [
        ("BEGIN IMMEDIATE", false),
        ("BEGIN; SELECT count(*) FROM proactive_offers", true),
    ] {
        let f = Fixture::new().await;
        let expiry = now_seconds() + 2;
        assert!(
            f.journal
                .offer_proactive(
                    f.route(),
                    SEND,
                    None,
                    DEFAULT_COOLDOWN,
                    expiry - crate::journal::PROACTIVE_TTL
                )
                .unwrap()
        );
        let (seen, release) = f.gate(if retry {
            "/channels/81/messages"
        } else {
            LATEST
        });
        if retry {
            f.responses([Some((429, json!({"retry_after":0}))), Some((200, mine()))]);
        } else {
            f.responses([Some((200, mine()))]);
        }
        let sender = f.spawn_proactive();
        seen.await.unwrap();
        let release_history = if retry {
            let (seen_history, release_history) = f.gate(LATEST);
            release.send(()).unwrap();
            seen_history.await.unwrap();
            release_history
        } else {
            release
        };
        let db = rusqlite::Connection::open(f.root.path().join("state/journal.sqlite3")).unwrap();
        db.execute_batch(lock).unwrap();
        let unlock = std::thread::spawn(move || {
            while now_seconds() <= expiry {
                std::thread::sleep(Duration::from_millis(25));
            }
            db.execute_batch("COMMIT").unwrap();
        });
        assert!(now_seconds() < expiry);
        release_history.send(()).unwrap();
        assert_eq!(sender.await.unwrap(), refused("expired"));
        unlock.join().unwrap();
        assert_eq!(f.proactive(&args()).await, refused("expired"));
        assert_eq!(f.state.lock().unwrap().posts.len(), usize::from(retry));
        assert!(
            f.journal
                .offer_proactive(
                    f.route(),
                    "00000000-0000-4000-8000-000000000001",
                    None,
                    DEFAULT_COOLDOWN,
                    now_seconds()
                )
                .unwrap()
        );
    }
}

#[tokio::test]
async fn definite_post_refusals_release_the_channel_cooldown() {
    for stale_after_429 in [true, false] {
        let f = Fixture::new().await;
        f.offer().await;
        let result = if stale_after_429 {
            let (seen, release) = f.gate("/channels/81/messages");
            f.responses([Some((429, json!({"retry_after":0})))]);
            let sender = f.spawn_proactive();
            seen.await.unwrap();
            f.state.lock().unwrap().later = json!([message("101", "84", "different history")]);
            release.send(()).unwrap();
            sender.await.unwrap()
        } else {
            f.responses([Some((403, json!({})))]);
            f.proactive(&args()).await
        };
        assert_eq!(
            result,
            refused(if stale_after_429 {
                "stale"
            } else {
                "forbidden"
            })
        );
        assert_eq!(f.proactive(&args()).await, result);
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
        assert!(
            f.journal
                .offer_proactive(
                    f.route(),
                    "00000000-0000-4000-8000-000000000001",
                    None,
                    DEFAULT_COOLDOWN,
                    now_seconds() + crate::journal::PROACTIVE_TTL
                )
                .unwrap()
        );
    }
}

#[tokio::test]
async fn baseline_uses_latest_scoped_snowflake_across_all_authors() {
    let f = Fixture::new().await;
    assert_eq!(f.baseline().await.unwrap(), None);
    let old = snowflake(1801);
    let recent = snowflake(1790);
    let future = snowflake(-10);
    for (author, bot, webhook) in [
        ("84", false, None),
        ("87", true, None),
        ("95", true, Some("95")),
    ] {
        for (id, expected) in [
            (&old, Ok(Some(old.clone()))),
            (&recent, Err(refused("stale"))),
            (&future, Err(refused("history_gap"))),
        ] {
            // A filtered caption cannot conceal author activity. History can omit guild_id.
            f.state.lock().unwrap().later = json!([{"id":id, "channel_id":"81", "author":{"id":author,"bot":bot}, "webhook_id":webhook,"content":"withheld"}]);
            assert_eq!(f.baseline().await, expected);
        }
    }
    f.state.lock().unwrap().later = json!([message(&old, "42", "withheld")]);
    assert_eq!(f.baseline().await, Err(refused("stale")));
    let row = message(&old, "84", "withheld");
    for (key, value) in [
        ("id", json!("0100")),
        ("channel_id", json!("82")),
        ("guild_id", Value::Null),
        ("guild_id", json!("90")),
        ("author", json!({"id":"bad"})),
        ("webhook_id", json!(12)),
    ] {
        let mut bad = row.clone();
        bad[key] = value;
        f.state.lock().unwrap().later = json!([bad]);
        assert_eq!(f.baseline().await, Err(refused("history_gap")), "{key}");
    }
    for bad in [json!({}), json!([row, row])] {
        f.state.lock().unwrap().later = bad;
        assert_eq!(f.baseline().await, Err(refused("history_gap")));
    }
    let deadline = Instant::now() + Duration::from_secs(4);
    assert_eq!(
        f.discord
            .proactive_baseline(&f.discord.config.routes["82"], deadline)
            .await,
        Err(refused("forbidden"))
    );
}

#[tokio::test]
async fn standalone_payload_replay_and_route_scope() {
    let f = Fixture::new().await;
    f.offer().await;
    let (seen, release) = f.gate("/channels/81/messages");
    f.responses([Some((200, mine()))]);
    let sender = f.spawn_proactive();
    seen.await.unwrap();
    assert_eq!(f.proactive(&args()).await, json!({"state":"pending"}));
    let mut changed = args();
    changed["text"] = "different".into();
    assert_eq!(f.proactive(&changed).await, refused("invalid"));
    release.send(()).unwrap();
    let receipt = sender.await.unwrap();
    assert_eq!(
        receipt,
        json!({"state":"posted","channel_id":"81","message_id":"110","reply_to":null,"text":CONTENT})
    );
    f.state.lock().unwrap().grant = READ_HISTORY;
    assert_eq!(f.proactive(&args()).await, receipt);
    let mut elsewhere = args();
    elsewhere["channel_id"] = "82".into();
    assert_eq!(f.proactive(&elsewhere).await, refused("forbidden"));
    f.state.lock().unwrap().grant = 1 << 10;
    assert_eq!(f.proactive(&args()).await, refused("forbidden"));
    let state = f.state.lock().unwrap();
    assert_eq!(state.scans, 2);
    assert_eq!(
        state.posts,
        vec![json!({"content":CONTENT,"nonce":NONCE,"enforce_nonce":true,
        "allowed_mentions":{"parse":[]},"flags":1<<12})]
    );
}

#[tokio::test]
async fn activity_after_wake_and_rejected_post_requires_fresh_baseline() {
    for after_rejection in [false, true] {
        for failure in ["stale", "forbidden"] {
            let f = Fixture::new().await;
            f.state.lock().unwrap().later = json!([message("100", "84", "withheld")]);
            f.offer().await;
            let pending = if after_rejection {
                f.responses([Some((429, json!({"retry_after":0})))]);
                let (seen, release) = f.gate("/channels/81/messages");
                let sender = f.spawn_proactive();
                seen.await.unwrap();
                Some((sender, release))
            } else {
                None
            };
            if failure == "stale" {
                // A different old bot message also invalidates the frozen baseline.
                f.state.lock().unwrap().later = json!([message("101", "87", "withheld")]);
            } else {
                // This is an explicitly configured thread. A channel-send grant cannot substitute.
                f.state.lock().unwrap().grant = READ_HISTORY | ATTACH_FILES | (1 << 11);
            }
            let result = if let Some((sender, release)) = pending {
                release.send(()).unwrap();
                sender.await.unwrap()
            } else {
                f.proactive(&args()).await
            };
            assert_eq!(result, refused(failure));
            assert_eq!(f.proactive(&args()).await, result);
            assert_eq!(
                f.state.lock().unwrap().posts.len(),
                usize::from(after_rejection)
            );
        }
    }
}

#[tokio::test]
async fn lost_or_invalid_receipt_never_reposts_and_nonce_echo_recovers() {
    for response in [None, Some((503, json!({}))), Some((200, posted()))] {
        let f = Fixture::new().await;
        f.offer().await;
        f.responses([response]);
        assert_eq!(f.proactive(&args()).await, json!({"state":"unknown"}));
        assert_eq!(f.proactive(&args()).await, json!({"state":"unknown"}));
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
        assert_eq!(f.proactive(&args()).await["state"], "posted");
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    }
}

#[tokio::test]
async fn cancellation_before_or_after_dispatch_settles_the_reservation() {
    for (path, expected) in [
        (LATEST, refused("interrupted_before_post")),
        ("/channels/81/messages", json!({"state":"unknown"})),
    ] {
        let f = Fixture::new().await;
        f.offer().await;
        let (seen, release) = f.gate(path);
        let sender = f.spawn_proactive();
        seen.await.unwrap();
        sender.abort();
        assert!(sender.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        assert_eq!(f.proactive(&args()).await, expected);
    }
}

#[tokio::test]
async fn filtered_arguments_and_malformed_receipts_stay_private() {
    let f = Fixture::new().await;
    f.offer().await;
    let mut bad = args();
    bad["text"] = "withheld".into();
    assert_eq!(f.proactive(&bad).await, refused("filtered"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 0);
    for (key, value) in [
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
    ] {
        let mut raw = mine();
        raw["content"] = "withheld".into();
        raw[key] = value;
        assert!(
            f.discord
                .confirm_post(&raw, f.route(), "42", None, NONCE)
                .is_none(),
            "{key}"
        );
    }
}
