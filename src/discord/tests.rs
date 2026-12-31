use super::*;
use std::collections::VecDeque;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

mod avatar;
mod scratchpad;

enum Reply {
    Http(u16, Value),
    Wire(&'static str),
    GlobalLimitBody(oneshot::Receiver<()>),
    Disconnect,
    Stall,
}

struct Step(String, Reply);

fn http(line: &str, status: u16, value: Value) -> Step {
    Step(line.to_string(), Reply::Http(status, value))
}

fn app() -> Step {
    http(
        "GET /applications/@me",
        200,
        json!({"id":"470","bot":{"id":"42"},"flags":1<<19}),
    )
}

fn channel(id: &str, guild: &str, name: &str) -> Step {
    http(
        &format!("GET /channels/{id}"),
        200,
        json!({"id":id,"guild_id":guild,"type":0,"name":name}),
    )
}

fn scopes() -> [Step; 2] {
    [app(), channel("81", "80", "builds")]
}

fn perms(id: &str, bits: u64) -> Step {
    http(
        &format!("GET /channels/{id}/permissions/member/42"),
        200,
        json!({"permissions":bits.to_string()}),
    )
}

const HISTORY: u64 = (1 << 10) | (1 << 16);

fn message(id: &str, text: &str) -> Value {
    json!({"id":id,"channel_id":"81","author":{"id":"84","username":"human"},"timestamp":"2026-01-01T00:00:00Z","type":0,"content":text})
}

struct Peer {
    discord: Discord,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn new(steps: Vec<Step>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            bot_token = "fixture-only-token"
            owner_user_id = "84"
            private_phrases = ["private"]
            muse_skills_dir = "skills"
            [guilds."80"]
            privacy_memory = {"81" = "friends"}
            intake_mode = {"84" = "mentions-or-replies"}
            bot_exchange_limit = {"81" = 0, "84" = 0}
            [guilds."80".channels]
            "81" = "502975d7-ae79-4320-b154-5af11414b781"
            "82" = "502975d7-ae79-4320-b154-5af11414b782"
            "83" = "502975d7-ae79-4320-b154-5af11414b783"
            "84" = "502975d7-ae79-4320-b154-5af11414b784"
        "#,
        )
        .unwrap();
        let config = Config::load(&path, None).unwrap();
        let mut discord = Discord::new(Arc::new(config)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        discord.base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, mut stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut steps = VecDeque::from(steps);
            loop {
                let mut conn = tokio::select! {
                    accepted = listener.accept() => BufReader::new(accepted.unwrap().0),
                    _ = &mut stopped => break,
                };
                let mut line = String::new();
                conn.read_line(&mut line).await.unwrap();
                let expected = steps.pop_front().expect("unexpected request");
                assert_eq!(line.trim_end(), format!("{} HTTP/1.1", expected.0));
                let mut auth = false;
                let mut length = None;
                loop {
                    line.clear();
                    assert!(conn.read_line(&mut line).await.unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = line.split_once(':') {
                        if key.eq_ignore_ascii_case("authorization") {
                            assert_eq!(value.trim(), "Bot fixture-only-token");
                            auth = true;
                        } else if key.eq_ignore_ascii_case("content-length") {
                            length = Some(value.trim().to_owned());
                        }
                    }
                }
                assert!(auth);
                if expected.0.starts_with("PUT ") {
                    assert_eq!(length.as_deref(), Some("0"), "reaction PUT body length");
                }
                if expected.0 == "PATCH /users/@me" {
                    let mut bytes = vec![0; length.unwrap().parse().unwrap()];
                    conn.read_exact(&mut bytes).await.unwrap();
                    avatar::verify_patch(&bytes);
                }
                match expected.1 {
                    Reply::Http(status, value) => {
                        let body = if status == 204 {
                            String::new()
                        } else {
                            value.to_string()
                        };
                        let response = format!(
                            "HTTP/1.1 {status} test\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        conn.get_mut().write_all(response.as_bytes()).await.unwrap();
                    }
                    Reply::Disconnect => (),
                    Reply::Wire(response) => {
                        conn.get_mut().write_all(response.as_bytes()).await.unwrap();
                    }
                    Reply::GlobalLimitBody(release) => {
                        let stream = conn.get_mut();
                        stream.write_all(b"HTTP/1.1 429 Limited\r\nX-RateLimit-Scope: global\r\nConnection: close\r\n\r\n").await.unwrap();
                        release.await.unwrap();
                        stream
                            .write_all(br#"{"global":true,"retry_after":0.05}"#)
                            .await
                            .unwrap();
                    }
                    Reply::Stall => {
                        // The client must drop the in-flight request when its budget expires.
                        line.clear();
                        assert_eq!(conn.read_line(&mut line).await.unwrap(), 0);
                    }
                }
            }
            assert!(steps.is_empty(), "{} unused responses", steps.len());
        });
        Self {
            discord,
            stop,
            server,
        }
    }

    async fn call(&self, command: &str, args: Value) -> Value {
        self.discord
            .invoke(command, &args, Duration::from_secs(2))
            .await
    }

    async fn finish(self) {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(2), self.server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn concurrent_reads_wait_for_the_global_retry_body_within_their_own_deadline() {
    let (release, gate) = oneshot::channel();
    let peer = Peer::new(vec![
        Step("GET /applications/@me".into(), Reply::GlobalLimitBody(gate)),
        app(),
        app(),
    ])
    .await;
    let discord = &peer.discord;
    let route = discord.route("82").unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let first = discord.get("/applications/@me", deadline);
    let second = async {
        tokio::time::timeout_at(deadline, async {
            while discord.typing_allowed(route) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let read = discord.get("/applications/@me", deadline);
        tokio::pin!(read);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut read)
                .await
                .is_err(),
            "a feasible read must wait for the global delay"
        );
        let short = discord.get(
            "/applications/@me",
            Instant::now() + Duration::from_millis(10),
        );
        assert!(matches!(short.await, Err(Failure::Unavailable)));
        release.send(()).unwrap();
        read.await
    };
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap()["id"], "470");
    assert_eq!(second.unwrap()["id"], "470");
    peer.finish().await;
}

#[tokio::test]
async fn a_short_global_retry_from_the_json_body_fits_the_read_deadline() {
    let path = "GET /applications/@me";
    let peer = Peer::new(vec![
        Step(path.into(), Reply::Wire("HTTP/1.1 429 Limited\r\nConnection: close\r\nX-RateLimit-Scope: global\r\n\r\n{\"global\":true,\"retry_after\":0.02}")),
        app(),
    ]).await;
    let result = peer
        .discord
        .get("/applications/@me", Instant::now() + Duration::from_secs(2))
        .await;
    assert_eq!(result.unwrap()["id"], "470");
    peer.finish().await;
}

#[tokio::test]
async fn a_global_limit_on_preflight_get_suppresses_other_channels() {
    for global in [true, false] {
        let mut steps = vec![http(
            "GET /applications/@me",
            429,
            json!({"retry_after":60,"global":global}),
        )];
        if !global {
            steps.push(http(
                "GET /channels/82/permissions/member/42",
                200,
                json!({"permissions":"0"}),
            ));
        }
        let peer = Peer::new(steps).await;
        let deadline = Instant::now() + Duration::from_secs(2);
        assert!(matches!(
            peer.discord.get("/applications/@me", deadline).await,
            Err(Failure::Unavailable)
        ));
        let route = peer.discord.route("82").unwrap();
        assert_eq!(peer.discord.typing_allowed(route), !global);
        let other = peer
            .discord
            .get("/channels/82/permissions/member/42", deadline)
            .await;
        assert_eq!(other.is_ok(), !global);
        peer.finish().await;
    }
}

#[tokio::test]
async fn typing_observes_the_json_scope_even_without_rate_limit_headers() {
    for global in [false, true] {
        let peer = Peer::new(vec![http(
            "POST /channels/81/typing",
            429,
            json!({"global":global, "retry_after":60.0}),
        )])
        .await;
        let discord = &peer.discord;
        let first = discord.route("81").unwrap();
        let other = discord.route("82").unwrap();
        assert!(matches!(
            discord
                .post_typing(first, Instant::now() + Duration::from_secs(2))
                .await,
            Err(Failure::Unavailable)
        ));
        assert!(!discord.typing_allowed(first));
        assert_eq!(discord.typing_allowed(other), !global);
        peer.finish().await;
    }
}

#[tokio::test]
async fn lists_only_accessible_routes_and_filters_names() {
    let peer = Peer::new(vec![
        app(),
        channel("81", "80", "private-room"),
        perms("81", HISTORY),
        app(),
        channel("82", "99", "foreign"),
        channel("83", "80", "unreadable"),
        perms("83", 1 << 10),
        channel("84", "80", "builds"),
        perms("84", HISTORY),
    ])
    .await;
    let one = peer.call("discord.list_channels", json!({"limit":1})).await;
    assert_eq!(
        one,
        json!({"channels":[{"channel_id":"81","skill_name":"amused-discord","privacy_memory":"friends","bot_exchange_limit":0,"intake_mode":"full"}],
            "next_cursor":"channels:offset:1"})
    );
    let two = peer
        .call(
            "discord.list_channels",
            json!({"cursor":one["next_cursor"]}),
        )
        .await;
    assert_eq!(
        two,
        json!({"channels":[{"channel_id":"84","name":"builds","skill_name":"amused-discord-public-agents",
            "privacy_memory":"public-only","bot_exchange_limit":0,"intake_mode":"mentions-or-replies"}],"next_cursor":null})
    );
    peer.finish().await;
}

#[tokio::test]
async fn direct_route_rechecks_address_and_revision_before_delivery_and_command_access() {
    let mut raw = message("100", "<@42> question");
    raw["channel_id"] = "84".into();
    raw["timestamp"] = "2099-01-01T00:00:00Z".into();
    raw["mentions"] = json!([{"id":"42"}]);
    let mut no_mention = raw.clone();
    no_mention["mentions"] = json!([]);
    let mut edited = raw.clone();
    edited["content"] = "<@42> changed".into();
    let mut steps = Vec::new();
    for response in [no_mention, edited.clone(), raw.clone()] {
        steps.extend([
            app(),
            channel("84", "80", "games"),
            perms("84", HISTORY | (1 << 11) | (1 << 15)),
            http("GET /channels/84/messages/100", 200, response),
        ]);
    }
    let peer = Peer::new(steps).await;
    let discord = &peer.discord;
    let route = discord.route("84").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let now = now_seconds();
    let body = project(&raw, route, None, "42", &discord.config).unwrap();
    journal
        .enqueue(
            route,
            &crate::intake::author_revision(&raw, None),
            &body,
            now,
        )
        .unwrap();
    let item = journal.peek(route, now).unwrap().unwrap();
    for _ in 0..2 {
        assert!(matches!(
            discord.delivery_view(&journal, route, &item).await,
            DeliveryView::Withhold { .. }
        ));
    }
    assert!(matches!(
        discord.delivery_view(&journal, route, &item).await,
        DeliveryView::Ready { .. }
    ));
    assert!(journal.claim_item(route, &item, now).unwrap());
    journal.accept(item.id, "ack", now).unwrap();
    for (id, emoji) in [("bad", "👍"), ("101", "invalid")] {
        let args = json!({"channel_id":"84","message_id":id,"emoji":emoji});
        assert_eq!(
            discord
                .invoke_with_journal(
                    Some(&journal),
                    "discord.react",
                    &args,
                    Duration::from_secs(2)
                )
                .await,
            Failure::Invalid.response()
        );
    }
    for (command, args) in [
        (
            "discord.react",
            json!({"channel_id":"84","message_id":"101","emoji":"👍"}),
        ),
        (
            "discord.fetch_attachment",
            json!({"channel_id":"84","message_id":"101"}),
        ),
    ] {
        let outcome = discord
            .invoke_with_journal(Some(&journal), command, &args, Duration::from_secs(2))
            .await;
        assert_eq!(outcome, Failure::Forbidden.response());
    }
    assert!(discord.message_route(Some(&journal), "84", "100").is_ok());
    assert!(
        discord
            .check_message_access(Some(&journal), route, &raw, "42")
            .is_ok()
    );
    assert!(
        discord
            .check_message_access(Some(&journal), route, &edited, "42")
            .is_err()
    );
    peer.finish().await;
}

#[tokio::test]
async fn mixed_channel_skills_count_toward_the_page_budget() {
    let expected = json!({"channels":[
        {"channel_id":"83","name":"builds","skill_name":"amused-discord",
            "privacy_memory":"public-only","bot_exchange_limit":6,"intake_mode":"full"},
        {"channel_id":"84","name":"","skill_name":"amused-discord-public-agents",
            "privacy_memory":"public-only","bot_exchange_limit":0,"intake_mode":"mentions-or-replies"}
    ], "next_cursor":null});
    let name = "x".repeat(PAGE_BYTES - ascii_json_len(&expected));
    let overflow = format!("{name}x");
    let mut steps = vec![];
    for last_name in [&name, &overflow] {
        steps.extend([
            app(),
            channel("83", "80", "builds"),
            perms("83", HISTORY),
            channel("84", "80", last_name),
            perms("84", HISTORY),
        ]);
    }
    steps.extend([app(), channel("84", "80", &overflow), perms("84", HISTORY)]);
    let peer = Peer::new(steps).await;
    let command = "discord.list_channels";
    let args = json!({"cursor":"channels:offset:2"});
    let mut exact = peer.call(command, args.clone()).await;
    assert_eq!(ascii_json_len(&exact), PAGE_BYTES);
    exact["channels"][1]["name"] = "".into();
    assert_eq!(exact, expected);

    let first = peer.call(command, args).await;
    assert_eq!(first["channels"], json!([expected["channels"][0]]));
    assert_eq!(first["next_cursor"], "channels:offset:3");
    let last = peer
        .call(command, json!({"cursor":first["next_cursor"]}))
        .await;
    assert!(ascii_json_len(&last) <= PAGE_BYTES);
    assert_eq!(last["channels"].as_array().unwrap().len(), 1);
    assert_eq!(last["channels"][0]["channel_id"], "84");
    assert_eq!(last["next_cursor"], Value::Null);
    peer.finish().await;
}

#[tokio::test]
async fn channel_list_continues_after_an_empty_page_and_a_stalled_route() {
    let peer = Peer::new(vec![
        http(
            "GET /applications/@me",
            200,
            json!({"id":"470","flags_new":"524288"}),
        ),
        http("GET /users/@me", 200, json!({"id":"42","bot":true})),
        channel("81", "80", "denied"),
        perms("81", 0),
        app(),
        http("GET /channels/82", 403, Value::Null),
        Step("GET /channels/83".into(), Reply::Stall),
        app(),
        channel("83", "80", "ok"),
        perms("83", HISTORY),
        http("GET /channels/84", 404, Value::Null),
    ])
    .await;
    let command = "discord.list_channels";
    let first = peer.call(command, json!({"limit":1})).await;
    assert_eq!(
        first,
        json!({"channels":[], "next_cursor":"channels:offset:1"})
    );
    let second = peer
        .discord
        .invoke(
            command,
            &json!({"cursor":first["next_cursor"]}),
            Duration::from_millis(200),
        )
        .await;
    assert_eq!(
        second,
        json!({"channels":[], "next_cursor":"channels:offset:2"})
    );
    let third = peer
        .call(command, json!({"cursor":second["next_cursor"]}))
        .await;
    assert_eq!(
        third,
        json!({"channels":[{"channel_id":"83","name":"ok","skill_name":"amused-discord","privacy_memory":"public-only",
            "bot_exchange_limit":6,"intake_mode":"full"}], "next_cursor":null})
    );
    peer.finish().await;
}

#[tokio::test]
async fn history_advances_across_withheld_rows_and_orders_each_page() {
    let mut steps = vec![];
    let mut newest = message("106", "newest");
    newest["privacy_memory"] = "nothing".into();
    newest["bot_exchange_limit"] = 200.into();
    for (suffix, messages) in [
        (
            "",
            vec![newest, message("105", "older"), message("104", "private")],
        ),
        (
            "&before=105",
            vec![
                message("104", "private"),
                message("103", "private"),
                message("102", "ok"),
            ],
        ),
        (
            "&before=103",
            vec![message("102", "ok"), message("101", "ok")],
        ),
    ] {
        steps.extend(scopes());
        steps.push(http(
            &format!("GET /channels/81/messages?limit=3{suffix}"),
            200,
            json!(messages),
        ));
    }
    let peer = Peer::new(steps).await;
    let mut args = json!({"channel_id":"81","limit":2});
    for expected in [vec!["105", "106"], vec![], vec!["101", "102"]] {
        let page = peer.call("discord.read", args.clone()).await;
        assert_eq!(page["privacy_memory"], "friends");
        assert_eq!(page["bot_exchange_limit"], 0);
        let ids: Vec<_> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                assert!(m.get("privacy_memory").is_none());
                assert!(m.get("bot_exchange_limit").is_none());
                m["message_id"].as_str().unwrap()
            })
            .collect();
        assert_eq!(ids, expected);
        args["cursor"] = page["next_cursor"].clone();
    }
    assert_eq!(args["cursor"], Value::Null);
    peer.finish().await;
}

#[tokio::test]
async fn history_includes_policy_in_the_exact_page_limit() {
    let path = "GET /channels/81/messages?limit=21";
    let mut args = json!({"channel_id":"81"});
    // Measure the projected fields and wrapper once with empty message text.
    let mut steps = Vec::from(scopes());
    steps.push(http(
        path,
        200,
        json!([message("102", ""), message("101", "")]),
    ));
    let probe = Peer::new(steps).await;
    let base = probe.call("discord.read", args.clone()).await;
    assert_eq!(base["messages"].as_array().unwrap().len(), 2);
    probe.finish().await;

    let remaining = PAGE_BYTES - ascii_json_len(&base);
    // Each pair of emoji adds 24 bytes after ASCII escaping.
    let newer = "😀".repeat(remaining / 24);
    let older = newer.clone() + &"x".repeat(remaining % 24);
    let overflow = older.clone() + "x";
    let mut steps = vec![];
    for text in [&older, &overflow] {
        steps.extend(scopes());
        steps.push(http(
            path,
            200,
            json!([message("102", &newer), message("101", text)]),
        ));
    }
    steps.extend(scopes());
    steps.push(http(
        "GET /channels/81/messages?limit=21&before=102",
        200,
        json!([message("101", &overflow)]),
    ));
    let peer = Peer::new(steps).await;
    let exact = peer.call("discord.read", args.clone()).await;
    assert_eq!(ascii_json_len(&exact), PAGE_BYTES);
    assert_eq!(exact["messages"].as_array().unwrap().len(), 2);
    assert!(exact["next_cursor"].is_null());

    for id in ["102", "101"] {
        let page = peer.call("discord.read", args.clone()).await;
        assert!(ascii_json_len(&page) <= PAGE_BYTES);
        let rows = page["messages"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["message_id"], id);
        args["cursor"] = page["next_cursor"].clone();
    }
    assert_eq!(args["cursor"], Value::Null);
    peer.finish().await;
}

#[tokio::test]
async fn empty_history_requires_permission_and_http_errors_fail_closed() {
    let mut steps = vec![];
    let path = "GET /channels/82/messages?limit=21";
    for bits in [1 << 10, HISTORY] {
        steps.extend([app(), channel("82", "80", "room")]);
        steps.push(http(path, 200, json!([])));
        steps.push(perms("82", bits));
    }
    steps.extend([app(), channel("82", "80", "room")]);
    steps.push(http(path, 500, json!({"message":"private"})));
    let peer = Peer::new(steps).await;
    for expected in [
        Failure::Forbidden.response(),
        json!({"messages":[], "next_cursor":null, "privacy_memory":"public-only", "bot_exchange_limit":6}),
        Failure::Unavailable.response(),
    ] {
        assert_eq!(
            peer.call("discord.read", json!({"channel_id":"82"})).await,
            expected
        );
    }
    peer.finish().await;
}

fn react_args(emoji: &str) -> Value {
    json!({"channel_id":"81","message_id":"101","emoji":emoji})
}

fn target(m: Value) -> Step {
    http("GET /channels/81/messages/101", 200, m)
}

#[tokio::test]
async fn requires_content_access_and_a_visible_target_before_put() {
    let mut steps = vec![
        http("GET /applications/@me", 200, json!({"id":"42","flags":0})),
        http("GET /applications/@me", 200, json!({"id":"42","flags":0})),
    ];
    for m in [message("101", "private handoff"), message("102", "other")] {
        steps.extend(scopes());
        steps.push(target(m));
    }
    let peer = Peer::new(steps).await;
    assert_eq!(
        peer.call("discord.read", json!({"channel_id":"81"})).await,
        Failure::Unavailable.response()
    );
    for failure in [Failure::Unavailable, Failure::Filtered, Failure::Forbidden] {
        assert_eq!(
            peer.call("discord.react", react_args("👍")).await,
            failure.response()
        );
    }
    peer.finish().await;
}

#[tokio::test]
async fn only_discord_unknown_message_confirms_a_deletion() {
    let path = "GET /channels/81/messages/100";
    let peer = Peer::new(vec![
        http(path, 404, json!({"code":10003})),
        http(path, 404, json!({"code":10008})),
    ])
    .await;
    let route = &peer.discord.config.routes["81"];
    let deadline = Instant::now() + Duration::from_secs(2);
    assert!(matches!(
        peer.discord.get_message(route, "100", deadline).await,
        Err(Failure::Unavailable)
    ));
    assert!(matches!(
        peer.discord.get_message(route, "100", deadline).await,
        Err(Failure::Missing)
    ));
    peer.finish().await;
}

#[tokio::test]
async fn recovery_pages_fit_with_large_escaped_text_and_refilter_old_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let stamp: String = rusqlite::Connection::open_in_memory()
        .unwrap()
        .query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |row| {
            row.get(0)
        })
        .unwrap();
    let mut parent = message("100", &"😀".repeat(3900));
    parent["timestamp"] = stamp.as_str().into();
    let mut calls = vec![];
    calls.extend(scopes());
    calls.push(perms("81", HISTORY));
    calls.push(http("GET /channels/81/messages/100", 200, parent.clone()));
    calls.extend(scopes());
    calls.push(perms("81", HISTORY));
    let peer = Peer::new(calls).await;
    let route = &peer.discord.config.routes["81"];
    let projected = project(&parent, route, None, "42", &peer.discord.config).unwrap();
    journal
        .enqueue(
            route,
            &crate::intake::author_revision(&parent, None),
            &projected,
            now_seconds(),
        )
        .unwrap();
    for (id, text) in [
        ("101", "😀".repeat(2000)),
        (
            "102",
            "private caption from an earlier configuration".to_string(),
        ),
    ] {
        let post = json!({"v":1, "event":"posted","guild_id":"80","channel_id":"81","message_id":id,
            "reply_to":"100","author_id":"42","author_is_bot":true,"type":19,"timestamp":stamp,
            "text":text,"attachments":[{"id":"500","filename":"private filename"}]});
        journal
            .record_post(route, id, &post, None, now_seconds())
            .unwrap();
    }
    let mut args = json!({"channel_id":"81","reply_to":"100"});
    let first = peer
        .discord
        .invoke_with_journal(
            Some(&journal),
            "discord.read",
            &args,
            Duration::from_secs(2),
        )
        .await;
    assert_eq!(first["trigger"]["state"], "active");
    assert_eq!(first["privacy_memory"], "friends");
    assert_eq!(first["bot_exchange_limit"], 0);
    assert!(first["trigger"].get("privacy_memory").is_none());
    assert!(first["trigger"].get("bot_exchange_limit").is_none());
    assert_eq!(first["entries"], json!([]));
    assert!(ascii_json_len(&first) <= PAGE_BYTES);
    args["cursor"] = first["next_cursor"]
        .as_str()
        .expect("continuation after trigger")
        .into();
    let mut wrong_parent = args.clone();
    wrong_parent["reply_to"] = "99".into();
    assert_eq!(
        peer.discord
            .invoke_with_journal(
                Some(&journal),
                "discord.read",
                &wrong_parent,
                Duration::from_secs(2)
            )
            .await,
        Failure::Invalid.response()
    );
    let next = peer
        .discord
        .invoke_with_journal(
            Some(&journal),
            "discord.read",
            &args,
            Duration::from_secs(2),
        )
        .await;
    assert!(next.get("trigger").is_none());
    assert_eq!(next["privacy_memory"], "friends");
    assert_eq!(next["bot_exchange_limit"], 0);
    assert!(ascii_json_len(&next) <= PAGE_BYTES);
    assert_eq!(next["entries"][0]["message_id"], "101");
    assert!(next["entries"][0].get("privacy_memory").is_none());
    assert!(next["entries"][0].get("bot_exchange_limit").is_none());
    assert_eq!(next["entries"][1]["context_state"], "filtered");
    assert!(next["entries"][1].get("text").is_none());
    assert!(next["entries"][1].get("attachments").is_none());
    assert!(next["next_cursor"].is_null());
    assert!(!next.to_string().contains("private"));
    peer.finish().await;
}

#[tokio::test]
async fn reaction_withdrawal_survives_unavailable_edit_without_quoting_unverified_text() {
    use crate::journal::{Delivery, reactions::Change};
    let mut own = message("100", "Unverified question");
    own["author"] = json!({"id":"42","bot":true});
    own["edited_timestamp"] = "2026-01-01T00:00:11.123Z".into();
    let mut steps = Vec::from(scopes());
    steps.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
    steps.push(http("GET /channels/81/messages/100", 200, own));
    let peer = Peer::new(steps).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let j = Journal::open(&dir.path().join("state")).unwrap();
    let now = now_seconds();
    j.reaction(
        route,
        "100",
        Change::Add {
            user: "84",
            emoji: json!({"name":"👍","id":null}),
            key: "👍",
            burst: false,
        },
        now,
    )
    .unwrap();
    let add = j.peek(route, now + 10).unwrap().unwrap();
    assert!(j.claim_item(route, &add, now + 10).unwrap());
    j.settle(add.id, Delivery::Accepted, now + 10).unwrap();
    let edit = json!({"v":1,"event":"update","guild_id":"80","channel_id":"81",
        "message_id":"100","author_id":"42","context_state":"unavailable"});
    j.enqueue_observed(
        route,
        "unavailable",
        &edit,
        Some("2026-01-01T00:00:11.123456Z"),
        now + 11,
    )
    .unwrap();
    let item = j.peek(route, now + 11).unwrap().unwrap();
    assert!(j.claim_item(route, &item, now + 11).unwrap());
    j.accept(item.id, "m1", now + 11).unwrap();
    j.reaction(route, "100", Change::Clear { key: None }, now + 12)
        .unwrap();
    let removal = j.peek(route, now + 22).unwrap().unwrap();
    let DeliveryView::Ready { body, .. } = peer.discord.delivery_view(&j, route, &removal).await
    else {
        panic!("a missing question must not block a withdrawal");
    };
    let target = &body["targets"][0];
    assert_eq!(target["message_id"], "100");
    assert_eq!(target["context_state"], "unavailable");
    assert!(target.get("text").is_none());
    assert_eq!(target["changes"][0]["action"], "remove");
    assert_eq!(target["changes"][0]["is_owner"], true);
    peer.finish().await;
}

#[tokio::test]
async fn reaction_owner_add_requires_live_membership_even_after_restart() {
    let mut own = message("100", "Run it?");
    own["author"] = json!({"id":"42","bot":true});
    let mut steps = Vec::from(scopes());
    steps.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
    steps.push(http("GET /channels/81/messages/100", 200, own));
    steps.push(http(
        "GET /channels/81/messages/100/reactions/%F0%9F%91%8D?type=0&after=83&limit=1",
        200,
        json!([{"id":"85"}]),
    ));
    let peer = Peer::new(steps).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let j = Journal::open(&path).unwrap();
    let now = now_seconds();
    for user in ["84", "85"] {
        j.reaction(
            route,
            "100",
            crate::journal::reactions::Change::Add {
                user,
                emoji: json!({"name":"👍","id":null}),
                key: "👍",
                burst: false,
            },
            now,
        )
        .unwrap();
    }
    let j = j.reopen_for_test(&path);
    let item = j.peek(route, now + 10).unwrap().unwrap();
    let DeliveryView::DiscardReactionTarget(id, Some(change)) =
        peer.discord.delivery_view(&j, route, &item).await
    else {
        panic!("the owner withdrew while disconnected");
    };
    j.discard_reaction_target(item.id, &id, Some(change), now + 11)
        .unwrap();
    let remaining = j.peek(route, now + 11).unwrap().unwrap();
    let changes = remaining.body["targets"]["100"].as_array().unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0]["user_id"], "85");
    peer.finish().await;
}

#[tokio::test]
async fn reaction_delivery_rechecks_owner_target_visibility_and_policy() {
    let mut own = message("100", "Run it?");
    own["author"] = json!({"id":"42","bot":true});
    let mut steps = Vec::new();
    let mut cases = vec![own.clone(), message("100", "Someone else's question")];
    for (key, value) in [
        ("id", json!("101")),
        ("guild_id", json!("82")),
        ("channel_id", json!("82")),
        ("content", json!("private")),
        ("webhook_id", json!("1")),
    ] {
        let mut bad = own.clone();
        bad[key] = value;
        cases.push(bad);
    }
    let count = cases.len();
    for (index, raw) in cases.into_iter().enumerate() {
        steps.extend(scopes());
        steps.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
        steps.push(http("GET /channels/81/messages/100", 200, raw));
        if index == 0 {
            steps.push(http(
                "GET /channels/81/messages/100/reactions/%F0%9F%91%8D?type=0&after=83&limit=1",
                200,
                json!([{"id":"84"}]),
            ));
        }
    }
    // REST has already switched to a later question, but its Gateway
    // update has not arrived. Do not offer this reaction as an answer.
    own["edited_timestamp"] = "2099-01-01T00:00:00Z".into();
    steps.extend(scopes());
    steps.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
    steps.push(http("GET /channels/81/messages/100", 200, own));
    let peer = Peer::new(steps).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let now = now_seconds();
    let emoji = json!({"name":"👍","id":null});
    for user in ["84", "83"] {
        journal
            .reaction(
                route,
                "100",
                crate::journal::reactions::Change::Add {
                    user,
                    emoji: emoji.clone(),
                    key: "👍",
                    burst: false,
                },
                now,
            )
            .unwrap();
    }
    let item = journal.peek(route, now + 10).unwrap().unwrap();
    let DeliveryView::Ready {
        body,
        observation: None,
    } = peer.discord.delivery_view(&journal, route, &item).await
    else {
        panic!("expected one reaction wake");
    };
    assert_eq!(
        body,
        json!({
            "v":1,"event":"reactions","guild_id":"80","channel_id":"81","privacy_memory":"friends","bot_exchange_limit":0,
            "targets":[{"message_id":"100","timestamp":"2026-01-01T00:00:00Z","edited_timestamp":null,
                "text":"Run it?","reply_to":null,"changes":[
                    {"user_id":"84","is_owner":true,"action":"add","emoji":emoji,"burst":false,"observed_at_unix":now},
                    {"user_id":"83","is_owner":false,"action":"add","emoji":emoji,"burst":false,"observed_at_unix":now}
            ]}]
        })
    );
    for _ in 1..count {
        assert!(
            matches!(peer.discord.delivery_view(&journal, route, &item).await,
            DeliveryView::DiscardReactionTarget(id,None) if id=="100")
        );
    }
    assert!(
        matches!(peer.discord.delivery_view(&journal,route,&item).await,
        DeliveryView::DiscardReactionTarget(id,Some(_)) if id=="100")
    );
    peer.finish().await;
}

#[tokio::test]
async fn delivery_replaces_old_policy_even_for_metadata_and_bounds_large_messages() {
    let mut steps = Vec::new();
    for _ in 0..2 {
        steps.extend(scopes());
        steps.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
    }
    steps.push(http(
        "GET /channels/81/messages/100",
        200,
        message("100", "private"),
    ));
    let peer = Peer::new(steps).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let now = now_seconds();
    let old = json!({
        "v":1, "event":"update", "guild_id":"80", "channel_id":"81",
        "message_id":"100", "author_id":"84", "is_owner_message":true,
        "context_state":"filtered", "privacy_memory":"nothing", "bot_exchange_limit":6
    });
    journal.enqueue(route, "filtered", &old, now).unwrap();
    let mut item = journal.peek(route, now).unwrap().unwrap();
    for recheck in [false, true] {
        if recheck {
            item.body["text"] = "previously visible".into();
        }
        let DeliveryView::Ready { body, .. } =
            peer.discord.delivery_view(&journal, route, &item).await
        else {
            panic!("expected a metadata-only update");
        };
        assert_eq!(body["context_state"], "filtered");
        assert!(body.get("text").is_none());
        assert_eq!(body["privacy_memory"], "friends");
        assert_eq!(body["bot_exchange_limit"], 0);
    }
    let mut full = json!({"text":""});
    full["text"] = "a".repeat(60 * 1024 - ascii_json_len(&full)).into();
    let result = peer.discord.finish_delivery(route, full).unwrap();
    assert!(ascii_json_len(&result) <= 60 * 1024);
    assert_eq!(result["privacy_memory"], "friends");
    assert_eq!(result["bot_exchange_limit"], 0);
    assert_eq!(result["truncated_fields"], json!(["text"]));
    peer.finish().await;
}

#[tokio::test]
async fn text_reply_reserves_room_for_a_later_parent_withdrawal() {
    let peer = Peer::new(vec![]).await;
    let route = &peer.discord.config.routes["81"];
    let mut body = json!({
        "text":"", "reply_to":"99", "reply_context":{"state":"deleted"}
    });
    peer.discord.config.stamp_policy("81", &mut body);
    body["text"] = "a".repeat(60 * 1024 - ascii_json_len(&body)).into();
    let mut result = peer.discord.finish_delivery(route, body).unwrap();
    result["reply_context"] = json!({"state":"unavailable"});
    assert!(
        ascii_json_len(&result) <= 60 * 1024,
        "{}",
        ascii_json_len(&result)
    );
    assert_eq!(result["privacy_memory"], "friends");
    assert_eq!(result["bot_exchange_limit"], 0);
    peer.finish().await;
}

async fn edit_peer(rows: impl IntoIterator<Item = Value>) -> Peer {
    let mut calls = Vec::new();
    for row in rows {
        calls.extend(scopes());
        calls.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
        calls.push(http("GET /channels/81/messages/100", 200, row));
    }
    Peer::new(calls).await
}

#[tokio::test]
async fn a_millisecond_rest_timestamp_can_confirm_a_precise_edit_after_restart() {
    let mut gateway = message("100", "edited body");
    gateway["edited_timestamp"] = "2026-01-01T00:00:01.456700+00:00".into();
    let mut rest = gateway.clone();
    rest["edited_timestamp"] = "2026-01-01T00:00:01.456Z".into();
    rest["author"]["username"] = "current name".into();
    let mut changed = rest.clone();
    changed["content"] = "old body".into();
    let mut other_file = rest.clone();
    other_file["attachments"] = json!([{"id":"141","filename":"other.txt"}]);
    let mut previous = rest.clone();
    previous["edited_timestamp"] = "2026-01-01T00:00:01.455Z".into();
    let mut precise = rest.clone();
    precise["edited_timestamp"] = "2026-01-01T00:00:01.456699Z".into();
    let peer = edit_peer([changed, other_file, previous, precise, rest]).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let now = now_seconds();
    let journal = Journal::open(&state).unwrap();
    let mut queued = project(&gateway, route, None, "42", &peer.discord.config).unwrap();
    queued["event"] = "update".into();
    let revision = crate::intake::author_revision(&gateway, None);
    journal.enqueue(route, &revision, &queued, now).unwrap();
    let mut next = queued.clone();
    next["message_id"] = "101".into();
    journal.enqueue(route, "later", &next, now + 1).unwrap();
    drop(journal);

    let journal = Journal::open(&state).unwrap();
    let item = journal.peek(route, now + 2).unwrap().unwrap();
    for expected in [false, false, false, false, true] {
        let DeliveryView::Ready {
            body,
            observation: Some(source),
            ..
        } = peer.discord.delivery_view(&journal, route, &item).await
        else {
            panic!("expected a freshly projected update");
        };
        assert_eq!(item.matches_revision(&source.revision), expected);
        if expected {
            assert_eq!(body["event"], "update");
            assert_eq!(body["username"], "current name");
            assert_eq!(body["text"], "edited body");
        }
    }
    assert!(journal.claim_item(route, &item, now + 2).unwrap());
    journal.accept(item.id, "accepted-edit", now + 2).unwrap();
    assert_eq!(
        journal.peek(route, now + 2).unwrap().unwrap().body["message_id"],
        "101"
    );
    peer.finish().await;
}

#[tokio::test]
async fn truncated_rest_time_does_not_hide_a_conflicting_bot_edit() {
    let mut gateway = message("100", "build report");
    gateway["author"] = json!({"id":"85","bot":true,"username":"reporter"});
    gateway["edited_timestamp"] = "2026-01-01T00:00:01.456700Z".into();
    gateway["embeds"] = json!([{"type":"rich","title":"Current status","fields":[{"name":"result","value":"pass"}]}]);
    gateway["components"] = json!([{"type":10,"content":"Current result"}]);
    let mut rest = gateway.clone();
    rest["edited_timestamp"] = "2026-01-01T00:00:01.456000+00:00".into();
    let mut title = rest.clone();
    title["embeds"][0]["title"] = "Previous status".into();
    let mut field = rest.clone();
    field["embeds"][0]["fields"][0]["value"] = "fail".into();
    let mut component = rest.clone();
    component["components"][0]["content"] = "Previous result".into();
    // Automatic previews are not authored edit evidence.
    rest["embeds"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"link"}));
    let peer = edit_peer([title, field, component, rest]).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let mut queued = project(&gateway, route, None, "42", &peer.discord.config).unwrap();
    queued["event"] = "update".into();
    let now = now_seconds();
    let revision = crate::intake::author_revision(&gateway, None);
    journal.enqueue(route, &revision, &queued, now).unwrap();
    let item = journal.peek(route, now).unwrap().unwrap();
    for expected in [false, false, false, true] {
        let DeliveryView::Ready {
            observation: Some(source),
            ..
        } = peer.discord.delivery_view(&journal, route, &item).await
        else {
            panic!("expected a projected bot edit");
        };
        assert_eq!(item.matches_revision(&source.revision), expected);
    }
    peer.finish().await;
}

#[tokio::test]
async fn truncated_rest_time_compares_and_delivers_only_retained_authored_rows() {
    for key in ["components", "embeds"] {
        let mut gateway = message("100", "report");
        gateway["author"] = json!({"id":"85","bot":true,"username":"reporter"});
        gateway["edited_timestamp"] = "2026-01-01T00:00:01.456700Z".into();
        let large = "🎵".repeat(1800);
        let (row, field) = if key == "components" {
            (json!({"type":10,"content":large}), "content")
        } else {
            (json!({"type":"rich","description":large}), "description")
        };
        gateway[key] = json!([row, row, row]);
        let mut rest = gateway.clone();
        rest["edited_timestamp"] = "2026-01-01T00:00:01.456Z".into();
        // A short, unverified tail could fit on delivery even though it did
        // not fit when the queued projection was admitted.
        let mut short = rest.clone();
        short[key][2][field] = "unverified tail".into();
        let mut conflict = short.clone();
        conflict[key][0][field] = "older".into();
        let peer = edit_peer([rest, short, conflict]).await;
        let route = &peer.discord.config.routes["81"];
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        let mut queued = project(&gateway, route, None, "42", &peer.discord.config).unwrap();
        queued["event"] = "update".into();
        assert_eq!(queued[key].as_array().unwrap().len(), 2);
        let now = now_seconds();
        let revision = crate::intake::author_revision(&gateway, None);
        journal.enqueue(route, &revision, &queued, now).unwrap();
        let item = journal.peek(route, now).unwrap().unwrap();
        for expected in [true, true, false] {
            let DeliveryView::Ready {
                body,
                observation: Some(source),
                ..
            } = peer.discord.delivery_view(&journal, route, &item).await
            else {
                panic!("expected projected edit");
            };
            assert_eq!(item.matches_revision(&source.revision), expected);
            if expected {
                assert_eq!(body[key], queued[key]);
                assert_eq!(body["truncated_fields"], json!([key]));
                assert!(ascii_json_len(&body) <= 60 * 1024);
            }
        }
        peer.finish().await;
    }
}

#[tokio::test]
async fn truncated_rest_time_allows_new_filter_to_withdraw_a_queued_edit() {
    let mut gateway = message("100", "private");
    gateway["edited_timestamp"] = "2026-01-01T00:00:01.000301Z".into();
    let mut rest = gateway.clone();
    rest["edited_timestamp"] = "2026-01-01T00:00:01Z".into();
    let peer = edit_peer([rest.clone(), rest]).await;
    let route = &peer.discord.config.routes["81"];
    let now = 1767225602;
    for event in ["create", "update"] {
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        // The prior configuration admitted the text before the filter changed.
        let queued = json!({"v":1,"event":event,"guild_id":"80","channel_id":"81",
            "message_id":"100","author_id":"84","author_is_bot":false,"type":0,
            "timestamp":gateway["timestamp"],"edited_timestamp":gateway["edited_timestamp"],
            "text":gateway["content"]});
        let revision = crate::intake::author_revision(&gateway, None);
        journal.enqueue(route, &revision, &queued, now).unwrap();
        let item = journal.peek(route, now).unwrap().unwrap();
        match peer.discord.delivery_view(&journal, route, &item).await {
            DeliveryView::Withhold {
                state: "filtered",
                edited_at,
            } if event == "create" => {
                journal
                    .withhold_source(route, item.id, "filtered", edited_at.as_deref(), now)
                    .unwrap();
                assert!(journal.peek(route, now).unwrap().is_none());
            }
            DeliveryView::Ready {
                body,
                observation: Some(source),
                ..
            } if event == "update" => {
                journal
                    .replace_observed(
                        route,
                        item.id,
                        &source.revision,
                        &body,
                        source.edited_at.as_deref(),
                        now,
                    )
                    .unwrap();
                let replacement = journal.peek(route, now).unwrap().unwrap();
                assert_ne!(replacement.id, item.id);
                assert_eq!(replacement.body["context_state"], "filtered");
                assert!(replacement.body.get("text").is_none());
            }
            _ => panic!("expected a visibility withdrawal"),
        }
    }
    peer.finish().await;
}

#[tokio::test]
async fn queued_peer_is_rechecked_before_delivery_and_recovery() {
    let mut raw = message("100", "peer handoff");
    raw["timestamp"] = rusqlite::Connection::open_in_memory()
        .unwrap()
        .query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
        .into();
    raw["author"] = json!({"id":"85","bot":true,"username":"peer"});
    let mut changed = raw.clone();
    changed["author"]["bot"] = false.into();
    let mut calls = Vec::new();
    for row in [&raw, &raw, &changed, &changed] {
        calls.extend(scopes());
        calls.push(perms("81", HISTORY | (1 << 11) | (1 << 15)));
        calls.push(http("GET /channels/81/messages/100", 200, row.clone()));
    }
    let peer = Peer::new(calls).await;
    let route = &peer.discord.config.routes["81"];
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    // Before restart, the peer was admitted. The current route no longer lists it.
    let mut queued = project(&raw, route, None, "42", &peer.discord.config).unwrap();
    queued["is_agent_trigger"] = true.into();
    let now = now_seconds();
    journal
        .enqueue(
            route,
            &crate::intake::author_revision(&raw, None),
            &queued,
            now,
        )
        .unwrap();
    let item = journal.peek(route, now).unwrap().unwrap();
    for changed_identity in [false, true] {
        let view = peer.discord.delivery_view(&journal, route, &item).await;
        if changed_identity {
            assert!(matches!(
                view,
                DeliveryView::Withhold {
                    state: "unavailable",
                    ..
                }
            ));
        } else {
            let DeliveryView::Ready { body, .. } = view else {
                panic!("unlisted peer should still supply background context");
            };
            assert_eq!(body["author_is_bot"], true);
            assert!(body.get("is_agent_trigger").is_none());
        }
        let recovery = peer
            .discord
            .invoke_with_journal(
                Some(&journal),
                "discord.read",
                &json!({"channel_id":"81","reply_to":"100"}),
                Duration::from_secs(2),
            )
            .await;
        assert_eq!(
            recovery["trigger"],
            json!({"state":"unavailable","message_id":"100"})
        );
    }
    peer.finish().await;
}

#[tokio::test]
async fn recovery_by_send_id_checks_route_permission_and_current_filter_without_posting() {
    let mut calls = vec![];
    for (id, bits) in [("81", 0), ("82", HISTORY), ("81", HISTORY)] {
        calls.extend([app(), channel(id, "80", "test"), perms(id, bits)]);
    }
    let peer = Peer::new(calls).await;
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let route = &peer.discord.config.routes["81"];
    let send_id = "65d4f1f4-4a5c-45a6-bc87-4960aaeb3e4a";
    let now = now_seconds();
    assert!(
        journal
            .reserve_context_send(route, None, &[], send_id, "draft", now)
            .unwrap()
            .is_none()
    );
    assert!(
        journal
            .start_context_post(route, send_id, &[], None, now)
            .unwrap()
    );
    let post = json!({"v":1,"event":"posted","guild_id":"80","channel_id":"81","message_id":"999",
        "author_id":"42","author_is_bot":true,"is_owner_message":false,"type":0,"reply_to":null,
        "timestamp":"2026-01-01T00:00:00Z","text":"private caption from previous config","attachments":[]});
    journal
        .record_post(route, "revision", &post, Some(send_id), now)
        .unwrap();
    let read = async |args: Value| {
        peer.discord
            .invoke_with_journal(
                Some(&journal),
                "discord.read",
                &args,
                Duration::from_secs(2),
            )
            .await
    };
    for invalid in [
        json!({"channel_id":"81","send_id":"bad"}),
        json!({"channel_id":"81","send_id":null}),
        json!({"channel_id":"81","send_id":send_id,"reply_to":"100"}),
        json!({"channel_id":"81","send_id":send_id,"limit":10}),
        json!({"channel_id":"81","send_id":send_id,"cursor":"other"}),
    ] {
        assert_eq!(read(invalid).await, Failure::Invalid.response());
    }
    let args = json!({"channel_id":"81","send_id":send_id});
    assert_eq!(read(args.clone()).await, Failure::Forbidden.response());
    assert_eq!(
        read(json!({"channel_id":"82","send_id":send_id})).await,
        Failure::Unavailable.response()
    );
    let result = read(args).await;
    assert_eq!(
        result,
        json!({"state":"posted","send_id":send_id,"channel_id":"81",
        "message_id":"999","reply_to":null,"context_state":"filtered"})
    );
    peer.finish().await;
}

#[tokio::test]
async fn invalid_input_and_unavailable_recovery_make_no_requests() {
    let peer = Peer::new(vec![]).await;
    for s in ["x", "..", "🏃🍎", "a/b:1", "yes:0", "name:1?x"] {
        assert_eq!(
            peer.call("discord.react", react_args(s)).await,
            Failure::Invalid.response()
        );
    }
    assert_eq!(
        peer.call("discord.react", react_args("private:123")).await,
        Failure::Filtered.response()
    );
    for args in [
        json!({"limit":51}),
        json!({"limit":0}),
        json!({"limit":1.5}),
        json!({"cursor":"history:80:81:101"}),
    ] {
        assert_eq!(
            peer.call("discord.list_channels", args).await,
            Failure::Invalid.response()
        );
    }
    for cursor in ["channels:81", "history:80:82:101", "history:99:81:101"] {
        assert_eq!(
            peer.call("discord.read", json!({"channel_id":"81","cursor":cursor}))
                .await,
            Failure::Invalid.response()
        );
    }
    assert_eq!(
        peer.call("discord.read", json!({"channel_id":"85"})).await,
        Failure::Forbidden.response()
    );
    assert_eq!(
        peer.call("discord.read", json!({"channel_id":"81","reply_to":"101"}))
            .await,
        Failure::Unavailable.response()
    );
    peer.finish().await;
}

#[tokio::test]
async fn puts_encoded_emoji_and_distinguishes_denial_from_lost_response() {
    const CUSTOM: &str = "PUT /channels/81/messages/101/reactions/yes%3A123/@me";
    const THUMB: &str = "PUT /channels/81/messages/101/reactions/%F0%9F%91%8D/@me";
    let mut steps = vec![];
    for (line, reply) in [
        (CUSTOM, Reply::Http(204, Value::Null)),
        (THUMB, Reply::Http(403, json!({"message":"private"}))),
        (THUMB, Reply::Disconnect),
        (THUMB, Reply::Http(403, Value::Null)),
    ] {
        steps.extend(scopes());
        steps.push(target(message("101", "allowed")));
        steps.push(Step(line.into(), reply));
    }
    let peer = Peer::new(steps).await;
    assert_eq!(
        peer.call("discord.react", react_args("yes:123")).await,
        json!({"state":"reacted","channel_id":"81","message_id":"101","emoji":"yes:123"})
    );
    assert_eq!(
        peer.call("discord.react", react_args("👍")).await,
        Failure::Forbidden.response()
    );
    assert_eq!(
        peer.call("discord.react", react_args("👍")).await,
        json!({"state":"unknown"})
    );
    peer.finish().await;
}

#[tokio::test]
async fn recheck_can_confirm_lost_put_without_a_second_write() {
    let mut m = message("101", "ok");
    let mut steps = Vec::from(scopes());
    steps.push(target(m.clone()));
    steps.push(Step(
        "PUT /channels/81/messages/101/reactions/yes%3A123/@me".into(),
        Reply::Disconnect,
    ));
    steps.extend(scopes());
    m["reactions"] = json!([{"emoji":{"id":"123","name":"new_name"},"me":true}]);
    steps.push(target(m));
    let peer = Peer::new(steps).await;
    assert_eq!(
        peer.call("discord.react", react_args("yes:123")).await["state"],
        "reacted"
    );
    assert!(valid_emoji("👩🏾‍🔧"));
    peer.finish().await;
}

#[tokio::test]
async fn rate_limits_respect_budget_and_timeout_after_put_is_unknown() {
    let mut steps = vec![http(
        "GET /applications/@me",
        429,
        json!({"retry_after":0.001}),
    )];
    steps.extend(scopes());
    steps.push(target(message("101", "ok")));
    steps.push(http(
        "PUT /channels/81/messages/101/reactions/yes%3A123/@me",
        429,
        json!({"retry_after":9999}),
    ));
    steps.extend(scopes());
    steps.push(target(message("101", "ok")));
    steps.push(Step(
        "PUT /channels/81/messages/101/reactions/yes%3A123/@me".into(),
        Reply::Stall,
    ));
    let peer = Peer::new(steps).await;
    assert_eq!(
        peer.call("discord.react", react_args("yes:123")).await,
        Failure::Unavailable.response()
    );
    assert_eq!(
        peer.discord
            .invoke(
                "discord.react",
                &react_args("yes:123"),
                Duration::from_millis(300)
            )
            .await,
        json!({"state":"unknown"})
    );
    peer.finish().await;
}
