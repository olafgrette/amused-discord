use super::*;
use crate::config::Config;
use crate::intake::author_revision;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

mod context;
mod post;

const SEND: &str = "13202c52-10e4-41f3-97bd-04b986837334";
const CONTENT: &str = "Hello <@42> @everyone!";
const PARENT: &str = "100";
const ATTACH_FILES: u64 = 1 << 15;
const READ_HISTORY: u64 = (1 << 10) | (1 << 16);
const HISTORY: &str = "/channels/81/messages?after=100&limit=51";

fn message(id: &str, author: &str, content: &str) -> Value {
    json!({"id":id, "channel_id":"81", "guild_id":"80", "type":0,
        "timestamp":"2099-01-01T00:00:00Z", "author":{"id":author}, "content":content})
}

fn posted() -> Value {
    let mut raw = message("110", "42", "Discord-confirmed text");
    raw["author"]["bot"] = true.into();
    raw["type"] = 19.into();
    raw["message_reference"] = json!({"channel_id":"81","message_id":PARENT});
    raw
}

fn args() -> Value {
    json!({"channel_id":"81","reply_to":PARENT,"text":CONTENT,"send_id":SEND})
}

type Response = (u16, Value);

// A gate stops an individual HTTP response after the server has read the
// whole request. Other connections, including duplicate invokes, can proceed.
struct Gate {
    path: &'static str,
    seen: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

struct State {
    channel_type: u64,
    global_rate_limit_headers: bool,
    grant: u64,
    parent: Value,
    // Other admitted sources, served by ID.
    messages: std::collections::HashMap<String, Value>,
    later: Value,
    responses: VecDeque<Option<Response>>,
    gates: VecDeque<Gate>,
    grants: usize,
    scans: usize,
    message_reads: usize,
    posts: Vec<Value>,
    uploads: Vec<(String, Vec<u8>)>,
}

struct Fixture {
    root: TempDir,
    discord: Arc<Discord>,
    journal: Arc<Journal>,
    state: Arc<Mutex<State>>,
    server: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        Self::in_root(tempfile::tempdir().unwrap()).await
    }

    async fn in_root(root: TempDir) -> Self {
        Self::with_settings(root, "").await
    }

    async fn with_settings(root: TempDir, guild_settings: &str) -> Self {
        let config = root.path().join("config.toml");
        std::fs::write(
            &config,
            format!(
                r#"
            bot_token = "fixture-only-token"
            owner_user_id = "84"
            private_phrases = ["withheld"]
            muse_skills_dir = "skills"
            [guilds."80"]
            agent_bot_ids = {{"81" = ["83"]}}
            {guild_settings}
            [guilds."80".channels]
            "81" = "502975d7-ae79-4320-b154-5af11414b781"
            "82" = "421f41dd-9c3c-46f7-a703-b689e052547c"
        "#
            ),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let discord = Arc::new(Discord::loopback(
            Arc::new(Config::load(&config, None).unwrap()),
            listener.local_addr().unwrap().port(),
        ));
        let journal = Arc::new(Journal::open(&root.path().join("state")).unwrap());
        let state = Arc::new(Mutex::new(State {
            global_rate_limit_headers: false,
            channel_type: 11,
            grant: READ_HISTORY | (1 << 38) | ATTACH_FILES,
            parent: message(PARENT, "84", "original question"),
            messages: Default::default(),
            later: json!([]),
            responses: VecDeque::new(),
            gates: VecDeque::new(),
            grants: 0,
            scans: 0,
            message_reads: 0,
            posts: vec![],
            uploads: vec![],
        }));
        let server_state = state.clone();
        let server = tokio::spawn(async move {
            loop {
                let (conn, _) = listener.accept().await.unwrap();
                tokio::spawn(serve(conn, server_state.clone()));
            }
        });
        Self {
            root,
            discord,
            journal,
            state,
            server,
        }
    }

    fn route(&self) -> &Route {
        &self.discord.config.routes["81"]
    }

    fn admit(&self, now: i64) {
        let raw = self.state.lock().unwrap().parent.clone();
        self.admit_raw(&raw, now);
    }

    fn admit_raw(&self, raw: &Value, now: i64) {
        let body = project(raw, self.route(), None, "42", &self.discord.config).unwrap();
        let revision = author_revision(raw, body["reply_to"].as_str());
        self.journal
            .enqueue(self.route(), &revision, &body, now)
            .unwrap();
    }

    fn gate(&self, path: &'static str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (send, seen) = oneshot::channel();
        let (release, recv) = oneshot::channel();
        self.state.lock().unwrap().gates.push_back(Gate {
            path,
            seen: send,
            release: recv,
        });
        (seen, release)
    }

    fn responses(&self, responses: impl IntoIterator<Item = Option<Response>>) {
        self.state.lock().unwrap().responses.extend(responses);
    }

    async fn call(&self, args: &Value) -> Value {
        self.discord
            .send_text(
                &self.journal,
                args,
                Instant::now() + Duration::from_secs(4),
                None,
            )
            .await
    }

    fn spawn_send(&self, budget: Duration) -> JoinHandle<Value> {
        let journal = self.journal.clone();
        let discord = self.discord.clone();
        tokio::spawn(async move {
            discord
                .send_text(&journal, &args(), Instant::now() + budget, None)
                .await
        })
    }
}

async fn serve(conn: TcpStream, state: Arc<Mutex<State>>) {
    let mut conn = BufReader::new(conn);
    let mut line = String::new();
    conn.read_line(&mut line).await.unwrap();
    let Some(path) = line.split_ascii_whitespace().nth(1).map(str::to_owned) else {
        return;
    };
    let mut length = 0;
    let mut content_type = String::new();
    loop {
        line.clear();
        if conn.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            } else if key.eq_ignore_ascii_case("content-type") {
                content_type = value.trim().to_owned();
            }
        }
    }
    let mut body = vec![0; length];
    conn.read_exact(&mut body).await.unwrap();
    let (response, gate) = {
        let mut state = state.lock().unwrap();
        let response = match path.as_str() {
            "/applications/@me" => Some((200, json!({"bot":{"id":"42"},"flags":1<<19}))),
            "/channels/81" => Some((
                200,
                json!({"guild_id":"80","id":"81","type":state.channel_type}),
            )),
            "/channels/81/permissions/member/42" => {
                state.grants += 1;
                Some((200, json!({"permissions":state.grant.to_string()})))
            }
            "/channels/81/messages/100" => {
                state.message_reads += 1;
                Some((200, state.parent.clone()))
            }
            other if other.starts_with("/channels/81/messages/") => {
                state.message_reads += 1;
                let id = &other["/channels/81/messages/".len()..];
                Some(match state.messages.get(id) {
                    Some(raw) => (200, raw.clone()),
                    None => (404, json!({"code":10008})),
                })
            }
            other
                if other.starts_with("/channels/81/messages?after=")
                    && other.ends_with("&limit=51") =>
            {
                state.scans += 1;
                Some((200, state.later.clone()))
            }
            "/channels/81/messages" => {
                if content_type.starts_with("multipart/form-data;") {
                    state.uploads.push((content_type, body));
                } else {
                    state.posts.push(serde_json::from_slice(&body).unwrap());
                }
                state
                    .responses
                    .pop_front()
                    .unwrap_or_else(|| Some((200, posted())))
            }
            _ => panic!("unexpected request {path}"),
        };
        let gate = if state.gates.front().is_some_and(|gate| gate.path == path) {
            state.gates.pop_front()
        } else {
            None
        };
        (response, gate)
    };
    if let Some(gate) = gate {
        gate.seen.send(()).unwrap();
        let _ = gate.release.await;
    }
    if let Some((status, body)) = response {
        let body = body.to_string();
        let rate_limit = if status == 429 && state.lock().unwrap().global_rate_limit_headers {
            "X-RateLimit-Global: true\r\nRetry-After: 60\r\n"
        } else {
            ""
        };
        let headers = format!(
            "HTTP/1.1 {status} fixture\r\n{rate_limit}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        // A timeout or cancellation test may already have closed the stream.
        let _ = conn
            .get_mut()
            .write_all(format!("{headers}{body}").as_bytes())
            .await;
    }
}

#[tokio::test]
async fn old_text_argument_digest_still_matches() {
    let f = Fixture::new().await;
    let old_digest = "3152112759ad0aa8eb66bbeba4d36edc2054fbf68136571806705b25472907d5";
    f.journal
        .reserve_send(f.route(), PARENT, SEND, old_digest, now_seconds())
        .unwrap();
    assert_eq!(f.call(&args()).await, json!({"state":"pending"}));
    assert!(f.state.lock().unwrap().posts.is_empty());
}

#[tokio::test]
async fn racing_duplicate_and_replay_share_one_post_and_recheck_access() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let (seen, release) = f.gate("/channels/81/messages");
    let first = f.spawn_send(Duration::from_secs(4));
    tokio::time::timeout(Duration::from_secs(4), seen)
        .await
        .expect("client did not reach gate")
        .unwrap();
    let mut arg = args();
    arg["send_id"] = SEND.to_uppercase().into();
    assert_eq!(f.call(&arg).await["state"], "pending");
    arg["text"] = "another draft".into();
    assert_eq!(f.call(&arg).await["state"], "refused");
    release.send(()).unwrap();
    let receipt = first.await.unwrap();
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["reply_to"], PARENT);
    assert_eq!(receipt["message_id"], "110");
    assert_eq!(receipt["text"], "Discord-confirmed text");
    f.state.lock().unwrap().grant = READ_HISTORY;
    assert_eq!(f.call(&args()).await, receipt);
    let lookup = f
        .discord
        .invoke_with_journal(
            Some(&f.journal),
            "discord.read",
            &json!({"channel_id":"81","reply_to":PARENT}),
            Duration::from_secs(4),
        )
        .await;
    assert_eq!(lookup["entries"][0]["message_id"], receipt["message_id"]);
    assert_eq!(lookup["entries"][0]["send_id"], SEND);
    f.state.lock().unwrap().grant = 1 << 10;
    assert_eq!(f.call(&args()).await, refused("forbidden"));
    let state = f.state.lock().unwrap();
    assert_eq!(state.grants, 6);
    assert_eq!(state.scans, 1);
    assert_eq!(state.posts.len(), 1);
    let payload = &state.posts[0];
    assert_eq!(payload["content"], CONTENT);
    assert_eq!(payload["nonce"], "EyAsUhDkQfOXvQS5hoNzNA");
    assert_eq!(payload["enforce_nonce"], true);
    assert_eq!(
        payload["allowed_mentions"],
        json!({"parse":[],"replied_user":false})
    );
    assert_eq!(payload["flags"], 1 << 12);
    assert_eq!(
        payload["message_reference"],
        json!({"type":0,"channel_id":"81","message_id":PARENT,"fail_if_not_exists":true})
    );
}

#[tokio::test]
async fn text_create_requires_attach_files_and_the_channel_or_thread_write_permission() {
    for channel_type in [0, 10, 11, 12] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let (required, wrong) = if channel_type == 0 {
            (11, 38)
        } else {
            (38, 11)
        };
        {
            let mut state = f.state.lock().unwrap();
            state.channel_type = channel_type;
            state.grant = READ_HISTORY | ATTACH_FILES | (1 << wrong);
        }
        assert_eq!(f.call(&args()).await, refused("forbidden"));
        assert!(f.state.lock().unwrap().posts.is_empty());
        f.state.lock().unwrap().grant = READ_HISTORY | (1 << required);
        let mut fresh = args();
        fresh["send_id"] = Uuid::from_u128(1).to_string().into();
        assert_eq!(f.call(&fresh).await, refused("forbidden"));
        assert!(f.state.lock().unwrap().posts.is_empty());
        f.state.lock().unwrap().grant |= ATTACH_FILES;
        fresh["send_id"] = Uuid::from_u128(2).to_string().into();
        assert_eq!(f.call(&fresh).await["state"], "posted");
        let state = f.state.lock().unwrap();
        assert_eq!((state.grants, state.posts.len()), (3, 1));
    }
}

#[tokio::test]
async fn definite_rate_limit_rechecks_freshness_and_rights() {
    for (failure, revoked) in [
        (None, 0),
        (Some("stale"), 0),
        (Some("forbidden"), ATTACH_FILES),
        (Some("forbidden"), 1 << 38),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        f.responses([Some((429, json!({"retry_after":0})))]);
        let (seen, release) = f.gate("/channels/81/messages");
        let first = f.spawn_send(Duration::from_secs(4));
        tokio::time::timeout(Duration::from_secs(4), seen)
            .await
            .expect("client did not reach gate")
            .unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.grant &= !revoked;
            if failure == Some("stale") {
                state.later = json!([message("102", "84", "correction")]);
            }
        }
        release.send(()).unwrap();
        let receipt = first.await.unwrap();
        let state = f.state.lock().unwrap();
        assert_eq!(state.grants, 2);
        if let Some(reason) = failure {
            assert_eq!(receipt["reason"], reason);
            assert_eq!(state.posts.len(), 1);
        } else {
            assert_eq!(receipt["state"], "posted");
            assert_eq!(state.scans, 2);
            assert_eq!(state.posts.len(), 2);
            assert_eq!(state.posts[0], state.posts[1]);
        }
    }
}

#[tokio::test]
async fn restart_during_rate_limit_recheck_settles_only_the_rejected_attempt() {
    const CRASH_DIR: &str = "AMUSED_DISCORD_TEST_CRASH_ON_429";
    const CRASH_EXIT: i32 = 73;
    const PRIOR: &str = "dce93e2d-0eb7-41b1-b2c3-090c1ccb9bfc";

    if let Some(dir) = std::env::var_os(CRASH_DIR) {
        let f = Fixture::in_root(tempfile::tempdir_in(dir).unwrap()).await;
        f.admit(now_seconds());
        f.responses([None, Some((429, json!({"retry_after":0})))]);
        let mut prior = args();
        prior["send_id"] = PRIOR.into();
        assert_eq!(f.call(&prior).await, json!({"state":"unknown"}));

        let (post, release) = f.gate("/channels/81/messages");
        let (recheck, _hold) = f.gate("/channels/81/permissions/member/42");
        let _send = f.spawn_send(Duration::from_secs(4));
        tokio::time::timeout(Duration::from_secs(4), post)
            .await
            .unwrap()
            .unwrap();
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), recheck)
            .await
            .unwrap()
            .unwrap();
        // Exit with the retry in preflight, bypassing Attempt::drop.
        std::process::exit(CRASH_EXIT);
    }

    let root = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "discord::send::tests::restart_during_rate_limit_recheck_settles_only_the_rejected_attempt"])
        .env(CRASH_DIR, root.path())
        .output().unwrap();
    assert_eq!(
        child.status.code(),
        Some(CRASH_EXIT),
        "{}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    let fixture = std::fs::read_dir(root.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let config = Config::load(&fixture.join("config.toml"), None).unwrap();
    let reopened = Journal::open(&fixture.join("state")).unwrap();
    let entries = reopened
        .entries(&config.routes["81"], PARENT, 0, 10)
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].1, json!({"state":"unknown","send_id":PRIOR}));
    assert_eq!(
        entries[1].1,
        json!({"state":"refused","reason":"interrupted_before_post","send_id":SEND})
    );
}

#[tokio::test]
async fn refused_connection_at_post_settles_the_attempt_as_unavailable() {
    let mut f = Fixture::new().await;
    f.admit(now_seconds());
    let (seen, release) = f.gate(HISTORY);
    let send = f.spawn_send(Duration::from_secs(4));
    tokio::time::timeout(Duration::from_secs(4), seen)
        .await
        .unwrap()
        .unwrap();
    // Finish the accepted history GET after the listener has closed. The
    // following POST needs a new connection because the fixture sends Connection: close.
    f.server.abort();
    assert!((&mut f.server).await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    assert_eq!(send.await.unwrap(), refused("unavailable"));
    let entries = f.journal.entries(f.route(), PARENT, 0, 10).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].1,
        json!({"state":"refused", "reason":"unavailable", "send_id":SEND})
    );
}

#[tokio::test]
async fn late_or_missing_http_receipt_resolves_only_from_verified_observation() {
    for response in [
        None,
        Some((503, json!({}))),
        Some((408, json!({}))),
        Some((200, json!({"id":"110"}))),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        f.responses([response]);
        let result = f.call(&args()).await;
        assert_eq!(result, json!({"state":"unknown"}));
        assert_eq!(f.call(&args()).await, result);
        let raw = posted();
        let body = project(&raw, f.route(), None, "42", &f.discord.config).unwrap();
        let receipt = f
            .journal
            .record_post(
                f.route(),
                &author_revision(&raw, Some(PARENT)),
                &body,
                Some(SEND),
                now_seconds(),
            )
            .unwrap();
        assert_eq!(f.call(&args()).await, receipt);
        assert_eq!(receipt["state"], "posted");
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    }
}

#[tokio::test]
async fn cancellation_settles_each_side_of_dispatch_and_deadline_bounds_http() {
    for (path, state) in [(HISTORY, "refused"), ("/channels/81/messages", "unknown")] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let (seen, release) = f.gate(path);
        let first = f.spawn_send(Duration::from_secs(4));
        tokio::time::timeout(Duration::from_secs(4), seen)
            .await
            .expect("client did not reach gate")
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        assert_eq!(f.call(&args()).await["state"], state);
    }
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let (seen, release) = f.gate("/channels/81/messages");
    let first = f.spawn_send(Duration::from_millis(500));
    tokio::time::timeout(Duration::from_secs(4), seen)
        .await
        .expect("client did not reach gate")
        .unwrap();
    assert_eq!(first.await.unwrap(), json!({"state":"unknown"}));
    release.send(()).unwrap();
    assert_eq!(f.call(&args()).await["state"], "unknown");
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn raw_and_replayed_suppressed_text_never_reaches_storage_or_caller() {
    let f = Fixture::new().await;
    for invalid in ["", "  ", &"表".repeat(2001)] {
        let mut arg = args();
        arg["text"] = invalid.into();
        assert_eq!(f.call(&arg).await, refused("invalid"));
    }
    for (i, blocked) in [
        "fixture-only-token",
        "withheld",
        "https://cdn.discordapp.com/attachments/81/100/x.png?ex=11&is=22&hm=33",
    ]
    .into_iter()
    .enumerate()
    {
        let mut arg = args();
        arg["send_id"] = Uuid::from_u128(i as u128).to_string().into();
        arg["text"] = blocked.into();
        assert_eq!(f.call(&arg).await, refused("filtered"));
    }
    let mut source = args();
    source["source"] = Value::Null;
    assert_eq!(f.call(&source).await, refused("invalid"));
    assert!(f.state.lock().unwrap().posts.is_empty());

    f.admit(now_seconds());
    let mut response = posted();
    response["content"] = "withheld".into();
    f.responses([Some((200, response))]);
    let receipt = f.call(&args()).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["message_id"], "110");
    assert_eq!(receipt["context_state"], "filtered");
    assert!(receipt.get("text").is_none());
    assert_eq!(f.call(&args()).await, receipt);
    let entries = f.journal.entries(f.route(), PARENT, 0, 10).unwrap();
    assert!(
        !serde_json::to_string(&entries)
            .unwrap()
            .contains("withheld")
    );
}

#[tokio::test]
async fn edits_expiry_filtered_human_and_scope_mismatch_refuse_before_post() {
    for (reason, field, value) in [
        ("expired", "timestamp", json!("2020-01-01T00:00:00Z")),
        ("stale", "content", json!("edited")),
        ("filtered", "content", json!("withheld")),
        ("filtered", "webhook_id", json!("400")),
        ("forbidden", "channel_id", json!("82")),
        ("unavailable", "type", json!(6)),
        ("unavailable", "author", json!({"id":"84","bot":true})),
        ("unavailable", "author", json!({"id":"99"})),
    ] {
        let f = Fixture::new().await;
        if reason == "expired" {
            f.state.lock().unwrap().parent[field] = value.clone();
        }
        f.admit(now_seconds());
        f.state.lock().unwrap().parent[field] = value;
        let result = f.call(&args()).await;
        assert_eq!(result, refused(reason), "{field}");
        assert_eq!(f.call(&args()).await, result);
        let state = f.state.lock().unwrap();
        assert_eq!(state.posts.len(), 0);
        assert_eq!(state.scans, 0);
    }
}

#[tokio::test]
async fn an_image_added_after_admission_makes_the_text_draft_stale() {
    let image = json!([{"id":"200", "filename":"photo.png", "content_type":"image/png"}]);
    for already_present in [false, true] {
        let f = Fixture::new().await;
        if already_present {
            f.state.lock().unwrap().parent["attachments"] = image.clone();
        }
        f.admit(now_seconds());
        f.state.lock().unwrap().parent["attachments"] = image.clone();
        let result = f.call(&args()).await;
        if already_present {
            assert_eq!(result["state"], "posted");
        } else {
            assert_eq!(result, refused("stale"));
        }
        assert_eq!(
            f.state.lock().unwrap().posts.len(),
            usize::from(already_present)
        );
    }
}

#[tokio::test]
async fn bounded_history_requires_order_scope_and_enough_relation_evidence() {
    let f = Fixture::new().await;
    let cited = std::collections::HashMap::from([(PARENT, "84".to_owned())]);
    let validate = |history: Value| -> SendResult<()> {
        let rows = subsequent_rows(&history, f.route(), PARENT)?;
        f.discord
            .check_activity(&rows, f.route(), &cited, &HashSet::new(), "42")
    };
    let unrelated = |id: u64| message(&id.to_string(), "90", "other conversation");
    let rows: Vec<_> = (101..=150).rev().map(unrelated).collect();
    assert!(validate(json!(rows)).is_ok());
    for rows in [
        json!((101..=151).rev().map(unrelated).collect::<Vec<_>>()),
        json!([unrelated(102), unrelated(102)]),
        json!([unrelated(101), unrelated(102)]),
        json!([unrelated(100)]),
    ] {
        assert_eq!(validate(rows), Err(refused("history_gap")));
    }
    let mut reply = posted();
    // The bot's genuine reply is earlier output, not new input.
    assert!(validate(json!([reply])).is_ok());
    reply["webhook_id"] = "400".into();
    assert_eq!(validate(json!([reply])).unwrap_err()["reason"], "stale");
    reply["webhook_id"] = Value::Null;
    reply["author"] = json!({"id":"90"});
    assert_eq!(
        validate(json!([reply])),
        Err(json!({"state":"refused","reason":"stale","message_ids":["110"]}))
    );
    reply["content"] = "withheld".into();
    assert_eq!(validate(json!([reply])), Err(refused("stale")));
    reply["message_reference"]["channel_id"] = "82".into();
    assert!(validate(json!([reply])).is_ok());
    reply["message_reference"]["channel_id"] = "81".into();
    reply["type"] = 6.into();
    assert!(validate(json!([reply])).is_ok());
    reply["type"] = 19.into();
    reply["message_reference"]["type"] = 1.into();
    assert!(validate(json!([reply])).is_ok());
    reply["message_reference"] = Value::Null;
    assert_eq!(validate(json!([reply])), Err(refused("history_gap")));
    reply["channel_id"] = "82".into();
    assert_eq!(validate(json!([reply])), Err(refused("history_gap")));
}

#[tokio::test]
async fn receipt_requires_exact_own_identity_and_local_reply_even_for_blocked_text() {
    let f = Fixture::new().await;
    for text in ["ordinary", "withheld"] {
        for (field, bad) in [
            ("id", json!(PARENT)),
            ("channel_id", json!("82")),
            ("guild_id", json!("99")),
            ("author", json!({"id":"99","bot":true})),
            ("type", json!(0)),
            ("webhook_id", json!("123")),
            ("nonce", json!("wrong")),
            (
                "message_reference",
                json!({"channel_id":"82","message_id":PARENT}),
            ),
            (
                "message_reference",
                json!({"channel_id":"81","message_id":"109"}),
            ),
            ("referenced_message", json!({"id":"109","channel_id":"81"})),
        ] {
            let mut raw = posted();
            raw["content"] = text.into();
            raw[field] = bad;
            assert!(
                f.discord
                    .confirm_post(&raw, f.route(), "42", Some(PARENT), "nonce")
                    .is_none(),
                "{field}"
            );
        }
    }
}

#[tokio::test]
async fn replay_preserves_receipt_when_the_input_and_returned_text_are_now_blocked() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let receipt = f.call(&args()).await;
    assert_eq!(receipt["state"], "posted");
    let path = f.root.path().join("config.toml");
    let source = std::fs::read_to_string(&path).unwrap().replace(
        "[\"withheld\"]",
        "[\"withheld\", \"Hello\", \"Discord-confirmed\"]",
    );
    std::fs::write(&path, source).unwrap();
    let port = url::Url::parse(&f.discord.base).unwrap().port().unwrap();
    let discord = Discord::loopback(Arc::new(Config::load(&path, None).unwrap()), port);
    let replay = discord
        .invoke_with_journal(
            Some(&f.journal),
            "discord.send",
            &args(),
            Duration::from_secs(4),
        )
        .await;
    assert_eq!(replay["state"], "posted");
    assert_eq!(replay["message_id"], receipt["message_id"]);
    assert_eq!(replay["context_state"], "filtered");
    assert!(replay.get("text").is_none());
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn gateway_delete_while_history_check_runs_prevents_dispatch() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let (seen, release) = f.gate(HISTORY);
    let first = f.spawn_send(Duration::from_secs(4));
    tokio::time::timeout(Duration::from_secs(4), seen)
        .await
        .unwrap()
        .unwrap();
    f.journal
        .note_unseen_delete(f.route(), PARENT, now_seconds())
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap(), refused("deleted"));
    assert!(f.state.lock().unwrap().posts.is_empty());
}

#[tokio::test]
async fn a_global_limit_from_create_message_blocks_the_next_authenticated_read() {
    for command in ["discord.send", "discord.post"] {
        let f = Fixture::new().await;
        let request = if command == "discord.send" {
            f.admit(now_seconds());
            args()
        } else {
            json!({"channel_id":"81", "send_id":SEND, "text":CONTENT})
        };
        f.responses([Some((429, json!({"global":true,"retry_after":60})))]);
        let result = f
            .discord
            .invoke_with_journal(Some(&f.journal), command, &request, Duration::from_secs(4))
            .await;
        assert_eq!(result, refused("unavailable"));
        assert!(!f.discord.typing_allowed(&f.discord.config.routes["82"]));
        let before = f.state.lock().unwrap().grants;
        let read = f
            .discord
            .get(
                "/channels/81/permissions/member/42",
                Instant::now() + Duration::from_secs(1),
            )
            .await;
        assert!(matches!(read, Err(Failure::Unavailable)));
        let state = f.state.lock().unwrap();
        assert_eq!(state.grants, before);
        assert_eq!(state.posts.len(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_429_blocks_sibling_reads_while_its_rejection_waits_for_sqlite() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    f.state.lock().unwrap().global_rate_limit_headers = true;
    f.responses([Some((429, json!({})))]);
    let (seen, release) = f.gate("/channels/81/messages");
    let send = f.spawn_send(Duration::from_secs(5));
    seen.await.unwrap();

    let mut db = rusqlite::Connection::open(f.root.path().join("state/journal.sqlite3")).unwrap();
    let lock = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while f.discord.global_limit_clear() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("global header must take effect before SQLite becomes writable");
    let before = f.state.lock().unwrap().grants;
    let read = f
        .discord
        .get(
            "/channels/81/permissions/member/42",
            Instant::now() + Duration::from_millis(100),
        )
        .await;
    assert!(matches!(read, Err(Failure::Unavailable)));
    assert_eq!(f.state.lock().unwrap().grants, before);
    lock.commit().unwrap();
    assert_eq!(send.await.unwrap(), refused("unavailable"));
}

#[tokio::test]
async fn gateway_receipt_wins_while_http_is_in_flight() {
    for response in [None, Some((429, json!({"retry_after":0})))] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        f.responses([response]);
        let (seen, release) = f.gate("/channels/81/messages");
        let first = f.spawn_send(Duration::from_secs(4));
        tokio::time::timeout(Duration::from_secs(4), seen)
            .await
            .unwrap()
            .unwrap();
        let raw = posted();
        let body = project(&raw, f.route(), None, "42", &f.discord.config).unwrap();
        let receipt = f
            .journal
            .record_post(
                f.route(),
                &author_revision(&raw, Some(PARENT)),
                &body,
                Some(SEND),
                now_seconds(),
            )
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(first.await.unwrap(), receipt);
        assert_eq!(receipt["state"], "posted");
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
        assert_eq!(f.state.lock().unwrap().grants, 1);
    }
}
#[tokio::test]
async fn recovery_read_hides_a_trigger_deleted_during_its_rest_fetch() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let (seen, release) = f.gate("/channels/81/messages/100");
    let discord = f.discord.clone();
    let journal = f.journal.clone();
    let lookup = tokio::spawn(async move {
        discord
            .invoke_with_journal(
                Some(&journal),
                "discord.read",
                &json!({"channel_id":"81","reply_to":PARENT}),
                Duration::from_secs(2),
            )
            .await
    });
    seen.await.unwrap();
    let deleted = json!({"v":1,"guild_id":"80","channel_id":"81","message_id":PARENT,
        "event":"delete","author_id":"84","is_owner_message":true});
    f.journal
        .enqueue(f.route(), "delete", &deleted, now_seconds())
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(
        lookup.await.unwrap()["trigger"],
        json!({"state":"deleted","message_id":PARENT})
    );
}

mod images;
