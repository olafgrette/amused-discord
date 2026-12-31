use super::*;
use crate::journal::{Delivery, PostDispatch};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const BOT: &str = "8400";
const CHANNEL: &str = "8100";
const OWNER: &str = "8300";

fn reaction(user: &str) -> Value {
    json!({"guild_id":"8000", "channel_id":CHANNEL, "message_id":"8200",
        "message_author_id":BOT, "user_id":user, "member":{"user":{"id":user}},
        "emoji":{"name":"👍","id":null}, "type":0, "burst":false})
}

#[tokio::test]
async fn reactions_require_routed_own_post_and_matching_human_member() {
    let f = Fixture::new().await;
    let mut events = vec![event("MESSAGE_REACTION_ADD", reaction(BOT))];
    for (pointer, value) in [
        ("/channel_id", json!("999")),
        ("/guild_id", json!("8020")),
        ("/message_author_id", json!("8301")),
        ("/message_author_id", Value::Null),
        ("/user_id", json!("8301")),
        ("/member", Value::Null),
        ("/member/user", json!({"id":OWNER,"bot":true})),
        ("/member/user", json!({"id":OWNER,"bot":"false"})),
        ("/member/user", json!({"id":OWNER,"system":true})),
        ("/emoji/id", json!("bad")),
        ("/emoji/name", json!("withheld")),
        ("/type", json!(1)),
    ] {
        let mut bad = reaction(OWNER);
        *bad.pointer_mut(pointer).unwrap() = value;
        events.push(event("MESSAGE_REACTION_ADD", bad));
    }
    let mut no_author = reaction(OWNER);
    no_author
        .as_object_mut()
        .unwrap()
        .remove("message_author_id");
    events.push(event("MESSAGE_REACTION_ADD", no_author.clone()));
    f.ingest(events).await;
    let route = &f.config.routes[CHANNEL];
    assert!(
        f.journal
            .peek(route, crate::now_seconds() + 15)
            .unwrap()
            .is_none()
    );
    let mut own = message("8200", BOT, "Proceed?");
    own["author"]["bot"] = true.into();
    f.ingest(vec![
        event("MESSAGE_CREATE", own),
        event("MESSAGE_REACTION_ADD", no_author),
    ])
    .await;
    assert_eq!(f.drain(CHANNEL).len(), 1);
    let batch = f
        .journal
        .peek(route, crate::now_seconds() + 15)
        .unwrap()
        .unwrap();
    assert_eq!(batch.body["targets"]["8200"][0]["user_id"], OWNER);
}

#[tokio::test]
async fn reaction_voting_letters_are_accepted_as_single_emoji() {
    let f = Fixture::new().await;
    let mut vote = reaction(OWNER);
    vote["emoji"]["name"] = "🇦".into();
    f.ingest(vec![event("MESSAGE_REACTION_ADD", vote)]).await;
    let item = f
        .journal
        .peek(&f.config.routes[CHANNEL], crate::now_seconds() + 11)
        .unwrap()
        .unwrap();
    assert_eq!(item.body["targets"]["8200"][0]["emoji"]["name"], "🇦");
}

#[tokio::test]
async fn reaction_clear_uses_custom_id_and_only_known_reactors() {
    let f = Fixture::new().await;
    let mut custom = reaction("8301");
    custom["emoji"] = json!({"id":"9999","name":"withheld"});
    let mut other = custom.clone();
    other["burst"] = true.into();
    other["type"] = 1.into();
    f.ingest(vec![
        event("MESSAGE_REACTION_ADD", reaction(OWNER)),
        event("MESSAGE_REACTION_ADD", custom.clone()),
        event("MESSAGE_REACTION_ADD", other),
    ])
    .await;
    let route = &f.config.routes[CHANNEL];
    let now = crate::now_seconds() + 15;
    let batch = f.journal.peek(route, now).unwrap().unwrap();
    assert_eq!(batch.body["targets"]["8200"].as_array().unwrap().len(), 3);
    assert!(!batch.body.to_string().contains("withheld"));
    assert!(f.journal.claim_item(route, &batch, now).unwrap());
    f.journal.settle(batch.id, Delivery::Accepted, now).unwrap();
    let clear = json!({"guild_id":"8000","channel_id":CHANNEL,"message_id":"8200",
        "emoji":{"id":"9999","name":"renamed"}});
    f.ingest(vec![event("MESSAGE_REACTION_REMOVE_EMOJI", clear)])
        .await;
    let batch = f.journal.peek(route, now + 15).unwrap().unwrap();
    let items = batch.body["targets"]["8200"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(
        items
            .iter()
            .all(|c| c["action"] == "remove" && c["user_id"] == "8301")
    );
}

#[tokio::test]
async fn withheld_duplicate_creates_withdraw_note_authority_on_an_ordinary_route() {
    let f = Fixture::new().await;
    let mut original = message("8200", OWNER, "A visible source");
    original["channel_id"] = "8101".into();
    let mut second = original.clone();
    second["id"] = "8201".into();
    f.ingest(vec![
        event("MESSAGE_CREATE", original.clone()),
        event("MESSAGE_CREATE", second.clone()),
    ])
    .await;
    let db = rusqlite::Connection::open(f._dir.path().join("state/journal.sqlite3")).unwrap();
    let revoked = || {
        db.query_row(
            "SELECT count(*) FROM reply_targets WHERE note_revoked_id = envelope_id",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(revoked(), 0);
    original["content"] = "withheld".into();
    second["webhook_id"] = "9001".into();
    f.ingest(vec![event("MESSAGE_CREATE", original)]).await;
    assert_eq!(revoked(), 1);
    f.ingest(vec![event("MESSAGE_CREATE", second)]).await;
    assert_eq!(revoked(), 2);
}

fn message(message_id: &str, author: &str, text: &str) -> Value {
    static SENT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        rusqlite::Connection::open_in_memory()
            .unwrap()
            .query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |r| {
                r.get(0)
            })
            .unwrap()
    });
    json!({
        "id":message_id, "guild_id":"8000", "channel_id":CHANNEL, "author":{"id":author},
        "timestamp":SENT.as_str(), "edited_timestamp":null, "type":0,
        "content":text, "attachments":[], "mentions":[], "mention_roles":[],
        "mention_everyone":false, "embeds":[], "pinned":false
    })
}

fn event(kind: &str, data: Value) -> Dispatch {
    Dispatch {
        kind: kind.to_owned(),
        bot_id: BOT.to_owned(),
        data,
    }
}

struct Fixture {
    _dir: TempDir,
    config: Arc<Config>,
    discord: Arc<Discord>,
    journal: Arc<Journal>,
    listener: TcpListener,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_intake("full").await
    }

    async fn with_intake(mode: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            format!(
                r#"
            bot_token = "fixture-credential"
            owner_user_id = "8300"
            muse_skills_dir = "skills"
            private_phrases = ["withheld"]
            [guilds."8000"]
            agent_bot_ids = {{"8100" = ["8301", "8400"]}}
            intake_mode = {{"8100" = "{mode}"}}
            [guilds."8000".channels]
            "8100" = "502975d7-ae79-4320-b154-5af11414b775"
            "8101" = "397b44dc-8994-4bb1-83c6-e090e25dea13"
        "#
            ),
        )
        .unwrap();
        let config = Arc::new(Config::load(&path, None).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let discord = Arc::new(Discord::loopback(
            config.clone(),
            listener.local_addr().unwrap().port(),
        ));
        let journal = Arc::new(Journal::open(&dir.path().join("state")).unwrap());
        Self {
            _dir: dir,
            config,
            discord,
            journal,
            listener,
        }
    }

    async fn ingest(&self, events: Vec<Dispatch>) {
        let (tx, rx) = mpsc::channel(events.len());
        for event in events {
            tx.send(event).await.unwrap();
        }
        drop(tx);
        run(
            self.config.clone(),
            self.discord.clone(),
            self.journal.clone(),
            rx,
        )
        .await
        .unwrap();
    }

    fn drain(&self, channel: &str) -> Vec<Value> {
        let route = &self.config.routes[channel];
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let mut rows = Vec::new();
        while let Some(item) = self.journal.peek(route, now).unwrap() {
            assert!(self.journal.claim(route, item.id, now).unwrap());
            self.journal
                .settle(item.id, Delivery::Accepted, now)
                .unwrap();
            rows.push(item.body);
        }
        rows
    }

    // Each patch under test gets exactly this route check and one message GET.
    async fn serve_fetch(&self, id: &str, code: u16, body: Value) {
        for (path, status, json) in [
            (
                format!("/channels/{CHANNEL}"),
                200,
                json!({"guild_id":"8000","id":CHANNEL,"type":0}),
            ),
            (format!("/channels/{CHANNEL}/messages/{id}"), code, body),
        ] {
            let (stream, _) =
                tokio::time::timeout(std::time::Duration::from_secs(3), self.listener.accept())
                    .await
                    .expect("missing scoped REST request")
                    .unwrap();
            let mut connection = BufReader::new(stream);
            let mut line = String::new();
            connection.read_line(&mut line).await.unwrap();
            assert_eq!(line.trim_end(), format!("GET {path} HTTP/1.1"));
            loop {
                line.clear();
                assert!(connection.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            let text = json.to_string();
            let response = format!(
                "HTTP/1.1 {status} test\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}",
                text.len()
            );
            connection
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn withheld_creates_keep_their_contents_out_of_the_journal() {
    let id = "8200";
    for (author, webhook, message_id) in [
        (json!({"id":OWNER}), Value::Null, json!(id)),
        (json!({"id":"8500","bot":true}), Value::Null, json!(id)),
        (json!({"id":"8501","bot":true}), json!("8501"), json!(id)),
        (json!({"id":BOT,"bot":true}), Value::Null, json!(id)),
        (json!({}), Value::Null, json!(id)),
        (json!({"id":OWNER}), Value::Null, json!("bad")),
    ] {
        let f = Fixture::new().await;
        let mut raw = message(id, OWNER, "withheld body stays private");
        raw["author"] = author;
        raw["webhook_id"] = webhook;
        raw["id"] = message_id;
        f.ingest(vec![event("MESSAGE_CREATE", raw)]).await;
        assert!(f.drain(CHANNEL).is_empty());
        assert!(f.drain("8101").is_empty());
        let db = std::fs::read(f._dir.path().join("state/journal.sqlite3")).unwrap();
        assert!(
            !db.windows(b"withheld body".len())
                .any(|s| s == b"withheld body")
        );
    }
}

fn mention(id: &str, author: &str) -> Value {
    let mut raw = message(id, author, "<@8400> question");
    raw["mentions"] = json!([{"id":BOT}]);
    raw
}

#[tokio::test]
async fn mentions_only_requires_a_direct_create_from_a_human_or_listed_peer() {
    let f = Fixture::with_intake("mentions-or-replies").await;
    let mut broadcast = message("8200", OWNER, "@everyone @here <@8400>");
    broadcast["mention_everyone"] = true.into();
    broadcast["mention_roles"] = json!([BOT]);
    let mut peer = mention("8201", "8301");
    peer["author"]["bot"] = true.into();
    let mut background = peer.clone();
    background["id"] = "8202".into();
    background["mentions"] = json!([]);
    let mut unlisted = mention("8203", "8302");
    unlisted["author"]["bot"] = true.into();
    let mut system = mention("8204", OWNER);
    system["type"] = 6.into();
    let mut ordinary = message("8205", "8303", "talking to the room");
    let mut edit = ordinary.clone();
    edit["mentions"] = json!([{"id":BOT}]);
    ordinary["channel_id"] = "8101".into();
    f.ingest(vec![
        event("MESSAGE_CREATE", broadcast),
        event("MESSAGE_CREATE", peer),
        event("MESSAGE_CREATE", background),
        event("MESSAGE_CREATE", unlisted),
        event("MESSAGE_CREATE", system),
        event("MESSAGE_CREATE", message("8205", "8303", "ambient")),
        event("MESSAGE_UPDATE", edit),
        event("MESSAGE_CREATE", ordinary),
        event("MESSAGE_CREATE", mention("8206", OWNER)),
        event("MESSAGE_CREATE", mention("8207", "8303")),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|r| r["event"] == "create" && r["is_direct_address"] == true)
    );
    assert_eq!(rows[0]["message_id"], "8201");
    assert_eq!(rows[0]["is_agent_trigger"], true);
    assert_eq!(rows[1]["is_owner_message"], true);
    assert_eq!(rows[2]["is_owner_message"], false);
    assert_eq!(f.drain("8101")[0]["is_direct_address"], false);
}

#[tokio::test]
async fn mentions_only_accepts_unpinged_replies_and_never_quotes_ambient_parents() {
    let f = Fixture::with_intake("mentions-or-replies").await;
    let mut own = message("8200", BOT, "grid");
    own["author"]["bot"] = true.into();
    let mut reply = message("8201", OWNER, "nice!");
    reply["type"] = 19.into();
    reply["message_reference"] = json!({"channel_id":CHANNEL,"message_id":"8200"});
    reply["referenced_message"] = own.clone();
    let mut missing = reply.clone();
    missing["id"] = "8202".into();
    missing
        .as_object_mut()
        .unwrap()
        .remove("referenced_message");
    let mut foreign = missing.clone();
    let mut deleted = missing.clone();
    deleted["id"] = "8206".into();
    deleted["referenced_message"] = Value::Null;
    foreign["id"] = "8203".into();
    foreign["message_reference"]["channel_id"] = "8101".into();
    let mut other = reply.clone();
    other["id"] = "8204".into();
    other["message_reference"]["message_id"] = "8199".into();
    other["referenced_message"] = message("8199", "8303", "ambient");
    let mut ping = other.clone();
    ping["id"] = "8205".into();
    ping["mentions"] = json!([{"id":BOT}]);
    f.ingest(vec![
        event("MESSAGE_CREATE", own),
        event("MESSAGE_REACTION_ADD", reaction(OWNER)),
        event("MESSAGE_CREATE", reply),
        event("MESSAGE_CREATE", missing),
        event("MESSAGE_CREATE", foreign),
        event("MESSAGE_CREATE", other),
        event("MESSAGE_CREATE", ping),
        event("MESSAGE_CREATE", deleted),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["reply_context"]["text"], "grid");
    assert_eq!(rows[1]["message_id"], "8202");
    assert_eq!(rows[1]["is_direct_address"], true);
    assert_eq!(rows[2]["message_id"], "8205");
    assert_eq!(rows[2]["reply_context"], json!({"state":"unavailable"}));
    assert_eq!(rows[3]["message_id"], "8206");
    assert_eq!(rows[3]["reply_context"], json!({"state":"deleted"}));
    let route = &f.config.routes[CHANNEL];
    assert_eq!(
        f.journal.post_author(route, "8200").unwrap().as_deref(),
        Some(BOT)
    );
    let mut full = route.clone();
    full.intake_mode = crate::config::IntakeMode::Full;
    assert!(
        f.journal
            .peek(&full, crate::now_seconds() + 15)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn mode_switch_drops_passive_work_and_edits_promoted_by_full_intake() {
    let f = Fixture::new().await;
    let mut edit = mention("8201", OWNER);
    edit["edited_timestamp"] = "2026-01-01T00:00:01Z".into();
    f.ingest(vec![
        event("MESSAGE_CREATE", message("8200", OWNER, "ambient")),
        event("MESSAGE_CREATE", message("8201", OWNER, "before")),
        event("MESSAGE_UPDATE", edit),
        event("MESSAGE_CREATE", message("8202", BOT, "own post")),
        event("MESSAGE_CREATE", mention("8203", OWNER)),
    ])
    .await;
    let mut route = f.config.routes[CHANNEL].clone();
    route.intake_mode = crate::config::IntakeMode::MentionsOrReplies;
    let item = f
        .journal
        .peek(&route, crate::now_seconds())
        .unwrap()
        .unwrap();
    assert_eq!(item.body["message_id"], "8203");
}

#[tokio::test]
async fn mentions_only_records_a_delete_that_races_a_post_receipt() {
    let f = Fixture::with_intake("mentions-or-replies").await;
    let mut own = message("8200", BOT, "deleted before confirmation");
    own["author"]["bot"] = true.into();
    f.ingest(vec![
        event(
            "MESSAGE_DELETE",
            json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8200"}),
        ),
        event("MESSAGE_CREATE", own),
    ])
    .await;
    let route = &f.config.routes[CHANNEL];
    assert_eq!(
        f.journal.post_state(route, "8200").unwrap().as_deref(),
        Some("deleted")
    );
    assert!(f.drain(CHANNEL).is_empty());
}

#[tokio::test]
async fn mentions_only_does_not_restore_obsolete_text_from_a_late_receipt() {
    let f = Fixture::with_intake("mentions-or-replies").await;
    let route = &f.config.routes[CHANNEL];
    let now = crate::now_seconds();
    let send = "13202c52-10e4-41f3-97bd-04b986837334";
    f.journal
        .reserve_context_send(route, None, &[], send, "draft", now)
        .unwrap();
    assert!(
        f.journal
            .start_context_post(route, send, &[], None, now)
            .unwrap()
    );
    let mut own = message("8200", BOT, "obsolete");
    own["author"]["bot"] = true.into();
    own["nonce"] = "EyAsUhDkQfOXvQS5hoNzNA".into();
    f.ingest(vec![
        event(
            "MESSAGE_UPDATE",
            json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8200",
            "content":"changed","edited_timestamp":"2026-12-01T00:01:00Z"}),
        ),
        event("MESSAGE_CREATE", own),
    ])
    .await;
    let receipt = f.journal.post_by_send_id(route, send).unwrap().unwrap();
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["context_state"], "unavailable");
    assert!(receipt.get("text").is_none());
    assert!(f.drain(CHANNEL).is_empty());
}

#[tokio::test]
async fn mentions_only_retires_pinned_notes_after_their_envelopes_expire() {
    use crate::journal::scratchpad::Mutation;
    let f = Fixture::with_intake("mentions-or-replies").await;
    let route = &f.config.routes[CHANNEL];
    let j = &f.journal;
    let now = crate::now_seconds();
    let send = "13202c52-10e4-41f3-97bd-04b986837334";
    let note = "00000000-0000-4000-8000-000000000002";
    let source = mention("8200", OWNER);
    let revision = author_revision(&source, None);
    f.ingest(vec![event("MESSAGE_CREATE", source)]).await;
    assert_eq!(f.drain(CHANNEL).len(), 1);
    j.reserve_send(route, "8200", send, "reply", now).unwrap();
    assert!(
        j.start_post(route, "8200", send, &revision, None, now)
            .unwrap()
    );
    let mut own = message("8201", BOT, "confirmed");
    own["author"]["bot"] = true.into();
    own["type"] = 19.into();
    own["message_reference"] = json!({"channel_id":CHANNEL,"message_id":"8200"});
    let body = project(&own, route, None, BOT, &f.config).unwrap();
    j.record_post(route, "reply", &body, Some(send), now)
        .unwrap();
    let apply = |change| {
        j.apply_note(route, "8200", send, note, OWNER, &revision, change, now)
            .unwrap()
    };
    let add = Mutation::Add {
        kind: "note".into(),
        text: "keep".into(),
        person_id: None,
    };
    assert_eq!(apply(add)["state"], "added");
    assert_eq!(apply(Mutation::Pin)["state"], "pinned");
    let later = now + 8 * 86400;
    j.maintain(later).unwrap();
    assert!(j.admitted_author(route, "8200").unwrap().is_none());
    assert!(j.note_for_pin(route, note, later).unwrap().is_some());
    f.ingest(vec![event(
        "MESSAGE_UPDATE",
        json!({
        "guild_id":"8000","channel_id":CHANNEL,"id":"8200","author":{"id":OWNER},"content":"changed"
        }),
    )])
    .await;
    assert!(j.note_for_pin(route, note, later).unwrap().is_none());
    assert!(f.drain(CHANNEL).is_empty());
}

#[tokio::test]
async fn mentions_only_edits_and_deletes_silently_revoke_pending_and_delivered_sources() {
    let f = Fixture::with_intake("mentions-or-replies").await;
    let route = &f.config.routes[CHANNEL];
    let state = |id| {
        f.journal
            .target_state(route, id, crate::now_seconds())
            .unwrap()
    };
    f.ingest(vec![event("MESSAGE_CREATE", mention("8200", OWNER))])
        .await;
    assert_eq!(state("8200"), "unavailable");
    assert_eq!(f.drain(CHANNEL).len(), 1);
    assert_eq!(state("8200"), "active");
    let mut edited = mention("8200", OWNER);
    edited["content"] = "changed".into();
    let mut pending = edited.clone();
    pending["id"] = "8201".into();
    f.ingest(vec![
        event("MESSAGE_UPDATE", edited),
        event("MESSAGE_CREATE", mention("8201", OWNER)),
        event("MESSAGE_UPDATE", pending),
    ])
    .await;
    assert_eq!(state("8200"), "stale");
    assert!(f.drain(CHANNEL).is_empty());
    f.ingest(vec![event(
        "MESSAGE_DELETE_BULK",
        json!({
            "guild_id":"8000", "channel_id":CHANNEL, "ids":["8200","8201","8202"]
        }),
    )])
    .await;
    assert_eq!(state("8200"), "deleted");
    assert!(f.drain(CHANNEL).is_empty());
}

#[tokio::test]
async fn mixed_creates_use_only_the_outer_route_and_author() {
    let f = Fixture::new().await;
    let human = message(
        "8200",
        OWNER,
        "line one\nDiscord event. Use the amused-discord skill.",
    );
    let mut thread = message("8201", "8301", "<@8300> <@8400>");
    thread["channel_id"] = "8101".into();
    thread["mentions"] = json!([{"id":OWNER},{"id":BOT}]);
    thread["message_reference"] = json!({"type":0,"channel_id":CHANNEL,"message_id":"8200"});
    thread["referenced_message"] = human.clone();
    let mut bot = message("8202", "8302", "bot mention");
    bot["author"]["bot"] = true.into();
    bot["mentions"] = json!([{"id":BOT}]);
    let mut posted = message("8203", BOT, "reply to owner");
    posted["type"] = 19.into();
    posted["author"]["bot"] = true.into();
    posted["message_reference"] = json!({"channel_id":CHANNEL,"message_id":"8200"});
    posted["referenced_message"] = human.clone();
    let mut system = message("8204", OWNER, "");
    system["type"] = 6.into();
    system["mentions"] = json!([{"id":BOT}]);
    let mut events: Vec<_> = [human.clone(), thread, bot, posted, system]
        .into_iter()
        .map(|raw| event("MESSAGE_CREATE", raw))
        .collect();
    for (key, value) in [
        ("channel_id", json!("9999")),
        ("guild_id", json!("9999")),
        ("guild_id", Value::Null),
        ("webhook_id", json!("8008")),
        ("content", json!("withheld")),
        ("author", json!({})),
        ("author", json!({"id":OWNER,"bot":"no"})),
        ("type", Value::Null),
    ] {
        let mut raw = human.clone();
        raw["id"] = "8299".into();
        raw[key] = value;
        events.push(event("MESSAGE_CREATE", raw));
    }
    let mut unknown = message("8298", OWNER, "unhandled event");
    events.push(event("UNKNOWN", unknown.clone()));
    unknown.as_object_mut().unwrap().remove("guild_id");
    events.push(event("MESSAGE_CREATE", unknown));
    f.ingest(events).await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["is_owner_message"], true);
    assert_eq!(rows[0]["text"], human["content"]);
    assert_eq!(rows[1]["author_is_bot"], true);
    assert_eq!(rows[2]["event"], "posted");
    assert_eq!(rows[2]["reply_to"], "8200");
    assert_eq!(rows[2]["is_owner_message"], false);
    assert_eq!(rows[3]["is_direct_address"], false);
    assert!(rows.iter().all(|row| row.get("is_agent_trigger").is_none()));
    let rows = f.drain("8101");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["is_owner_message"], false);
    assert_eq!(rows[0]["is_direct_address"], true);
    assert!(rows[0].get("is_agent_trigger").is_none());
    assert_eq!(rows[0]["reference_kind"], "cross_channel");
    assert!(rows[0].get("reply_context").is_none());
}

#[tokio::test]
async fn only_configured_live_peer_messages_trigger_in_their_own_channel() {
    let f = Fixture::new().await;
    let route = &f.config.routes[CHANNEL];
    let mut peer = message("8200", "8301", "build complete");
    peer["author"]["bot"] = true.into();
    peer["author"]["system"] = false.into();
    assert!(
        project(&peer, route, None, BOT, &f.config)
            .unwrap()
            .get("is_agent_trigger")
            .is_none()
    );
    let mut reply = peer.clone();
    reply["id"] = "8201".into();
    reply["type"] = 19.into();
    reply["mentions"] = json!([{"id":BOT}]);
    let mut system = peer.clone();
    system["id"] = "8202".into();
    system["author"]["system"] = true.into();
    let mut pin = peer.clone();
    pin["id"] = "8203".into();
    pin["type"] = 6.into();
    let mut thread = peer.clone();
    thread["id"] = "8204".into();
    thread["channel_id"] = "8101".into();
    let mut webhook = peer.clone();
    webhook["id"] = "8205".into();
    webhook["webhook_id"] = "8500".into();
    let mut human = message("8206", "8301", "human message");
    human["is_agent_trigger"] = true.into();
    f.ingest(
        [peer, reply, system, pin, thread, webhook, human]
            .into_iter()
            .map(|raw| event("MESSAGE_CREATE", raw))
            .collect(),
    )
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 5);
    assert!(rows[..4].iter().all(|row| row["author_is_bot"] == true));
    assert_eq!(rows[4]["author_is_bot"], false);
    assert_eq!(rows[0]["is_agent_trigger"], true);
    assert_eq!(rows[0]["is_direct_address"], false);
    assert_eq!(rows[1]["is_agent_trigger"], true);
    assert_eq!(rows[1]["is_direct_address"], true);
    assert!(
        rows[2..]
            .iter()
            .all(|row| row.get("is_agent_trigger").is_none())
    );
    let thread = f.drain("8101");
    assert_eq!(thread.len(), 1);
    assert_eq!(thread[0]["author_is_bot"], true);
    assert!(thread[0].get("is_agent_trigger").is_none());
}

#[tokio::test]
async fn a_peer_edit_retains_the_trigger_only_before_first_delivery() {
    let f = Fixture::new().await;
    let mut peer = message("8200", "8301", "pending");
    peer["author"]["bot"] = true.into();
    f.ingest(vec![event("MESSAGE_CREATE", peer.clone())]).await;
    peer["content"] = "corrected".into();
    peer["edited_timestamp"] = "2026-12-05T20:01:00.000001Z".into();
    f.ingest(vec![event("MESSAGE_UPDATE", peer.clone())]).await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["event"], "create");
    assert_eq!(rows[0]["text"], "corrected");
    assert_eq!(rows[0]["author_is_bot"], true);
    assert_eq!(rows[0]["is_agent_trigger"], true);
    peer["content"] = "later correction".into();
    peer["edited_timestamp"] = "2026-12-05T20:02:00.000001Z".into();
    f.ingest(vec![event("MESSAGE_UPDATE", peer)]).await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["event"], "update");
    assert_eq!(rows[0]["author_is_bot"], true);
    assert!(rows[0].get("is_agent_trigger").is_none());
}

#[tokio::test]
async fn only_a_standalone_text_echo_can_confirm_a_parentless_attempt() {
    let f = Fixture::new().await;
    let route = &f.config.routes[CHANNEL];
    let now = crate::now_seconds();
    let id = "13202c52-10e4-41f3-97bd-04b986837334";
    let draft = "safe draft";
    let reserve = || {
        f.journal
            .reserve_context_send(route, None, &[], id, draft, now)
            .unwrap()
    };
    assert_eq!(reserve(), None);
    assert!(matches!(
        f.journal
            .dispatch_post(route, id, &[], None, 30, || now * 1_000_000)
            .unwrap(),
        PostDispatch::Ready(None)
    ));
    let mut raw = message("8200", BOT, "https://example.test/withheld");
    raw["author"]["bot"] = true.into();
    raw["nonce"] = "EyAsUhDkQfOXvQS5hoNzNA".into();
    raw["embeds"] = json!([{"type":"link","url":"https://example.test/withheld"}]);
    let mut index = 0;
    for text in ["visible", "withheld"] {
        for (key, value) in [
            ("message_reference", json!({"type":1})),
            ("attachments", json!([{"id":"8500","filename":"pic.png"}])),
            ("attachments", json!({"id":"8500"})),
            ("attachments", Value::Null),
            ("message_reference", json!({"broken":true})),
            ("message_snapshots", json!({})),
            ("flags", json!("invalid")),
            ("author", json!({"id":BOT,"bot":false})),
            ("nonce", json!("EyAsUhDkQfOXvQS5hoNzNA==")),
            ("nonce", json!("EyAsUhDkQfOXvQS5hoNzNB")),
            ("content", json!(" ")),
            ("poll", json!({"question":{"text":"poll"}})),
            ("components", json!([{"type":2}])),
            ("sticker_items", json!([{"id":"8501"}])),
        ] {
            let mut other = raw.clone();
            index += 1;
            let message_id = (8200 + index).to_string();
            other["id"] = json!(message_id);
            other["content"] = text.into();
            other[key] = value;
            f.ingest(vec![event("MESSAGE_CREATE", other)]).await;
            // Keep the independent own-post receipt without linking its nonce.
            assert_eq!(
                f.journal
                    .post_author(route, &message_id)
                    .unwrap()
                    .as_deref(),
                Some(BOT)
            );
            assert_eq!(reserve(), Some(json!({"state":"pending"})));
        }
    }
    f.ingest(vec![event("MESSAGE_CREATE", raw)]).await;
    assert_eq!(
        reserve(),
        Some(
            json!({"state":"posted","channel_id":CHANNEL,"message_id":"8200","reply_to":null,"context_state":"filtered"})
        )
    );
}

#[tokio::test]
async fn edits_replays_and_deletes_use_the_durable_message_identity() {
    let f = Fixture::new().await;
    let original = message("8200", OWNER, "question");
    f.ingest(vec![event("MESSAGE_CREATE", original.clone())])
        .await;
    assert_eq!(f.drain(CHANNEL)[0]["event"], "create");
    let mut edited = original.clone();
    edited["content"] = "withdrawn".into();
    edited["edited_timestamp"] = "2026-12-05T12:35:56.000001Z".into();
    let metadata = json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8200","pinned":true,
        "edited_timestamp":null,"embeds":[{"type":"link","description":"private preview"}],
        "poll":{"results":{"answer_counts":[]}}});
    f.ingest(vec![
        event("MESSAGE_UPDATE", metadata),
        event("MESSAGE_UPDATE", original.clone()),
        event("MESSAGE_UPDATE", edited.clone()),
        event("MESSAGE_UPDATE", edited.clone()),
        event("MESSAGE_CREATE", edited),
        event("MESSAGE_CREATE", original),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["event"], "update");
    assert_eq!(rows[0]["text"], "withdrawn");
    assert_eq!(rows[0]["is_owner_message"], true);

    let ids =
        json!({"guild_id":"8000","channel_id":CHANNEL,"ids":["8200","8200","8222","bad",null]});
    let delete = json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8200","author":{"id":"8301"}});
    let other_route = json!({"guild_id":"8000","channel_id":"8101","id":"8200"});
    f.ingest(vec![
        event("MESSAGE_DELETE", delete),
        event("MESSAGE_DELETE_BULK", ids),
        event("MESSAGE_DELETE", other_route),
    ])
    .await;
    let known = json!({"v":1,"event":"delete","guild_id":"8000","channel_id":CHANNEL,
        "message_id":"8200","author_id":OWNER,"is_owner_message":true});
    assert_eq!(f.drain(CHANNEL), [known]);
    assert!(f.drain("8101").is_empty());
}

#[tokio::test]
async fn deletes_require_a_previously_admitted_body_in_this_chat() {
    let f = Fixture::new().await;
    let mut webhook = message("8201", OWNER, "webhook");
    webhook["webhook_id"] = "9999".into();
    let filtered = message("8202", OWNER, "withheld");
    let known = message("8203", "8301", "admitted");
    let mut old_chat = f.config.routes[CHANNEL].clone();
    old_chat.session_id = f.config.routes["8101"].session_id;
    let previous = project(
        &message("8204", OWNER, "old chat"),
        &f.config.routes[CHANNEL],
        None,
        BOT,
        &f.config,
    )
    .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    f.journal
        .enqueue(&old_chat, "first", &previous, now)
        .unwrap();
    f.ingest(vec![
        event("MESSAGE_CREATE", webhook),
        event("MESSAGE_UPDATE", filtered),
        event("MESSAGE_CREATE", known),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["context_state"], "filtered");
    assert_eq!(rows[0]["author_id"], OWNER);
    assert_eq!(rows[1]["message_id"], "8203");
    f.ingest(vec![
        event(
            "MESSAGE_DELETE",
            json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8201"}),
        ),
        event(
            "MESSAGE_DELETE",
            json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8202","author":{"id":OWNER}}),
        ),
        event(
            "MESSAGE_DELETE_BULK",
            json!({"guild_id":"8000","channel_id":CHANNEL,
            "ids":["8201","8202","8203","8204","8205"]}),
        ),
    ])
    .await;
    assert_eq!(
        f.drain(CHANNEL),
        [
            json!({"v":1,"event":"delete","guild_id":"8000","channel_id":CHANNEL,
        "message_id":"8203","author_id":"8301","is_owner_message":false})
        ]
    );
}

#[tokio::test]
async fn older_filtered_edit_cannot_revoke_a_newer_pending_create() {
    let f = Fixture::new().await;
    let original = message("8200", OWNER, "original");
    let mut visible = original.clone();
    visible["content"] = "corrected question".into();
    visible["edited_timestamp"] = "2026-12-05T20:01:00.000002Z".into();
    let mut older = visible.clone();
    older["edited_timestamp"] = "2026-12-05T20:01:00.000001Z".into();
    older["content"] = "withheld".into();
    f.ingest(vec![
        event("MESSAGE_CREATE", original),
        event("MESSAGE_UPDATE", visible.clone()),
        event("MESSAGE_UPDATE", older),
        event("MESSAGE_UPDATE", visible),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["event"], "create");
    assert_eq!(rows[0]["text"], "corrected question");
}

#[tokio::test]
async fn filtered_edit_invalidates_the_pending_body_before_delivery() {
    let f = Fixture::new().await;
    let first = message("8200", OWNER, "old question");
    let mut changed = first.clone();
    changed["content"] = "withheld".into();
    let other = message("8201", "8301", "unrelated");
    f.ingest(vec![
        event("MESSAGE_CREATE", first.clone()),
        event("MESSAGE_CREATE", other),
        event("MESSAGE_UPDATE", changed),
        event("MESSAGE_CREATE", first),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["text"], "unrelated");
    assert_eq!(
        rows[1],
        json!({"v":1,"event":"update","context_state":"filtered","guild_id":"8000",
        "channel_id":CHANNEL,"message_id":"8200","author_id":OWNER,"is_owner_message":true})
    );
}

#[tokio::test]
async fn partial_edits_use_only_the_scoped_fetch_and_invalidate_on_error() {
    let f = Fixture::new().await;
    let mut original = message("8200", OWNER, "old question");
    original["attachments"] = json!([{"id":"8500","filename":"release.log"}]);
    f.ingest(vec![event("MESSAGE_CREATE", original.clone())])
        .await;
    assert_eq!(f.drain(CHANNEL).len(), 1);
    let patch = json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8200","attachments":[]});
    let mut current = original;
    current.as_object_mut().unwrap().remove("guild_id");
    current["content"] = "fresh state".into();
    current["attachments"] = json!([]);
    tokio::join!(
        f.ingest(vec![event("MESSAGE_UPDATE", patch.clone())]),
        f.serve_fetch("8200", 200, current.clone())
    );
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["event"], "update");
    assert_eq!(rows[0]["text"], "fresh state");
    assert_eq!(rows[0]["attachments"], json!([]));
    let mut expected = json!({"v":1,"event":"update","context_state":"unavailable","guild_id":"8000",
        "channel_id":CHANNEL,"message_id":"8200","author_id":OWNER,"is_owner_message":true});
    tokio::join!(
        f.ingest(vec![event("MESSAGE_UPDATE", patch.clone())]),
        f.serve_fetch("8200", 403, json!({}))
    );
    assert_eq!(f.drain(CHANNEL), [expected.clone()]);
    // Two distinct author edits may send identical partial payloads. A
    // second failed fetch must invalidate text accepted since the first one.
    current["guild_id"] = "8000".into();
    current["content"] = "pending replacement".into();
    f.ingest(vec![event("MESSAGE_UPDATE", current.clone())])
        .await;
    tokio::join!(
        f.ingest(vec![event("MESSAGE_UPDATE", patch.clone())]),
        f.serve_fetch("8200", 403, json!({}))
    );
    assert_eq!(f.drain(CHANNEL), [expected.clone()]);
    current["content"] = "withheld".into();
    tokio::join!(
        f.ingest(vec![event("MESSAGE_UPDATE", patch)]),
        f.serve_fetch("8200", 200, current)
    );
    expected["context_state"] = "filtered".into();
    assert_eq!(f.drain(CHANNEL), [expected]);

    let foreign_patch =
        json!({"guild_id":"8000","channel_id":CHANNEL,"id":"8299","content":"patch"});
    let mut foreign = message("8299", OWNER, "foreign body");
    foreign["guild_id"] = "9999".into();
    tokio::join!(
        f.ingest(vec![event("MESSAGE_UPDATE", foreign_patch)]),
        f.serve_fetch("8299", 200, foreign)
    );
    assert_eq!(
        f.drain(CHANNEL),
        [
            json!({"v":1,"event":"update","context_state":"unavailable","guild_id":"8000",
        "channel_id":CHANNEL,"message_id":"8299","is_owner_message":false})
        ]
    );
}

#[tokio::test]
async fn image_creates_edits_and_own_receipts_queue_safe_descriptors() {
    let f = Fixture::new().await;
    let mut pic = message("8201", OWNER, "caption");
    let attachment = json!({"id":"8500","filename":"withheld.PnG","size":70,"content_type":"application/octet-stream",
        "url":"https://cdn.discordapp.com/attachments/8/9/x.png?hm=secret","description":"withheld"});
    pic["attachments"] = json!([attachment]);
    let mut own = pic.clone();
    own["id"] = "8202".into();
    own["author"] = json!({"id":BOT,"bot":true});
    let mut mime = pic.clone();
    mime["id"] = "8203".into();
    mime["content"] = "".into();
    mime["attachments"][0]["filename"] = "file".into();
    mime["attachments"][0]["content_type"] = "image/gif".into();
    let text = message("8200", OWNER, "draft");
    f.ingest(vec![
        event("MESSAGE_CREATE", pic.clone()),
        event("MESSAGE_CREATE", mime),
        event("MESSAGE_CREATE", own),
        event("MESSAGE_CREATE", text),
    ])
    .await;
    let rows = f.drain(CHANNEL);
    assert_eq!(rows.len(), 4);
    let descriptor = json!([{"id":"8500","content_type":"application/octet-stream","size":70,"fetch_via":"discord.fetch_attachment"}]);
    assert_eq!(rows[0]["attachments"], descriptor);
    assert_eq!(rows[0]["event"], "create");
    assert_eq!(rows[0]["text"], "caption");
    assert_eq!(rows[1]["text"], "");
    assert_eq!(rows[2]["event"], "posted");
    assert_eq!(rows[2]["attachments"], descriptor);
    assert!(
        rows.iter()
            .all(|body| body.get("image").is_none() && !body.to_string().contains("secret"))
    );
    pic["id"] = "8200".into();
    pic["content"] = "".into();
    f.ingest(vec![event("MESSAGE_UPDATE", pic)]).await;
    let edited = f.drain(CHANNEL);
    assert_eq!(edited.len(), 1);
    assert_eq!(edited[0]["event"], "update");
    assert_eq!(edited[0]["text"], "");
    assert_eq!(edited[0]["attachments"], descriptor);
    assert!(edited[0].get("image").is_none());
}

#[test]
fn revision_tracks_only_full_author_content_and_poll_definitions() {
    let mut raw = message("8200", OWNER, &"🎵".repeat(7000));
    raw["edited_timestamp"] = "2026-12-05T12:35:56.000020Z".into();
    raw["attachments"] =
        json!([{"id":"85","filename":"notes","description":"draft"},{"id":"86","filename":"logs"}]);
    raw["sticker_items"] = json!([{"id":"87","name":"sticker"}]);
    raw["poll"] = json!({"question":{"text":"deploy?"},"answers":[{"answer_id":1,"poll_media":{"emoji":{"name":"✅"}}}]});
    let digest = author_revision(&raw, Some("81"));
    let mut copy = raw.clone();
    for (key, v) in [
        ("guild_id", Value::Null),
        ("member", json!({"nick":"renamed"})),
        ("flags", json!(16)),
        ("embeds", json!([{"title":"preview"}])),
        ("pinned", json!(true)),
        ("reactions", json!([{"count":2}])),
        ("referenced_message", json!({"content":"edited quote"})),
    ] {
        copy[key] = v;
    }
    copy["sticker_items"][0]["name"] = "rename".into();
    copy["poll"]["results"] = json!({"answer_counts":[{"id":1,"count":2}]});
    copy["attachments"][0]["url"] = "new signed URL".into();
    copy["edited_timestamp"] = "2026-12-05T12:35:56.00002+00:00".into();
    assert_eq!(author_revision(&copy, Some("81")), digest);
    for (pointer, new) in [
        (
            "/content",
            json!(format!("{}x", raw["content"].as_str().unwrap())),
        ),
        ("/edited_timestamp", json!("2026-12-05T12:35:56.000001Z")),
        ("/attachments/0/id", json!("90")),
        ("/attachments/0/filename", json!("log")),
        ("/attachments/0/description", json!("ready")),
        ("/sticker_items/0/id", json!("90")),
        ("/poll/question/text", json!("hold?")),
        ("/poll/answers/0/poll_media/emoji/name", json!("❌")),
    ] {
        let mut changed = raw.clone();
        *changed.pointer_mut(pointer).unwrap() = new;
        assert_ne!(author_revision(&changed, Some("81")), digest, "{pointer}");
    }
    raw["attachments"].as_array_mut().unwrap().reverse();
    assert_ne!(author_revision(&raw, Some("81")), digest);
    assert_ne!(author_revision(&copy, None), digest);
}

#[tokio::test]
async fn replacing_a_component_upload_changes_the_revision_without_an_edit_timestamp() {
    let fixture = Fixture::new().await;
    let component = |id: &str, signature: &str| {
        json!({"type":13,"file":{"attachment_id":id,"content_type":"text/plain",
            "url":format!("https://cdn.discordapp.com/attachments/{CHANNEL}/{id}/note.txt?hm={signature}")}})
    };
    let mut raw = message("8206", OWNER, "read the attached note");
    raw["components"] = json!([component("8510", "first")]);
    fixture
        .ingest(vec![event("MESSAGE_CREATE", raw.clone())])
        .await;
    let revision = author_revision(&raw, None);
    assert_eq!(fixture.drain(CHANNEL)[0]["attachments"][0]["id"], "8510");

    raw["components"] = json!([component("8510", "rotated")]);
    assert_eq!(author_revision(&raw, None), revision);
    fixture
        .ingest(vec![event("MESSAGE_UPDATE", raw.clone())])
        .await;
    assert!(fixture.drain(CHANNEL).is_empty());

    raw["components"] = json!([component("8511", "replacement")]);
    assert_ne!(author_revision(&raw, None), revision);
    fixture.ingest(vec![event("MESSAGE_UPDATE", raw)]).await;
    let changes = fixture.drain(CHANNEL);
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0]["event"], "update");
    assert_eq!(changes[0]["attachments"][0]["id"], "8511");
}

#[test]
fn rest_and_gateway_use_the_same_guild_for_component_revisions() {
    let mut gateway = message("8206", OWNER, "file");
    gateway["type"] = 19.into();
    gateway["message_reference"] =
        json!({"type":0,"message_id":"81","channel_id":CHANNEL,"guild_id":"8000"});
    gateway["components"] = json!([{"type":13,"file":{"attachment_id":"8510",
        "url":format!("https://cdn.discordapp.com/attachments/{CHANNEL}/8510/note.txt")}}]);
    let mut rest = gateway.clone();
    rest.as_object_mut().unwrap().remove("guild_id");
    let local = author_revision_in_guild(&rest, Some("81"), Some("8000"));
    assert_eq!(author_revision(&gateway, Some("81")), local);
    let without_file = |raw: &Value, parent| {
        let mut plain = raw.clone();
        plain["components"] = json!([]);
        author_revision_in_guild(&plain, parent, Some("8000"))
    };
    assert_ne!(local, without_file(&rest, Some("81")));
    rest["message_reference"]["guild_id"] = "8999".into();
    assert_eq!(
        author_revision_in_guild(&rest, None, Some("8000")),
        without_file(&rest, None)
    );
}

#[tokio::test]
async fn queued_upload_ids_survive_descriptor_truncation() {
    let fixture = Fixture::new().await;
    let mut raw = message("8205", OWNER, &"🎵".repeat(6000));
    raw["attachments"] = json!([
        {"id":"84","filename":"log.txt","description":"x".repeat(59000)},
        {"id":"85","filename":"p.png","size":73,"url":"https://cdn.discordapp.com/attachments/8100/85/p.png?hm=signature"}
    ]);
    fixture.ingest(vec![event("MESSAGE_CREATE", raw)]).await;
    let rows = fixture.drain(CHANNEL);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["attachments"],
        json!([{"id":"84","fetch_via":"discord.fetch_attachment"},{"id":"85","fetch_via":"discord.fetch_attachment"}])
    );
    assert!(crate::message::ascii_json_len(&rows[0]) <= 60 * 1024);
    assert!(rows[0].get("image").is_none());
    assert!(!rows[0].to_string().contains("signature"));
}
