use super::*;
use crate::config::Config;
use crate::intake::author_revision;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const GET: &str = "GET /channels/81/messages/101";
const PATCH: &str = "PATCH /channels/81/messages/101";
const DELETE: &str = "DELETE /channels/81/messages/101";

struct Step {
    line: &'static str,
    payload: Option<Value>,
    status: u16,
    response: Value,
}

fn step(line: &'static str, status: u16, response: Value) -> Step {
    Step {
        line,
        payload: None,
        status,
        response,
    }
}

fn access() -> [Step; 3] {
    [
        step(
            "GET /applications/@me",
            200,
            json!({"flags":1<<19, "bot":{"id":"42"}}),
        ),
        step(
            "GET /channels/81",
            200,
            json!({"id":"81", "guild_id":"80", "type":0}),
        ),
        step(
            "GET /channels/81/permissions/member/42",
            200,
            json!({"permissions":"2147483647"}),
        ),
    ]
}

fn message(text: &str) -> Value {
    json!({
        "channel_id":"81", "guild_id":"80", "id":"101", "author":{"id":"42", "bot":true},
        "type":19, "message_reference":{"channel_id":"81", "message_id":"100"},
        "timestamp":"2026-12-01T19:00:00Z", "edited_timestamp":"2026-12-01T19:01:00Z",
        "content":text, "attachments":[]
    })
}

fn patch(text: &str, files: &[&str], status: u16, response: Value) -> Step {
    let attachments: Vec<_> = files.iter().map(|id| json!({"id":id})).collect();
    Step {
        payload: Some(
            json!({"content":text, "allowed_mentions":{"parse":[], "replied_user":false}, "attachments":attachments}),
        ),
        ..step(PATCH, status, response)
    }
}

struct Fixture {
    _dir: TempDir,
    discord: Discord,
    journal: Journal,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
}

impl Fixture {
    async fn new(steps: Vec<Step>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            bot_token = "fixture-bot-token"
            owner_user_id = "84"
            private_phrases = ["withheld"]
            muse_skills_dir = "skills"
            [guilds."80".channels]
            "81" = "502975d7-ae79-4320-b154-5af11414b781"
        "#,
        )
        .unwrap();
        let config = Config::load(&path, None).unwrap();
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let discord = Discord::loopback(Arc::new(config), listener.local_addr().unwrap().port());
        let (stop, done) = oneshot::channel();
        let server = tokio::spawn(async move {
            for expected in steps {
                let mut conn = BufReader::new(listener.accept().await.unwrap().0);
                let mut line = String::new();
                conn.read_line(&mut line).await.unwrap();
                assert_eq!(line.trim_end(), format!("{} HTTP/1.1", expected.line));
                let mut length = 0;
                loop {
                    line.clear();
                    assert_ne!(conn.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = line.split_once(':')
                        && key.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut payload = vec![0; length];
                conn.read_exact(&mut payload).await.unwrap();
                let decoded =
                    (!payload.is_empty()).then(|| serde_json::from_slice(&payload).unwrap());
                assert_eq!(expected.payload, decoded);
                if expected.status == 0 {
                    continue;
                } // Drop without acknowledgement.
                if expected.status == 1 {
                    assert_eq!(conn.read(&mut [0]).await.unwrap(), 0);
                    continue;
                }
                let body = if expected.status == 204 {
                    String::new()
                } else {
                    expected.response.to_string()
                };
                let header = format!(
                    "HTTP/1.1 {} test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    expected.status,
                    body.len()
                );
                conn.get_mut().write_all(header.as_bytes()).await.unwrap();
                conn.get_mut().write_all(body.as_bytes()).await.unwrap();
            }
            tokio::select! {
                _ = listener.accept() => panic!("unexpected request after scripted exchange"),
                _ = done => {}
            }
        });
        Self {
            _dir: dir,
            discord,
            journal,
            stop,
            server,
        }
    }

    fn record(&self, raw: &Value) {
        let route = self.discord.route("81").unwrap();
        let body = project(raw, route, None, "42", &self.discord.config).unwrap();
        self.journal
            .record_post(
                route,
                &author_revision(raw, body["reply_to"].as_str()),
                &body,
                None,
                now_seconds(),
            )
            .unwrap();
    }

    async fn call(&self, command: &str, args: Value) -> Value {
        self.discord
            .invoke_with_journal(Some(&self.journal), command, &args, Duration::from_secs(2))
            .await
    }

    fn state(&self) -> Option<String> {
        self.journal
            .post_state(self.discord.route("81").unwrap(), "101")
            .unwrap()
    }

    async fn finish(self) {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(2), self.server)
            .await
            .unwrap()
            .unwrap();
    }
}

fn ids() -> Value {
    json!({"channel_id":"81","message_id":"101"})
}

fn edit(text: &str) -> Value {
    json!({"channel_id":"81", "message_id":"101", "text":text})
}

#[tokio::test]
async fn clears_filtered_caption_preserves_files_and_reports_only_admitted_descriptors() {
    let mut original = message("withheld after policy reload");
    original["type"] = 0.into();
    original
        .as_object_mut()
        .unwrap()
        .remove("message_reference");
    original["attachments"] = json!([
        {"id":"431", "content_type":"image/png","filename":"art.png","description":"withheld metadata","url":"internal"},
        {"id":"432","filename":"report.txt"}
    ]);
    let mut result = original.clone();
    result["content"] = "".into();
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, original.clone()));
    steps.push(patch("", &["431", "432"], 200, result));
    let fixture = Fixture::new(steps).await;
    original["content"] = "first caption".into();
    fixture.record(&original);
    let receipt = fixture.call("discord.edit", edit("")).await;
    assert_eq!(
        receipt,
        json!({"state":"edited", "channel_id":"81", "message_id":"101", "text":"",
        "attachments":[{"id":"431","content_type":"image/png","filename":"art.png","fetch_via":"discord.fetch_attachment"},
                       {"id":"432","filename":"report.txt","fetch_via":"discord.fetch_attachment"}]})
    );
    fixture.finish().await;
}

#[tokio::test]
async fn clears_a_file_caption_and_reconciles_lost_responses_by_attachment_id() {
    for (filename, mime, lost) in [
        ("video.mp4", "video/mp4", false),
        ("attachment.txt", "text/plain", true),
    ] {
        let mut before = message("old");
        before["attachments"] = json!([{"id":"432","filename":filename,"content_type":mime}]);
        let mut after = before.clone();
        after["content"] = "".into();
        let mut steps = Vec::from(access());
        steps.push(step(GET, 200, before.clone()));
        if lost {
            steps.push(patch("", &["432"], 0, Value::Null));
            steps.extend(access());
            steps.push(step(GET, 200, after.clone()));
        } else {
            steps.push(patch("", &["432"], 200, after.clone()));
        }
        let fixture = Fixture::new(steps).await;
        fixture.record(&before);
        let result = fixture.call("discord.edit", edit("")).await;
        assert_eq!(
            result,
            json!({"state":"edited","channel_id":"81","message_id":"101","text":"",
                "attachments":[{"id":"432","filename":filename,"content_type":mime,"fetch_via":"discord.fetch_attachment"}]})
        );
        fixture.finish().await;
    }
}

#[tokio::test]
async fn retries_only_after_429_then_reconciles_malformed_success_from_same_id() {
    let before = message("old");
    let mut after_wait = before.clone();
    after_wait["attachments"] = json!([{"id":"341","filename":"new.png"}]);
    let submitted = "@everyone <@42>";
    let mut confirmed = after_wait.clone();
    confirmed["content"] = submitted.into();
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, before.clone()));
    steps.push(patch(submitted, &[], 429, json!({"retry_after":0.001})));
    steps.extend(access());
    steps.push(step(GET, 200, after_wait));
    steps.push(patch(
        submitted,
        &["341"],
        200,
        json!({"content":submitted}),
    ));
    steps.extend(access());
    steps.push(step(GET, 200, confirmed));
    let fixture = Fixture::new(steps).await;
    fixture.record(&before);
    let receipt = fixture.call("discord.edit", edit(submitted)).await;
    assert_eq!(
        receipt,
        json!({"state":"edited","message_id":"101","channel_id":"81","text":submitted,
        "attachments":[{"id":"341","filename":"new.png","fetch_via":"discord.fetch_attachment"}]})
    );
    fixture.finish().await;
}

#[tokio::test]
async fn ambiguous_write_with_different_current_text_is_unknown() {
    let before = message("old");
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, before.clone()));
    steps.push(patch("wanted", &[], 0, Value::Null));
    steps.extend(access());
    steps.push(step(GET, 200, message("withheld by policy")));
    let fixture = Fixture::new(steps).await;
    fixture.record(&before);
    assert_eq!(
        fixture.call("discord.edit", edit("wanted")).await,
        json!({"state":"unknown"})
    );
    let entries = fixture
        .journal
        .entries(fixture.discord.route("81").unwrap(), "100", 0, 20)
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1["context_state"], "filtered");
    assert!(entries[0].1.get("text").is_none());
    fixture.finish().await;
}

#[tokio::test]
async fn confirms_deleted_only_for_unknown_message_and_replays_after_current_access() {
    let before = message("old");
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, message("withheld during cleanup")));
    steps.push(step(DELETE, 503, Value::Null));
    steps.push(access().into_iter().next().unwrap());
    steps.push(step("GET /channels/81", 404, json!({"code":10003})));
    steps.extend(access());
    steps.push(step(GET, 404, json!({"code":10003})));
    steps.extend(access());
    steps.push(step(GET, 200, before.clone()));
    steps.push(step(DELETE, 0, Value::Null));
    steps.extend(access());
    steps.push(step(GET, 404, json!({"code":10008})));
    steps.extend(access());
    let fixture = Fixture::new(steps).await;
    fixture.record(&before);
    assert_eq!(
        fixture.call("discord.delete", ids()).await,
        json!({"state":"unknown"})
    );
    assert_eq!(fixture.state().as_deref(), Some("posted"));
    assert_eq!(
        fixture.call("discord.delete", ids()).await,
        Failure::Unavailable.response()
    );
    assert_eq!(fixture.state().as_deref(), Some("posted"));
    let (a, b) = tokio::join!(
        fixture.call("discord.delete", ids()),
        fixture.call("discord.delete", ids())
    );
    let receipt = json!({"state":"deleted", "channel_id":"81", "message_id":"101"});
    assert_eq!(a, receipt);
    assert_eq!(b, receipt);
    assert_eq!(fixture.state().as_deref(), Some("deleted"));
    fixture.finish().await;
}

#[tokio::test]
async fn rechecks_revoked_permission_after_429_and_records_acknowledged_delete() {
    let original = message("old");
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, original.clone()));
    steps.push(step(DELETE, 429, json!({"retry_after":0.001})));
    let [app, channel, mut permission] = access();
    permission.response = json!({"permissions":"0"});
    steps.extend([app, channel, permission]);
    steps.extend(access());
    steps.push(step(GET, 200, original.clone()));
    steps.push(step(DELETE, 204, Value::Null));
    let fixture = Fixture::new(steps).await;
    fixture.record(&original);
    assert_eq!(
        fixture.call("discord.delete", ids()).await,
        Failure::Forbidden.response()
    );
    assert_eq!(fixture.state().as_deref(), Some("posted"));
    assert_eq!(
        fixture.call("discord.delete", ids()).await["state"],
        "deleted"
    );
    assert_eq!(fixture.state().as_deref(), Some("deleted"));
    fixture.finish().await;
}

#[tokio::test]
async fn refuses_malformed_arguments_unrecorded_id_empty_text_and_foreign_author() {
    let before = message("old");
    let mut foreign = before.clone();
    foreign["author"] = json!({"id":"99","bot":true});
    let mut steps = Vec::from(access());
    steps.extend(access());
    steps.push(step(GET, 200, before.clone()));
    steps.extend(access());
    steps.push(step(GET, 200, foreign));
    let fixture = Fixture::new(steps).await;
    for (command, args) in [
        ("discord.edit", ids()),
        (
            "discord.delete",
            json!({"channel_id":"81","message_id":"101","text":null}),
        ),
        ("discord.edit", edit(&"x".repeat(2001))),
        (
            "discord.edit",
            json!({"channel_id":"81","message_id":"101","text":"ok","attachments":[]}),
        ),
    ] {
        assert_eq!(
            fixture.call(command, args).await,
            Failure::Invalid.response()
        );
    }
    assert_eq!(
        fixture.call("discord.edit", edit("withheld")).await,
        Failure::Filtered.response()
    );
    assert_eq!(
        fixture.call("discord.delete", ids()).await,
        Failure::Missing.response()
    );
    fixture.record(&before);
    assert_eq!(
        fixture.call("discord.edit", edit("")).await,
        Failure::Invalid.response()
    );
    assert_eq!(
        fixture.call("discord.delete", ids()).await,
        Failure::Forbidden.response()
    );
    fixture.finish().await;
}

#[tokio::test]
async fn returns_exact_patch_echo_and_leaves_dispatched_timeout_unknown() {
    let before = message("old");
    let mut steps = Vec::from(access());
    steps.push(step(GET, 200, before.clone()));
    steps.push(patch(
        "submitted",
        &[],
        200,
        message("Discord normalized this"),
    ));
    steps.extend(access());
    steps.push(step(GET, 200, message("Discord normalized this")));
    steps.push(step(DELETE, 1, Value::Null));
    let fixture = Fixture::new(steps).await;
    fixture.record(&before);
    let receipt = fixture.call("discord.edit", edit("submitted")).await;
    assert_eq!(receipt["text"], "Discord normalized this");
    let result = fixture
        .discord
        .invoke_with_journal(
            Some(&fixture.journal),
            "discord.delete",
            &ids(),
            Duration::from_millis(250),
        )
        .await;
    assert_eq!(result, json!({"state":"unknown"}));
    assert_eq!(fixture.state().as_deref(), Some("posted"));
    fixture.finish().await;
}
