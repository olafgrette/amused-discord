use super::Discord;
use crate::config::Config;
use crate::journal::Journal;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

pub(super) const GRANT: u64 = (1 << 10) | (1 << 11) | (1 << 15) | (1 << 16);
pub(super) const PATH: &str = "/attachments/81/85/p.png";

pub(super) fn png() -> Vec<u8> {
    STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGPUTWFnYGAAAAMsAJqnEoiGAAAAAElFTkSuQmCC").unwrap()
}

pub(super) struct Fixture {
    pub(super) discord: Discord,
    listener: TcpListener,
    pub(super) journal: Journal,
    _dir: TempDir,
}

pub(super) struct Step {
    path: String,
    pub(super) status: u16,
    body: Vec<u8>,
    pub(super) headers: String,
    pub(super) pause_mid_body: Option<Duration>,
}

impl Step {
    pub(super) fn new(path: &str, status: u16, body: Vec<u8>) -> Self {
        Self {
            path: path.to_owned(),
            status,
            body,
            headers: String::new(),
            pause_mid_body: None,
        }
    }

    pub(super) fn json(path: &str, body: &Value) -> Self {
        Self::new(path, 200, serde_json::to_vec(body).unwrap())
    }
}

pub(super) fn scope(permissions: u64) -> Vec<Step> {
    vec![
        Step::json(
            "/applications/@me",
            &json!({"bot":{"id":"42"},"flags":1<<19}),
        ),
        Step::json(
            "/channels/81",
            &json!({"id":"81","guild_id":"80","type":0,"name":"channel"}),
        ),
        Step::json(
            "/channels/81/permissions/member/42",
            &json!({"permissions":permissions.to_string()}),
        ),
    ]
}

pub(super) fn snapshot(raw: &Value) -> Vec<Step> {
    let mut steps = scope(GRANT);
    steps.push(Step::json("/channels/81/messages/82", raw));
    steps
}

impl Fixture {
    pub(super) async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            bot_token = "fixture-only"
            owner_user_id = "83"
            private_phrases = ["withheld"]
            muse_skills_dir = "skills"
            [guilds."80".channels]
            "81" = "502975d7-ae79-4320-b154-5af11414b781"
        "#,
        )
        .unwrap();
        let config = Arc::new(Config::load(&path, None).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let discord = Discord::loopback(config, listener.local_addr().unwrap().port());
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        Self {
            discord,
            listener,
            journal,
            _dir: dir,
        }
    }

    pub(super) fn message(&self) -> Value {
        json!({"id":"82","channel_id":"81","guild_id":"80","type":0,"author":{"id":"83"},
            "timestamp":"2026-01-01T00:00:00Z","edited_timestamp":null,"content":"",
            "attachments":[{"id":"85","content_type":"image/png","filename":"p.png","size":png().len(),
            "url": format!("{}{PATH}?hm=first", self.discord.cdn_origin)}]})
    }

    pub(super) async fn serve(&self, steps: Vec<Step>) {
        for step in steps {
            let mut conn = BufReader::new(self.listener.accept().await.unwrap().0);
            let mut line = String::new();
            conn.read_line(&mut line).await.unwrap();
            assert_eq!(line.trim_end(), format!("GET {} HTTP/1.1", step.path));
            let mut auth = false;
            loop {
                line.clear();
                assert!(conn.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                auth |= line.to_ascii_lowercase().starts_with("authorization:");
            }
            assert_eq!(auth, !step.path.starts_with("/attachments/"));
            let head = format!(
                "HTTP/1.1 {} fixture\r\nConnection: close\r\nContent-Length: {}\r\n{}\r\n",
                step.status,
                step.body.len(),
                step.headers
            );
            conn.get_mut().write_all(head.as_bytes()).await.unwrap();
            if let Some(delay) = step.pause_mid_body {
                let (first, rest) = step.body.split_at(step.body.len() / 2);
                conn.get_mut().write_all(first).await.unwrap();
                tokio::time::sleep(delay).await;
                conn.get_mut().write_all(rest).await.unwrap();
            } else {
                conn.get_mut().write_all(&step.body).await.unwrap();
            }
        }
    }
}
