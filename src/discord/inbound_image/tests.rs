use super::*;
use crate::config::Config;
use crate::discord::DeliveryView;
use crate::intake::{author_revision, image_candidate};
use crate::journal::{Item, Journal};
use crate::message::{ascii_json_len, project};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::timeout;

const NOW: i64 = 1_767_225_600;
const GRANT: u64 = (1 << 10) | (1 << 11) | (1 << 15) | (1 << 16);
const PATH: &str = "/attachments/81/85/p.png";

fn png() -> Vec<u8> {
    STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGPUTWFnYGAAAAMsAJqnEoiGAAAAAElFTkSuQmCC").unwrap()
}

#[test]
fn url_requires_the_scoped_origin_ids_and_one_filename() {
    let origin = "https://cdn.discordapp.com";
    let parse = |url: &str| attachment_url(origin, "81", "85", Some("a +é.png"), url);
    let good = format!("{origin}/attachments/81/85/a%20+%C3%A9.png?hm=fixture");
    assert!(parse(&good).is_some());
    for bad in [
        good.replace("https:", "http:"),
        good.replace(".com/", ".com:404/"),
        good.replace(".com/", ".com.example.invalid/"),
        good.replace(".com/", ".com@example.invalid/"),
        good.replace("cdn.", "user@cdn."),
        good.replace("/81/", "/82/"),
        good.replace("/85/", "/86/"),
        good.replace("/85/", "/86/../85/"),
        good.replace("a%20+", "a%2f+"),
        good.replace("a%20+", "a%5c+"),
        good.replace("a%20+", "../a%20+"),
        good.replace("a%20+", "b%20+"),
        good.replace(".png?", ".png#ignored?"),
    ] {
        assert!(parse(&bad).is_none());
    }
    assert!(
        attachment_url(
            origin,
            "81",
            "85",
            Some(".. "),
            &format!("{origin}/attachments/81/85/.. ")
        )
        .is_none()
    );
}

#[test]
fn selects_first_eligible_or_reports_first_advertised_image() {
    let mut raw = json!({"attachments":[
        {"id":"41","filename":"notes.txt"}, {"id":"42","filename":"p.GIF"},
        {"id":"43","filename":"large.png","size":crate::media::MAX_SOURCE_BYTES+1},
        {"id":"44","filename":"no-size.jpg"}, {"id":"45","filename":"p.JpEg","size":42},
        {"id":"46","filename":"file","content_type":"IMAGE/PNG","size":20}
    ]});
    assert_eq!(image_candidate(&raw).unwrap().id, "45");
    raw["attachments"].as_array_mut().unwrap().remove(4);
    assert_eq!(image_candidate(&raw).unwrap().id, "46");
    raw["attachments"].as_array_mut().unwrap().pop();
    let first = image_candidate(&raw).unwrap();
    assert_eq!((first.id, first.size), ("42", Err("unsupported")));
    raw["attachments"].as_array_mut().unwrap().remove(1);
    assert_eq!(image_candidate(&raw).unwrap().size, Err("too_large"));
}

struct Fixture {
    discord: Discord,
    listener: TcpListener,
    journal: Journal,
    _dir: TempDir,
}

struct Step {
    path: String,
    status: u16,
    body: Vec<u8>,
    headers: String,
}

impl Step {
    fn new(path: &str, status: u16, body: Vec<u8>) -> Self {
        Self {
            path: path.to_owned(),
            status,
            body,
            headers: String::new(),
        }
    }

    fn json(path: &str, body: &Value) -> Self {
        Self::new(path, 200, serde_json::to_vec(body).unwrap())
    }
}

fn scope(permissions: u64) -> Vec<Step> {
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

fn snapshot(raw: &Value) -> Vec<Step> {
    let mut steps = scope(GRANT);
    steps.push(Step::json("/channels/81/messages/82", raw));
    steps
}

impl Fixture {
    async fn new() -> Self {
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

    fn message(&self) -> Value {
        json!({"id":"82","channel_id":"81","guild_id":"80","type":0,"author":{"id":"83"},
            "timestamp":"2026-01-01T00:00:00Z","edited_timestamp":null,"content":"",
            "attachments":[{"id":"85","content_type":"image/png","filename":"p.png","size":png().len(),
            "url": format!("{}{PATH}?hm=first", self.discord.cdn_origin)}]})
    }

    fn enqueue(&self, raw: &Value) -> Item {
        let cfg = &self.discord.config;
        let route = &cfg.routes["81"];
        let body = project(raw, route, None, "42", cfg).unwrap();
        self.journal
            .enqueue(
                route,
                &author_revision(raw, body["reply_to"].as_str()),
                &body,
                NOW,
            )
            .unwrap();
        self.journal.peek(route, NOW).unwrap().unwrap()
    }

    async fn serve(&self, steps: Vec<Step>) {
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
            conn.get_mut().write_all(&step.body).await.unwrap();
        }
    }

    async fn view(&self, item: &Item, steps: Vec<Step>) -> DeliveryView {
        let route = &self.discord.config.routes["81"];
        timeout(Duration::from_secs(5), async {
            let (view, ()) =
                tokio::join!(self.discord.delivery_view(route, item), self.serve(steps));
            view
        })
        .await
        .expect("preflight did not follow the fixture's request sequence")
    }
}

#[tokio::test]
async fn refreshes_once_and_rechecks_after_staging_an_image_only_message() {
    let f = Fixture::new().await;
    let raw = f.message();
    let item = f.enqueue(&raw);
    let mut fresh = raw.clone();
    fresh["attachments"][0]["url"] = format!("{}{PATH}?hm=fresh", f.discord.cdn_origin).into();
    let mut steps = snapshot(&raw);
    steps.push(Step::new(&format!("{PATH}?hm=first"), 403, vec![]));
    steps.extend(snapshot(&fresh));
    steps.push(Step::new(&format!("{PATH}?hm=fresh"), 200, png()));
    steps.extend(snapshot(&fresh));
    let DeliveryView::Ready {
        body,
        image: Some(image),
        ..
    } = f.view(&item, steps).await
    else {
        panic!("expected image");
    };
    assert_eq!(image.bytes, png());
    assert_eq!(body["text"], "");
    assert_eq!(
        body["image"],
        json!({"state":"inline","attachment_id":"85","content_type":"image/png","width":2,"height":1})
    );
    assert_eq!(body["attachments"][0]["size"], png().len());
    assert!(!body.to_string().contains("hm="));
}

#[tokio::test]
async fn reports_a_truncated_transfer_or_unsafe_redirect_after_final_recheck() {
    for redirect in [false, true] {
        let f = Fixture::new().await;
        let raw = f.message();
        let item = f.enqueue(&raw);
        let mut steps = snapshot(&raw);
        let mut response = Step::new(&format!("{PATH}?hm=first"), 200, png()[..25].to_vec());
        if redirect {
            response.status = 302;
            response.headers = "Location: /channels/81/messages/82\r\n".into();
        }
        steps.push(response);
        steps.extend(snapshot(&raw));
        let DeliveryView::Ready {
            body, image: None, ..
        } = f.view(&item, steps).await
        else {
            panic!("expected fallback");
        };
        assert_eq!(
            body["image"],
            json!({"state":"unavailable","reason":"download_failed","attachment_id":"85"})
        );
    }
}

#[tokio::test]
async fn repeated_expiry_uses_one_refresh_then_returns_unavailable() {
    let f = Fixture::new().await;
    let raw = f.message();
    let item = f.enqueue(&raw);
    let mut steps = vec![];
    for _ in 0..2 {
        steps.extend(snapshot(&raw));
        steps.push(Step::new(&format!("{PATH}?hm=first"), 404, vec![]));
    }
    steps.extend(snapshot(&raw));
    let DeliveryView::Ready {
        body, image: None, ..
    } = f.view(&item, steps).await
    else {
        panic!("expected fallback");
    };
    assert_eq!(body["image"]["reason"], "download_failed");
}

#[tokio::test]
async fn unavailable_images_and_own_posts_avoid_cdn_io() {
    for (author, mime, size, reason) in [
        ("83", "image/gif", 42, Some("unsupported")),
        (
            "83",
            "image/png",
            crate::media::MAX_SOURCE_BYTES + 1,
            Some("too_large"),
        ),
        ("42", "image/png", 42, None),
    ] {
        let f = Fixture::new().await;
        let mut raw = f.message();
        raw["author"] = json!({"id":author,"bot":author == "42"});
        raw["attachments"][0]["filename"] = "attachment".into();
        raw["attachments"][0]["content_type"] = mime.into();
        raw["attachments"][0]["size"] = size.into();
        let item = f.enqueue(&raw);
        let DeliveryView::Ready {
            body, image: None, ..
        } = f.view(&item, snapshot(&raw)).await
        else {
            panic!("expected descriptor-only delivery");
        };
        assert_eq!(body["attachments"][0]["id"], "85");
        if let Some(reason) = reason {
            assert_eq!(
                body["image"],
                json!({"attachment_id":"85","state":"unavailable","reason":reason})
            );
        } else {
            assert_eq!(body["event"], "posted");
            assert!(body.get("image").is_none());
        }
    }
}

#[tokio::test]
async fn rate_limit_retries_the_scoped_url_then_follows_a_scoped_redirect() {
    let f = Fixture::new().await;
    let raw = f.message();
    let item = f.enqueue(&raw);
    let path = format!("{PATH}?hm=first");
    let mut steps = snapshot(&raw);
    let mut limited = Step::new(&path, 429, vec![]);
    limited.headers = "Retry-After: 0.01\r\n".into();
    steps.push(limited);
    let mut redirect = Step::new(&path, 307, vec![]);
    redirect.headers = "Location: ?hm=valid\r\n".into();
    steps.push(redirect);
    steps.push(Step::new(&format!("{PATH}?hm=valid"), 200, png()));
    steps.extend(snapshot(&raw));
    assert!(matches!(
        f.view(&item, steps).await,
        DeliveryView::Ready { image: Some(_), .. }
    ));
}

#[tokio::test]
async fn revoking_attachment_permission_or_filtering_source_discards_staged_pixels() {
    let f = Fixture::new().await;
    let raw = f.message();
    let item = f.enqueue(&raw);
    let mut steps = snapshot(&raw);
    steps.push(Step::new(&format!("{PATH}?hm=first"), 200, png()));
    steps.extend(scope(GRANT & !(1 << 15)));
    assert!(matches!(f.view(&item, steps).await, DeliveryView::Wait));
    let mut filtered = raw.clone();
    filtered["content"] = "withheld".into();
    let mut steps = snapshot(&raw);
    steps.push(Step::new(&format!("{PATH}?hm=first"), 200, png()));
    steps.extend(snapshot(&filtered));
    assert!(matches!(
        f.view(&item, steps).await,
        DeliveryView::Withhold {
            state: "filtered",
            ..
        }
    ));
}

#[tokio::test]
async fn edit_before_fetch_during_refresh_or_after_download_returns_clean_replacement() {
    let f = Fixture::new().await;
    let raw = f.message();
    let item = f.enqueue(&raw);
    let mut fresh = raw.clone();
    fresh["content"] = "changed".into();
    for status in [None, Some(403), Some(200)] {
        let mut steps = vec![];
        if let Some(status) = status {
            steps = snapshot(&raw);
            steps.push(Step::new(&format!("{PATH}?hm=first"), status, png()));
        }
        steps.extend(snapshot(&fresh));
        let DeliveryView::Ready {
            body,
            image: None,
            observation: Some(revision),
        } = f.view(&item, steps).await
        else {
            panic!("expected fresh projection");
        };
        assert!(!item.matches_revision(&revision.revision));
        assert_eq!(body["text"], "changed");
        assert!(body.get("image").is_none());
    }
}

#[tokio::test]
async fn retains_image_id_and_budget_with_an_oversized_projection() {
    let f = Fixture::new().await;
    let mut raw = f.message();
    raw["content"] = ("🎵".repeat(4500) + &"x".repeat(17000)).into();
    raw["type"] = 19.into();
    raw["message_reference"] = json!({"channel_id":"81","message_id":"79"});
    raw["referenced_message"] = Value::Null;
    raw["attachments"].as_array_mut().unwrap().insert(
        0,
        json!({"id":"84","filename":"log.txt","description":"x".repeat(59000)}),
    );
    let item = f.enqueue(&raw);
    let mut steps = snapshot(&raw);
    steps.push(Step::new(&format!("{PATH}?hm=first"), 200, png()));
    steps.extend(snapshot(&raw));
    let DeliveryView::Ready {
        mut body,
        image: Some(_),
        ..
    } = f.view(&item, steps).await
    else {
        panic!("expected bounded image projection");
    };
    assert!(ascii_json_len(&body) <= 60 * 1024);
    assert_eq!(body["image"]["attachment_id"], "85");
    assert_eq!(body["attachments"], json!([{"id":"85"}]));
    assert_eq!(body["reply_context"]["state"], "deleted");
    body["reply_context"] = json!({"state":"unavailable"});
    assert_eq!(ascii_json_len(&body), 60 * 1024);
    assert!(!body["text"].as_str().unwrap().is_empty());
    assert!(
        body["truncated_fields"]
            .as_array()
            .unwrap()
            .contains(&json!("text"))
    );
}
