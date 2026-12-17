//! Room posts and follow-ups grounded in several cited human messages.
use super::*;
use crate::gateway::Dispatch;
use crate::vm_source::AttachmentUploadError;
use tokio::sync::mpsc;

const SECOND: &str = "105";
const NONCE: &str = "EyAsUhDkQfOXvQS5hoNzNA";
const FOLLOW_UP: &str = "4449b1da-2622-4a1d-acc5-1890defce804";
const ROOM_IMAGE: &str = "workspace/amused-discord/outbox/81/105/chart.png";

fn png() -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGMQMgkDAAD4AJ3MaiF4AAAAAElFTkSuQmCC")
        .unwrap()
}

fn nonce(send_id: &str) -> String {
    URL_SAFE_NO_PAD.encode(Uuid::parse_str(send_id).unwrap().as_bytes())
}

fn room(send_id: &str, context: &[&str]) -> Value {
    json!({"channel_id":"81","context_message_ids":context,"send_id":send_id,"text":CONTENT})
}

/// A complete own create as both REST and Gateway deliver it.
fn own(id: &str, send_id: &str, text: &str, parent: Option<&str>) -> Value {
    let mut raw = message(id, "42", text);
    raw["author"]["bot"] = true.into();
    raw["nonce"] = nonce(send_id).into();
    for key in ["attachments", "mentions", "mention_roles", "embeds"] {
        raw[key] = json!([]);
    }
    raw["mention_everyone"] = false.into();
    raw["edited_timestamp"] = Value::Null;
    if let Some(parent) = parent {
        raw["type"] = 19.into();
        raw["message_reference"] = json!({"type":0,"channel_id":"81","message_id":parent});
    }
    raw
}

fn upload(id: &str) -> Value {
    json!({"id":id,"filename":"image.png","content_type":"image/png",
        "size":png().len(),"width":1,"height":1})
}

impl Fixture {
    /// Admit a newer human create and show it after PARENT in history.
    fn cite(&self, raw: Value) {
        self.admit_raw(&raw, now_seconds());
        self.show(raw);
    }

    /// History is newest first.
    fn show(&self, raw: Value) {
        let mut state = self.state.lock().unwrap();
        let id = raw["id"].as_str().unwrap().to_owned();
        state.later.as_array_mut().unwrap().insert(0, raw.clone());
        state.messages.insert(id, raw);
    }

    fn two_speakers(&self) {
        self.admit(now_seconds());
        self.cite(message(SECOND, "85", "second speaker"));
    }

    async fn lookup(&self, source: &str) -> Value {
        self.discord
            .invoke_with_journal(
                Some(&self.journal),
                "discord.read",
                &json!({"channel_id":"81","reply_to":source}),
                Duration::from_secs(4),
            )
            .await
    }

    async fn echo(&self, raw: Value) {
        let (tx, rx) = mpsc::channel(1);
        tx.send(Dispatch {
            bot_id: "42".into(),
            kind: "MESSAGE_CREATE".into(),
            data: raw,
        })
        .await
        .unwrap();
        drop(tx);
        crate::intake::run(
            self.discord.config.clone(),
            self.discord.clone(),
            self.journal.clone(),
            rx,
        )
        .await
        .unwrap();
    }

    async fn send_with(&self, vm: &dyn VmSource, args: &Value) -> Value {
        self.discord
            .send_text(
                &self.journal,
                args,
                Instant::now() + Duration::from_secs(8),
                Some(vm),
            )
            .await
    }
}

struct RoomVm {
    path: &'static str,
    reads: Mutex<usize>,
}

impl RoomVm {
    fn new(path: &'static str) -> Self {
        Self {
            path,
            reads: Mutex::new(0),
        }
    }
}

impl VmSource for RoomVm {
    fn read<'a>(
        &'a self,
        path: &'a str,
        _: Instant,
    ) -> amused_sdk::BoxFuture<'a, anyhow::Result<crate::vm_source::Download>> {
        Box::pin(async move {
            assert_eq!(path, self.path);
            *self.reads.lock().unwrap() += 1;
            Ok(crate::vm_source::Download::fixture(png()))
        })
    }

    fn write_attachment<'a>(
        &'a self,
        _: &'a str,
        _: &'a [u8],
        _: Instant,
    ) -> amused_sdk::BoxFuture<'a, std::result::Result<(), AttachmentUploadError>> {
        panic!("outgoing images must only read the VM")
    }
}

#[tokio::test]
async fn room_post_cites_several_speakers_without_a_reference() {
    let f = Fixture::new().await;
    f.two_speakers();
    f.responses([Some((200, own("110", SEND, CONTENT, None)))]);
    let receipt = f.call(&room(SEND, &[SECOND, PARENT])).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["message_id"], "110");
    assert_eq!(receipt["reply_to"], Value::Null);
    {
        let state = f.state.lock().unwrap();
        assert_eq!((state.posts.len(), state.scans), (1, 1));
        let payload = &state.posts[0];
        assert!(payload.get("message_reference").is_none());
        assert_eq!(payload["allowed_mentions"], json!({"parse":[]}));
        assert_eq!(payload["nonce"], NONCE);
        assert_eq!(payload["enforce_nonce"], true);
        assert_eq!(payload["flags"], 1 << 12);
    }
    // A retry with the same set in another order replays the receipt.
    assert_eq!(f.call(&room(SEND, &[PARENT, SECOND])).await, receipt);
    // The UUID stays bound to its context, parent and text.
    for changed in [
        room(SEND, &[PARENT]),
        json!({"channel_id":"81","reply_to":PARENT,"context_message_ids":[PARENT,SECOND],"send_id":SEND,"text":CONTENT}),
    ] {
        assert_eq!(f.call(&changed).await, refused("invalid"));
    }
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    // Either cited source recovers the attempt.
    for source in [PARENT, SECOND] {
        let page = f.lookup(source).await;
        assert_eq!(page["entries"][0]["send_id"], SEND, "{source}");
        assert_eq!(page["entries"][0]["message_id"], "110", "{source}");
    }
}

#[tokio::test]
async fn reply_inside_context_keeps_its_visible_parent() {
    let f = Fixture::new().await;
    f.two_speakers();
    f.responses([Some((200, own("110", SEND, CONTENT, Some(SECOND))))]);
    let mut args = room(SEND, &[PARENT, SECOND]);
    args["reply_to"] = SECOND.into();
    let receipt = f.call(&args).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["reply_to"], SECOND);
    let state = f.state.lock().unwrap();
    assert_eq!(
        state.posts[0]["message_reference"],
        json!({"type":0,"channel_id":"81","message_id":SECOND,"fail_if_not_exists":true})
    );
    assert_eq!(
        state.posts[0]["allowed_mentions"],
        json!({"parse":[],"replied_user":false})
    );
}

#[tokio::test]
async fn follow_up_after_a_genuine_own_post_sends_a_second_part() {
    let f = Fixture::new().await;
    f.two_speakers();
    let first = own("110", SEND, "part one", Some(SECOND));
    f.responses([Some((200, first.clone()))]);
    let mut args = room(SEND, &[PARENT, SECOND]);
    args["reply_to"] = SECOND.into();
    assert_eq!(f.call(&args).await["state"], "posted");
    f.show(first);
    f.responses([Some((200, own("111", FOLLOW_UP, "part two", None)))]);
    let second = f.call(&room(FOLLOW_UP, &[PARENT, SECOND])).await;
    assert_eq!(second["state"], "posted");
    assert_eq!(second["message_id"], "111");
    // Replaying either part posts nothing new.
    assert_eq!(f.call(&args).await["message_id"], "110");
    assert_eq!(f.call(&room(FOLLOW_UP, &[SECOND, PARENT])).await, second);
    assert_eq!(f.state.lock().unwrap().posts.len(), 2);
    let entries = f.lookup(PARENT).await["entries"].clone();
    let ids: Vec<_> = entries
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["send_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, [SEND, FOLLOW_UP]);
}

#[tokio::test]
async fn forged_own_reply_still_makes_the_draft_stale() {
    for (key, value) in [
        ("webhook_id", json!("400")),
        ("author", json!({"id":"42","bot":false})),
    ] {
        let f = Fixture::new().await;
        f.two_speakers();
        let mut forged = own("110", SEND, "imitation", Some(SECOND));
        forged[key] = value;
        f.show(forged);
        let result = f.call(&room(FOLLOW_UP, &[PARENT, SECOND])).await;
        assert_eq!(result["reason"], "stale", "{key}");
        assert!(f.state.lock().unwrap().posts.is_empty());
    }
}

#[tokio::test]
async fn new_relevant_input_is_stale_until_cited() {
    for (author, reply_to) in [
        ("84", None),
        ("85", None),
        ("90", Some(SECOND)),
        ("90", Some(PARENT)),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        // The second speaker's earlier message and unrelated chatter pass.
        f.show(message("103", "85", "before the cited message"));
        f.cite(message(SECOND, "85", "second speaker"));
        let mut later = message("106", author, "new input");
        if let Some(parent) = reply_to {
            later["type"] = 19.into();
            later["message_reference"] = json!({"channel_id":"81","message_id":parent});
        }
        f.show(later.clone());
        f.show(message("107", "91", "unrelated"));
        let result = f.call(&room(SEND, &[PARENT, SECOND])).await;
        assert_eq!(
            result,
            json!({"state":"refused","reason":"stale","message_ids":["106"]}),
            "{author} {reply_to:?}"
        );
        assert!(f.state.lock().unwrap().posts.is_empty());
        // Once admitted, the new message is considered as cited context.
        f.admit_raw(&later, now_seconds());
        f.responses([Some((200, own("110", FOLLOW_UP, CONTENT, None)))]);
        let revised = f.call(&room(FOLLOW_UP, &[PARENT, SECOND, "106"])).await;
        assert_eq!(
            revised["state"], "posted",
            "{author} {reply_to:?} {revised}"
        );
        // The stale refusal remains the outcome of its own UUID.
        assert_eq!(f.call(&room(SEND, &[PARENT, SECOND])).await, result);
        assert_eq!(f.state.lock().unwrap().posts.len(), 1);
    }
}

#[tokio::test]
async fn invalid_context_is_refused_before_any_request() {
    let many: Vec<String> = (1000..=1050).map(|id| id.to_string()).collect();
    let mut cases = vec![
        json!({"channel_id":"81","send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":[],"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":many,"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":["100","100"],"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":["0100"],"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":["x"],"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":[100],"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":"100","send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":null,"reply_to":PARENT,"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":[PARENT],"reply_to":null,"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":[PARENT],"reply_to":SECOND,"send_id":SEND,"text":CONTENT}),
        json!({"channel_id":"81","context_message_ids":[PARENT],"send_id":SEND,"text":" "}),
        // A room image belongs under the newest cited source.
        json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],"send_id":SEND,
            "source":{"vm_path":"workspace/amused-discord/outbox/81/100/chart.png"}}),
        // A visible parent names the outbox even with newer context.
        json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],"reply_to":PARENT,"send_id":SEND,
            "source":{"vm_path":ROOM_IMAGE}}),
    ];
    cases.push(json!({"channel_id":"81","context_message_ids":[PARENT],"send_id":SEND,"text":"x".repeat(2001)}));
    let f = Fixture::new().await;
    f.two_speakers();
    for case in cases {
        assert_eq!(f.call(&case).await, refused("invalid"), "{case}");
    }
    {
        let state = f.state.lock().unwrap();
        assert_eq!((state.grants, state.posts.len()), (0, 0));
    }
    // Fifty distinct IDs are well formed; these were never admitted.
    let fifty: Vec<String> = (1000..1050).map(|id| id.to_string()).collect();
    let fifty: Vec<&str> = fifty.iter().map(String::as_str).collect();
    assert_eq!(f.call(&room(SEND, &fifty)).await, refused("unavailable"));
}

#[tokio::test]
async fn explicit_singleton_context_keeps_the_legacy_digest() {
    let f = Fixture::new().await;
    let old_digest = "3152112759ad0aa8eb66bbeba4d36edc2054fbf68136571806705b25472907d5";
    f.journal
        .reserve_send(f.route(), PARENT, SEND, old_digest, now_seconds())
        .unwrap();
    let mut explicit = args();
    explicit["context_message_ids"] = json!([PARENT]);
    assert_eq!(f.call(&explicit).await, json!({"state":"pending"}));
    assert_eq!(f.post(&explicit).await, json!({"state":"pending"}));
    // Without a visible parent the same source is a different send.
    assert_eq!(f.call(&room(SEND, &[PARENT])).await, refused("invalid"));
    assert!(f.state.lock().unwrap().posts.is_empty());
}

#[tokio::test]
async fn post_checks_citations_independently_of_its_visible_parent() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let mut draft = room(SEND, &[PARENT]);
    draft["reply_to"] = SECOND.into();
    let raw = own("110", SEND, CONTENT, Some(SECOND));
    f.responses([Some((200, raw))]);
    assert_eq!(f.call(&draft).await, refused("invalid"));
    assert_eq!(f.post(&draft).await["reply_to"], SECOND);
    let mut changed = draft.clone();
    changed["context_message_ids"] = json!([SECOND]);
    assert_eq!(f.post(&changed).await, refused("invalid"));

    draft["send_id"] = FOLLOW_UP.into();
    f.state.lock().unwrap().parent["content"] = "a later edit".into();
    assert_eq!(f.post(&draft).await, refused("stale"));
    assert_eq!(f.state.lock().unwrap().posts.len(), 1);
}

#[tokio::test]
async fn cited_peer_requires_current_admission_revision_and_bot_flag() {
    for change in [
        "fresh",
        "edited",
        "later",
        "human_to_bot",
        "bot_to_human",
        "system",
        "revoked",
    ] {
        let mut f = Fixture::new().await;
        let mut original = message(PARENT, "83", "peer input");
        original["author"]["bot"] = (change != "human_to_bot").into();
        f.echo(original.clone()).await;
        f.state.lock().unwrap().parent = original;
        let mut draft = super::args();
        draft["context_message_ids"] = json!([PARENT]);
        match change {
            "edited" => f.state.lock().unwrap().parent["content"] = "edited".into(),
            "later" => {
                let mut raw = message("102", "83", "one more thing");
                raw["author"]["bot"] = true.into();
                f.show(raw);
            }
            "bot_to_human" => f.state.lock().unwrap().parent["author"]["bot"] = false.into(),
            "human_to_bot" => f.state.lock().unwrap().parent["author"]["bot"] = true.into(),
            "system" => f.state.lock().unwrap().parent["author"]["system"] = true.into(),
            "revoked" => {
                let path = f.root.path().join("config.toml");
                let cfg = std::fs::read_to_string(&path)
                    .unwrap()
                    .replace("[\"83\"]", "[]");
                std::fs::write(&path, cfg).unwrap();
                let port = url::Url::parse(&f.discord.base).unwrap().port().unwrap();
                f.discord = Arc::new(Discord::loopback(
                    Arc::new(Config::load(&path, None).unwrap()),
                    port,
                ));
            }
            _ => (),
        }
        let result = f.post(&draft).await;
        match change {
            "fresh" => assert_eq!(result["state"], "posted"),
            "later" => assert_eq!(
                result,
                json!({"state":"refused","reason":"stale","message_ids":["102"]})
            ),
            "system" | "revoked" => assert_eq!(result, refused("unavailable"), "{change}"),
            _ => assert_eq!(result, refused("stale"), "{change}"),
        }
        assert_eq!(
            f.state.lock().unwrap().posts.len(),
            usize::from(change == "fresh")
        );
    }
}

#[tokio::test]
async fn every_cited_source_must_be_the_live_admitted_create() {
    for (reason, change) in [
        ("unavailable", "not_admitted"),
        ("deleted", "missing"),
        ("deleted", "tombstone"),
        ("stale", "edited"),
        ("filtered", "withheld"),
        ("filtered", "webhook"),
        ("unavailable", "author"),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let mut raw = message(SECOND, "85", "second speaker");
        if change != "not_admitted" {
            f.admit_raw(&raw, now_seconds());
        }
        match change {
            "edited" => raw["content"] = "edited".into(),
            "withheld" => raw["content"] = "withheld".into(),
            "webhook" => raw["webhook_id"] = "400".into(),
            "author" => raw["author"] = json!({"id":"85","bot":true}),
            "tombstone" => f
                .journal
                .note_unseen_delete(f.route(), SECOND, now_seconds())
                .unwrap(),
            _ => (),
        }
        if change != "missing" {
            f.show(raw);
        }
        let result = f.call(&room(SEND, &[PARENT, SECOND])).await;
        assert_eq!(result["reason"], reason, "{change}");
        assert!(f.state.lock().unwrap().posts.is_empty(), "{change}");
    }
}

#[tokio::test]
async fn room_posts_require_current_write_permission() {
    let f = Fixture::new().await;
    f.two_speakers();
    f.state.lock().unwrap().grant = READ_HISTORY | ATTACH_FILES;
    assert_eq!(
        f.call(&room(SEND, &[PARENT, SECOND])).await,
        refused("forbidden")
    );
    assert!(f.state.lock().unwrap().posts.is_empty());
}

#[tokio::test]
async fn text_only_room_post_needs_a_text_only_receipt() {
    for (key, value) in [
        ("attachments", json!([upload("200")])),
        ("type", json!(19)),
        ("nonce", json!("another")),
        ("poll", json!({"question":{"text":"poll"}})),
    ] {
        let f = Fixture::new().await;
        f.two_speakers();
        let mut raw = own("110", SEND, CONTENT, None);
        raw[key] = value;
        f.responses([Some((200, raw))]);
        let result = f.call(&room(SEND, &[PARENT, SECOND])).await;
        assert_eq!(result, json!({"state":"unknown"}), "{key}");
    }
}

#[tokio::test]
async fn room_image_uses_the_newest_cited_outbox() {
    let f = Fixture::new().await;
    f.two_speakers();
    let mut confirmed = own("110", SEND, "", None);
    confirmed["attachments"] = json!([upload("200")]);
    f.responses([Some((200, confirmed))]);
    let vm = RoomVm::new(ROOM_IMAGE);
    let args = json!({"channel_id":"81","context_message_ids":[SECOND,PARENT],"send_id":SEND,
        "source":{"vm_path":ROOM_IMAGE}});
    let receipt = f.send_with(&vm, &args).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["attachments"][0]["id"], "200");
    assert_eq!(f.send_with(&vm, &args).await, receipt);
    assert_eq!(*vm.reads.lock().unwrap(), 1);
    {
        let state = f.state.lock().unwrap();
        assert_eq!(state.uploads.len(), 1);
        let body = String::from_utf8_lossy(&state.uploads[0].1);
        assert!(!body.contains("message_reference"));
        assert!(body.contains(NONCE));
    }
    let page = f.lookup(SECOND).await;
    assert_eq!(page["entries"][0]["send_id"], SEND);
    assert!(page["entries"][0]["attachment_sha256"].is_string());
}

#[tokio::test]
async fn uncited_image_uses_canonical_uuid_or_visible_parent_and_replays_once() {
    const UUID_IMAGE: &str =
        "workspace/amused-discord/outbox/81/13202c52-10e4-41f3-97bd-04b986837334/chart.png";
    const REPLY_IMAGE: &str = "workspace/amused-discord/outbox/81/105/chart.png";
    for (parent, path, other_path) in [
        (None, UUID_IMAGE, REPLY_IMAGE),
        (Some(SECOND), REPLY_IMAGE, UUID_IMAGE),
    ] {
        let f = Fixture::new().await;
        let vm = RoomVm::new(path);
        let mut request = json!({"channel_id":"81","send_id":SEND.to_uppercase(),
            "source":{"vm_path":other_path}});
        if let Some(parent) = parent {
            request["reply_to"] = parent.into();
        }
        let post = async |request: &Value| {
            f.discord
                .invoke_scoped(
                    Some(&f.journal),
                    Some(&vm),
                    "discord.post",
                    request,
                    Duration::from_secs(8),
                )
                .await
        };
        assert_eq!(post(&request).await, refused("invalid"));
        let mut raw = own("110", SEND, "", parent);
        raw["attachments"] = json!([upload("200")]);
        f.responses([Some((200, raw))]);
        request["source"]["vm_path"] = path.into();
        let receipt = post(&request).await;
        assert_eq!(receipt["state"], "posted");
        assert_eq!(receipt["attachments"][0]["id"], "200");
        request["send_id"] = SEND.into();
        assert_eq!(post(&request).await, receipt);
        assert_eq!(*vm.reads.lock().unwrap(), 1);
        let state = f.state.lock().unwrap();
        assert_eq!(
            (
                state.grants,
                state.scans,
                state.message_reads,
                state.uploads.len()
            ),
            (3, 0, 0, 1)
        );
    }
}

#[tokio::test]
async fn room_image_with_extra_or_missing_uploads_stays_unknown() {
    for files in [json!([]), json!([upload("200"), upload("201")])] {
        let f = Fixture::new().await;
        f.two_speakers();
        let mut raw = own("110", SEND, "", None);
        raw["attachments"] = files.clone();
        f.responses([Some((200, raw))]);
        let args = json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],"send_id":SEND,
            "source":{"vm_path":ROOM_IMAGE}});
        let result = f.send_with(&RoomVm::new(ROOM_IMAGE), &args).await;
        assert_eq!(result, json!({"state":"unknown"}), "{files}");
    }
}

#[tokio::test]
async fn gateway_echo_confirms_only_the_matching_room_shape() {
    // A text-only attempt ignores an image echo, then accepts its own text.
    let f = Fixture::new().await;
    f.two_speakers();
    f.responses([None]);
    let text = room(SEND, &[PARENT, SECOND]);
    assert_eq!(f.call(&text).await, json!({"state":"unknown"}));
    for (id, caption, files) in [
        ("108", CONTENT, json!([upload("200")])),
        ("109", "withheld", json!([upload("201")])),
        ("110", "withheld", json!("invalid")),
    ] {
        let mut echo = own(id, SEND, caption, None);
        echo["attachments"] = files;
        f.echo(echo).await;
        assert_eq!(f.call(&text).await, json!({"state":"unknown"}), "{id}");
    }
    f.echo(own("111", SEND, CONTENT, None)).await;
    let receipt = f.call(&text).await;
    assert_eq!(receipt["state"], "posted");
    assert_eq!(receipt["message_id"], "111");

    // An image attempt ignores zero-file and two-upload echoes, including
    // filtered ones, then accepts one upload with or without a visible caption.
    for caption in ["", "withheld"] {
        let f = Fixture::new().await;
        f.two_speakers();
        f.responses([None]);
        let image = json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],"send_id":SEND,
            "source":{"vm_path":ROOM_IMAGE}});
        let vm = RoomVm::new(ROOM_IMAGE);
        assert_eq!(f.send_with(&vm, &image).await, json!({"state":"unknown"}));
        let mut two = own("110", SEND, caption, None);
        two["attachments"] = json!([upload("200"), upload("201")]);
        let mut malformed = own("114", SEND, caption, None);
        malformed["attachments"] = json!({"id":"205"});
        for echo in [
            own("112", SEND, "visible caption", None),
            own("113", SEND, "withheld", None),
            two,
            malformed,
        ] {
            f.echo(echo).await;
            assert_eq!(
                f.send_with(&vm, &image).await,
                json!({"state":"unknown"}),
                "{caption:?}"
            );
        }
        let mut one = own("111", SEND, caption, None);
        one["attachments"] = json!([upload("202")]);
        f.echo(one).await;
        let receipt = f.send_with(&vm, &image).await;
        assert_eq!(receipt["state"], "posted", "{caption:?}");
        assert_eq!(receipt["message_id"], "111");
        assert_eq!(*vm.reads.lock().unwrap(), 1);
    }
}

#[tokio::test]
async fn note_on_any_cited_source_after_a_confirmed_room_post() {
    let f = Fixture::new().await;
    f.two_speakers();
    f.responses([Some((200, own("110", SEND, CONTENT, None)))]);
    assert_eq!(
        f.call(&room(SEND, &[PARENT, SECOND])).await["state"],
        "posted"
    );
    let note = |reply_to: &str, note_id: &str| {
        json!({"channel_id":"81","reply_to":reply_to,"send_id":SEND,"note_id":note_id,
            "action":"add","kind":"decision","text":"Ship at 14:00 UTC.","person_id":"85"})
    };
    let invoke = |args: Value| {
        let f = &f;
        async move {
            f.discord
                .invoke_with_journal(
                    Some(&f.journal),
                    "discord.scratchpad",
                    &args,
                    Duration::from_secs(4),
                )
                .await
        }
    };
    let added = invoke(note(SECOND, FOLLOW_UP)).await;
    assert_eq!(added["state"], "added", "{added}");
    // The person must be the cited source's author.
    let other = invoke(note(PARENT, "dce93e2d-0eb7-41b1-b2c3-090c1ccb9bfc")).await;
    assert_eq!(other, refused("forbidden"));
    // An uncited message cannot borrow the receipt.
    f.cite(message("106", "85", "uncited"));
    let uncited = invoke(note("106", "0e0f6a43-7a1e-4ad6-94f5-c62fae6d1a39")).await;
    assert_eq!(uncited["state"], "refused");
    // The cited source still needs live proof.
    f.state.lock().unwrap().messages.remove(SECOND);
    let gone = invoke(note(SECOND, "6b4c9d0e-9d8b-4b0e-a4a5-0b7d5c0f2a11")).await;
    assert_eq!(gone["state"], "refused");
}

fn reply_to_post(id: &str, author: &str, text: &str, post: &str) -> Value {
    let mut raw = message(id, author, text);
    raw["type"] = 19.into();
    raw["message_reference"] = json!({"type":0,"channel_id":"81","message_id":post});
    raw
}

#[tokio::test]
async fn human_reply_to_a_confirmed_part_is_new_input() {
    for parent in [None, Some(SECOND)] {
        for (text, admitted) in [("stop, skip part two", true), ("withheld", false)] {
            let f = Fixture::new().await;
            f.two_speakers();
            let first = own("110", SEND, "first part", parent);
            f.responses([Some((200, first.clone()))]);
            let mut args = room(SEND, &[PARENT, SECOND]);
            if let Some(parent) = parent {
                args["reply_to"] = parent.into();
            }
            assert_eq!(f.call(&args).await["state"], "posted");
            f.show(first);
            let correction = reply_to_post("111", "90", text, "110");
            if admitted {
                f.cite(correction);
            } else {
                f.show(correction);
            }
            let result = f.call(&room(FOLLOW_UP, &[PARENT, SECOND])).await;
            let expected = if admitted {
                json!({"state":"refused","reason":"stale","message_ids":["111"]})
            } else {
                // A filtered reply still counts but its ID stays private.
                refused("stale")
            };
            assert_eq!(result, expected, "{parent:?} {text}");
            assert_eq!(f.state.lock().unwrap().posts.len(), 1);
            if admitted {
                // Citing the reply shows the draft has reconsidered it.
                let revised = "0e0f6a43-7a1e-4ad6-94f5-c62fae6d1a39";
                f.responses([Some((200, own("112", revised, "revised", None)))]);
                let posted = f.call(&room(revised, &[PARENT, SECOND, "111"])).await;
                assert_eq!(posted["state"], "posted", "{parent:?} {posted}");
            }
        }
    }
}

#[tokio::test]
async fn replies_to_posts_outside_the_conversation_do_not_block() {
    for kind in ["other_context", "passive", "uncited"] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        f.cite(message(SECOND, "85", "second speaker"));
        f.cite(message("106", "86", "a different thread of talk"));
        let target = match kind {
            // A confirmed ordinary send that cites none of the later sources.
            "other_context" => {
                let post = own("110", SEND, "about 106", Some("106"));
                f.responses([Some((200, post.clone()))]);
                let mut args = room(SEND, &["106"]);
                args["reply_to"] = "106".into();
                // The fixture serves one history list; nothing follows 106.
                let later = std::mem::replace(&mut f.state.lock().unwrap().later, json!([]));
                assert_eq!(f.call(&args).await["state"], "posted");
                f.state.lock().unwrap().later = later;
                f.show(post);
                "110"
            }
            // An own create with no linked attempt.
            "passive" => {
                let post = own("110", SEND, "observed only", None);
                f.echo(post.clone()).await;
                f.show(post);
                "110"
            }
            _ => {
                f.responses([Some((200, own("110", SEND, CONTENT, None)))]);
                let request = json!({"channel_id":"81","send_id":SEND,"text":CONTENT});
                assert_eq!(f.post(&request).await["state"], "posted");
                "110"
            }
        };
        f.cite(reply_to_post("111", "90", "about that post", target));
        f.responses([Some((200, own("112", FOLLOW_UP, CONTENT, None)))]);
        let result = f.call(&room(FOLLOW_UP, &[PARENT, SECOND])).await;
        assert_eq!(result["state"], "posted", "{kind} {result}");
    }
}

mod receipts;
