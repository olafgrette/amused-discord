use super::*;
use crate::vm_source::{AttachmentUploadError, InvalidImageSource};
use std::sync::atomic::{AtomicUsize, Ordering};

const VM_PATH: &str = "workspace/amused-discord/outbox/81/100/private draft 世界";
const BUDGET: Duration = Duration::from_secs(12);

fn png() -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGMQMgkDAAD4AJ3MaiF4AAAAAElFTkSuQmCC")
        .unwrap()
}

fn image_args() -> Value {
    json!({"channel_id":"81","reply_to":PARENT,"send_id":SEND,"source":{"vm_path":VM_PATH}})
}

fn confirmed(text: &str) -> Value {
    let mut raw = posted();
    raw["content"] = text.into();
    raw["attachments"] = json!([{"id":"200","filename":"image.png","content_type":"image/png",
        "size":png().len(),"width":1,"height":1}]);
    raw
}

type ReadGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

// Reading removes the file. A duplicate or rate-limit retry cannot obtain it again.
#[derive(Default)]
struct Vm {
    file: Mutex<Option<anyhow::Result<Vec<u8>>>>,
    reads: AtomicUsize,
    gate: Mutex<Option<ReadGate>>,
}

impl Vm {
    fn with_file(bytes: Vec<u8>) -> Arc<Self> {
        Self::with_result(Ok(bytes))
    }

    fn with_result(result: anyhow::Result<Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            file: Mutex::new(Some(result)),
            ..Self::default()
        })
    }

    fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (send, seen) = oneshot::channel();
        let (release, recv) = oneshot::channel();
        *self.gate.lock().unwrap() = Some((send, recv));
        (seen, release)
    }
}

impl VmSource for Vm {
    fn read<'a>(
        &'a self,
        path: &'a str,
        _: Instant,
    ) -> amused_sdk::BoxFuture<'a, anyhow::Result<Vec<u8>>> {
        Box::pin(async move {
            assert_eq!(path, VM_PATH);
            self.reads.fetch_add(1, Ordering::SeqCst);
            let result = self
                .file
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow::anyhow!("missing private fixture"))?;
            let gate = self.gate.lock().unwrap().take();
            if let Some((send, release)) = gate {
                send.send(()).unwrap();
                release.await?;
            }
            result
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

impl Fixture {
    async fn restart(mut self) -> Self {
        let root = std::mem::replace(&mut self.root, tempfile::tempdir().unwrap());
        drop(self);
        Self::in_root(root).await
    }

    fn send_image(&self, vm: Arc<Vm>, args: Value, budget: Duration) -> JoinHandle<Value> {
        let discord = self.discord.clone();
        let journal = self.journal.clone();
        tokio::spawn(async move {
            discord
                .send_text(&journal, &args, Instant::now() + budget, Some(&*vm))
                .await
        })
    }
}

fn assert_upload(
    (content_type, body): &(String, Vec<u8>),
    caption: &str,
    filename: &str,
    mime: &str,
    bytes: &[u8],
) {
    let boundary = content_type
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap();
    let payload = json!({
        "content":caption, "nonce":"EyAsUhDkQfOXvQS5hoNzNA", "enforce_nonce":true,
        "message_reference":{"type":0,"channel_id":"81","message_id":PARENT,"fail_if_not_exists":true},
        "allowed_mentions":{"parse":[],"replied_user":false}, "flags":1<<12
    });
    let mut expected = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"payload_json\"\r\nContent-Type: application/json\r\n\r\n{payload}\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"files[0]\"; filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n"
    ).into_bytes();
    expected.extend(bytes);
    expected.extend(format!("\r\n--{boundary}--\r\n").as_bytes());
    assert_eq!(body, &expected);
}

#[tokio::test]
async fn one_download_across_racing_calls_and_multipart_retry() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let trigger = f.journal.peek(f.route(), now_seconds()).unwrap().unwrap();
    assert!(
        f.journal
            .claim(f.route(), trigger.id, now_seconds())
            .unwrap()
    );
    f.journal
        .accept(trigger.id, "accepted", now_seconds())
        .unwrap();
    let vm = Vm::with_file(png());
    let (seen, release) = vm.hold();
    let raw = confirmed("");
    f.responses([
        Some((429, json!({"retry_after":0}))),
        Some((200, raw.clone())),
    ]);
    let send = f.send_image(vm.clone(), image_args(), BUDGET);
    timeout_at(Instant::now() + BUDGET, seen)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.call(&image_args()).await, json!({"state":"pending"}));
    let mut changed = image_args();
    changed["text"] = "new caption".into();
    assert_eq!(f.call(&changed).await, refused("invalid"));
    changed = image_args();
    changed["source"]["vm_path"] = format!("{VM_PATH}.png").into();
    assert_eq!(f.call(&changed).await, refused("invalid"));
    assert_eq!(f.call(&args()).await, refused("invalid"));
    release.send(()).unwrap();
    let result = send.await.unwrap();
    assert_eq!(
        result,
        json!({"state":"posted","message_id":"110","channel_id":"81","reply_to":PARENT,
        "text":"","attachments":raw["attachments"]})
    );
    assert_eq!(f.call(&image_args()).await, result);
    assert_eq!(vm.reads.load(Ordering::SeqCst), 1);
    let page = f
        .discord
        .invoke_with_journal(
            Some(&f.journal),
            "discord.read",
            &json!({"channel_id":"81","reply_to":PARENT}),
            BUDGET,
        )
        .await;
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["send_id"], SEND);
    assert_eq!(entries[0]["attachments"], raw["attachments"]);
    assert_eq!(
        entries[0]["attachment_sha256"],
        format!("{:x}", Sha256::digest(png()))
    );
    assert!(!page.to_string().contains(VM_PATH));
    let echo = f.journal.peek(f.route(), now_seconds()).unwrap().unwrap();
    assert_eq!(echo.body["event"], "posted");
    assert_eq!(echo.body["text"], "");
    assert_eq!(echo.body["attachments"], raw["attachments"]);
    assert!(f.journal.claim(f.route(), echo.id, now_seconds()).unwrap());
    f.journal
        .accept(echo.id, "accepted", now_seconds())
        .unwrap();
    assert!(f.journal.peek(f.route(), now_seconds()).unwrap().is_none());
    let state = f.state.lock().unwrap();
    assert!(state.posts.is_empty());
    assert_eq!(state.uploads.len(), 2);
    for upload in &state.uploads {
        assert_upload(upload, "", "image.png", "image/png", &png());
    }
}

#[tokio::test]
async fn jpeg_uses_its_validated_mime_and_filename() {
    let jpeg = base64::engine::general_purpose::STANDARD
        .decode("/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0aHBwgJC4nICIsIxwcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/2wBDAQkJCQwLDBgNDRgyIRwhMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjL/wAARCAABAAIDASIAAhEBAxEB/8QAFQABAQAAAAAAAAAAAAAAAAAAAAf/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/8QAFQEBAQAAAAAAAAAAAAAAAAAABAb/xAAUEQEAAAAAAAAAAAAAAAAAAAAA/9oADAMBAAIRAxEAPwCQgKEF/9k=").unwrap();
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let mut raw = confirmed("");
    raw["attachments"] = json!([{"id":"201","filename":"image.jpg","content_type":"image/jpeg",
        "size":jpeg.len(),"width":2,"height":1}]);
    f.responses([Some((200, raw.clone()))]);
    let result = f
        .send_image(Vm::with_file(jpeg.clone()), image_args(), BUDGET)
        .await
        .unwrap();
    assert_eq!(result["attachments"], raw["attachments"]);
    assert_upload(
        &f.state.lock().unwrap().uploads[0],
        "",
        "image.jpg",
        "image/jpeg",
        &jpeg,
    );
}

#[tokio::test]
async fn path_caption_and_target_are_checked_before_read() {
    let f = Fixture::new().await;
    let vm = Vm::with_file(png());
    let prefix = "workspace/amused-discord/outbox/81/100";
    let remaining = 4096 - prefix.len() - 1;
    let longest = format!(
        "{prefix}/{}{}",
        "é".repeat(remaining / 2),
        "x".repeat(remaining % 2)
    );
    assert!(Source { vm_path: &longest }.in_scope("81", PARENT));
    for path in [
        "https://example.test/draft.png".to_owned(),
        format!("/{VM_PATH}"),
        VM_PATH.replace("/81/", "/82/"),
        VM_PATH.replace("/100/", "/101/"),
        format!("{prefix}/"),
        format!("{prefix}/."),
        format!("{prefix}/.."),
        format!("{prefix}/../100/a.png"),
        format!("{prefix}//a.png"),
        format!("{prefix}/sub/a.png"),
        format!("{prefix}/..\\a.png"),
        format!("{prefix}/a\0.png"),
        format!("{prefix}/a\"b.png"),
        format!("{prefix}/a\u{2028}b.png"),
        format!("{prefix}/a\u{200b}b.png"),
        format!("{longest}x"),
        format!("./{VM_PATH}"),
    ] {
        let mut args = image_args();
        args["source"]["vm_path"] = path.into();
        assert_eq!(
            f.send_image(vm.clone(), args, BUDGET).await.unwrap(),
            refused("invalid")
        );
    }
    assert_eq!(f.state.lock().unwrap().grants, 0);
    let mut blocked = image_args();
    blocked["text"] =
        "https://cdn.discordapp.com/attachments/81/100/a.png?hm=private-signature".into();
    assert_eq!(
        f.send_image(vm.clone(), blocked, BUDGET).await.unwrap(),
        refused("filtered")
    );
    let mut no_target = image_args();
    no_target["send_id"] = Uuid::from_u128(20).to_string().into();
    assert_eq!(
        f.send_image(vm.clone(), no_target, BUDGET).await.unwrap(),
        refused("unavailable")
    );
    f.admit(now_seconds());
    f.state.lock().unwrap().grant &= !ATTACH_FILES;
    let mut denied = image_args();
    denied["send_id"] = Uuid::from_u128(21).to_string().into();
    assert_eq!(
        f.send_image(vm.clone(), denied, BUDGET).await.unwrap(),
        refused("forbidden")
    );
    let entries = f.journal.entries(f.route(), PARENT, 0, 10).unwrap();
    assert!(
        !serde_json::to_string(&entries)
            .unwrap()
            .contains("private-signature")
    );
    assert_eq!(vm.reads.load(Ordering::SeqCst), 0);
    assert!(f.state.lock().unwrap().uploads.is_empty());
}

#[tokio::test]
async fn edit_or_permission_revocation_during_download_suppresses_upload() {
    for edit in [true, false] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let vm = Vm::with_file(png());
        let (seen, release) = vm.hold();
        let send = f.send_image(vm.clone(), image_args(), BUDGET);
        timeout_at(Instant::now() + BUDGET, seen)
            .await
            .unwrap()
            .unwrap();
        if edit {
            let raw = {
                let mut state = f.state.lock().unwrap();
                state.parent["content"] = "corrected question".into();
                state.parent.clone()
            };
            let mut update = project(&raw, f.route(), None, "42", &f.discord.config).unwrap();
            update["event"] = "update".into();
            f.journal
                .enqueue(
                    f.route(),
                    &author_revision(&raw, None),
                    &update,
                    now_seconds(),
                )
                .unwrap();
        } else {
            f.state.lock().unwrap().grant &= !ATTACH_FILES;
        }
        release.send(()).unwrap();
        assert_eq!(
            send.await.unwrap(),
            refused(if edit { "stale" } else { "forbidden" })
        );
        assert!(f.state.lock().unwrap().uploads.is_empty());
    }
}

#[tokio::test]
async fn attachment_permission_is_rechecked_after_a_rejected_upload() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let vm = Vm::with_file(png());
    f.responses([Some((429, json!({"retry_after":0})))]);
    let (seen, release) = f.gate("/channels/81/messages");
    let send = f.send_image(vm.clone(), image_args(), BUDGET);
    timeout_at(Instant::now() + BUDGET, seen)
        .await
        .unwrap()
        .unwrap();
    f.state.lock().unwrap().grant &= !ATTACH_FILES;
    release.send(()).unwrap();
    assert_eq!(send.await.unwrap(), refused("forbidden"));
    assert_eq!(vm.reads.load(Ordering::SeqCst), 1);
    assert_eq!(f.state.lock().unwrap().uploads.len(), 1);
}

#[tokio::test]
async fn a_retry_keeps_its_staging_permit_until_settlement() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    f.responses([
        Some((429, json!({"retry_after":0}))),
        Some((200, confirmed(""))),
    ]);
    let (posted, reject) = f.gate("/channels/81/messages");
    let (retry, resume) = f.gate("/channels/81/permissions/member/42");
    let first = f.send_image(Vm::with_file(png()), image_args(), BUDGET);
    timeout_at(Instant::now() + BUDGET, posted)
        .await
        .unwrap()
        .unwrap();
    reject.send(()).unwrap();
    timeout_at(Instant::now() + BUDGET, retry)
        .await
        .unwrap()
        .unwrap();

    // The first image is clean and ready for retry. Occupy the second slot
    // and let another invocation exhaust its deadline waiting to read the VM.
    let other = timeout_at(Instant::now() + BUDGET, IMAGE_STAGING.acquire())
        .await
        .unwrap()
        .unwrap();
    let mut args = image_args();
    args["send_id"] = Uuid::from_u128(22).to_string().into();
    let vm = Vm::with_file(png());
    assert_eq!(
        f.send_image(vm.clone(), args.clone(), Duration::from_millis(450))
            .await
            .unwrap(),
        refused("unavailable")
    );
    assert_eq!(vm.reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.call(&args).await, refused("unavailable"));
    drop(other);
    resume.send(()).unwrap();
    assert_eq!(first.await.unwrap()["state"], "posted");
}

#[tokio::test]
async fn deadline_during_vm_read_leaves_a_definite_refusal() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    let vm = Vm::with_file(png());
    let (seen, _hold) = vm.hold();
    let send = f.send_image(vm.clone(), image_args(), Duration::from_secs(3));
    timeout_at(Instant::now() + BUDGET, seen)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(send.await.unwrap(), refused("unavailable"));
    assert_eq!(f.call(&image_args()).await, refused("unavailable"));
    let entries = f.journal.entries(f.route(), PARENT, 0, 10).unwrap();
    assert!(entries[0].1.get("attachment_sha256").is_none());
    assert!(f.state.lock().unwrap().uploads.is_empty());
}

#[tokio::test]
async fn failed_oversized_and_truncated_downloads_replay_their_refusal_after_restart() {
    let oversized =
        anyhow::Error::new(InvalidImageSource).context("fixture VM download exceeds size limit");
    let mut oversized_png = png();
    oversized_png.resize(crate::media::MAX_SOURCE_BYTES + 1, 0);
    for (vm, reason) in [
        (Arc::new(Vm::default()), "unavailable"),
        (Vm::with_result(Err(oversized)), "invalid"),
        (Vm::with_file(oversized_png), "invalid"),
        (Vm::with_file(png()[..40].to_vec()), "invalid"),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let result = f
            .send_image(vm.clone(), image_args(), BUDGET)
            .await
            .unwrap();
        assert_eq!(result, refused(reason));
        assert!(f.state.lock().unwrap().uploads.is_empty());
        let f = f.restart().await;
        assert_eq!(f.call(&image_args()).await, result);
        assert_eq!(vm.reads.load(Ordering::SeqCst), 1);
        let entries = f.journal.entries(f.route(), PARENT, 0, 10).unwrap();
        assert_eq!(
            entries[0].1,
            json!({"state":"refused","reason":reason,"send_id":SEND})
        );
        assert!(f.state.lock().unwrap().uploads.is_empty());
    }
}

#[tokio::test]
async fn upload_requires_a_matching_discord_attachment() {
    for (field, bad) in [
        ("id", json!("0")),
        ("filename", json!("other.png")),
        ("size", json!(0)),
        ("content_type", json!("text/plain")),
        ("width", json!(3)),
        ("attachments", json!([])),
        ("description", json!("x".repeat(70_000))),
    ] {
        let f = Fixture::new().await;
        f.admit(now_seconds());
        let mut raw = confirmed("");
        if field == "attachments" {
            raw[field] = bad;
        } else {
            raw["attachments"][0][field] = bad;
        }
        f.responses([Some((200, raw))]);
        assert_eq!(
            f.send_image(Vm::with_file(png()), image_args(), BUDGET)
                .await
                .unwrap(),
            json!({"state":"unknown"}),
            "{field}"
        );
        assert_eq!(f.state.lock().unwrap().uploads.len(), 1);
    }
}

#[tokio::test]
async fn lost_upload_response_recovers_across_restart_without_the_vm_file() {
    let f = Fixture::new().await;
    f.admit(now_seconds());
    f.responses([None]);
    let mut args = image_args();
    args["text"] = CONTENT.into();
    let mut dirty = png();
    let private = b"private fixture metadata";
    dirty.extend(private);
    let vm = Vm::with_file(dirty);
    let unknown = json!({"state":"unknown"});
    assert_eq!(
        f.send_image(vm.clone(), args.clone(), BUDGET)
            .await
            .unwrap(),
        unknown
    );
    {
        let state = f.state.lock().unwrap();
        assert_eq!(state.uploads.len(), 1);
        assert_upload(&state.uploads[0], CONTENT, "image.png", "image/png", &png());
    }
    let db = std::fs::read(f.root.path().join("state/journal.sqlite3")).unwrap();
    for needle in [VM_PATH.as_bytes(), private.as_slice(), png().as_slice()] {
        assert!(!db.windows(needle.len()).any(|part| part == needle));
    }
    let f = f.restart().await;
    assert_eq!(f.call(&args).await, unknown);
    let raw = confirmed(CONTENT);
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
    assert_eq!(receipt["text"], CONTENT);
    assert_eq!(receipt["attachments"], raw["attachments"]);
    assert_eq!(f.call(&args).await, receipt);
    assert_eq!(
        f.journal.entries(f.route(), PARENT, 0, 10).unwrap()[0].1["attachment_sha256"],
        format!("{:x}", Sha256::digest(png()))
    );
    assert!(f.state.lock().unwrap().uploads.is_empty());
    assert_eq!(vm.reads.load(Ordering::SeqCst), 1);
}
