use super::*;
use crate::discord::attachment_fixture::*;
use amused_sdk::BoxFuture;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Default)]
struct Vm {
    writes: Mutex<Vec<(String, Vec<u8>)>>,
    interrupt: bool,
    stall_on: Option<usize>,
}

impl VmSource for Vm {
    fn read<'a>(
        &'a self,
        _: &'a str,
        _: Instant,
    ) -> BoxFuture<'a, anyhow::Result<crate::vm_source::Download>> {
        panic!("fetch opened a VM download")
    }

    fn write_attachment<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
        _: Instant,
    ) -> BoxFuture<'a, std::result::Result<(), AttachmentUploadError>> {
        Box::pin(async move {
            let count = {
                let mut writes = self.writes.lock().unwrap();
                writes.push((path.to_owned(), bytes.to_vec()));
                writes.len()
            };
            if self.stall_on == Some(count) {
                std::future::pending::<()>().await;
            }
            if self.interrupt {
                return Err(AttachmentUploadError::Unconfirmed);
            }
            Ok(())
        })
    }
}

fn args(id: Option<&str>) -> Value {
    let mut value = json!({"channel_id":"81","message_id":"82"});
    if let Some(id) = id {
        value["attachment_id"] = id.into();
    }
    value
}

fn descriptor(f: &Fixture, id: &str, filename: &str, mime: &str, size: usize) -> Value {
    let url = format!(
        "{}/attachments/81/{id}/{filename}?hm=signed-secret",
        f.discord.cdn_origin
    );
    json!({"id":id,"filename":filename,"content_type":mime,"size":size,"url":url})
}

fn cdn_reply(file: &Value, status: u16, bytes: Vec<u8>) -> Step {
    let url = reqwest::Url::parse(file["url"].as_str().unwrap()).unwrap();
    Step::new(&url[url::Position::BeforePath..], status, bytes)
}

async fn invoke(f: &Fixture, vm: &Vm, args: &Value, steps: Vec<Step>, budget: Duration) -> Value {
    let run = f
        .discord
        .invoke_scoped(None, Some(vm), "discord.fetch_attachment", args, budget);
    let (out, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run, f.serve(steps))
    })
    .await
    .expect("fetch did not follow the expected HTTP sequence");
    out
}

async fn fetch(f: &Fixture, vm: &Vm, id: Option<&str>, steps: Vec<Step>) -> Value {
    invoke(f, vm, &args(id), steps, Duration::from_secs(6)).await
}

fn expected(id: &str, bytes: &[u8]) -> Value {
    let sha = format!("{:x}", Sha256::digest(bytes));
    json!({"state":"fetched","attachment_id":id,"bytes":bytes.len(),"sha256":sha,
           "vm_path":format!("workspace/amused-discord/inbox/81/82/{id}/{sha}")})
}

#[tokio::test]
async fn selects_each_file_by_id_and_returns_only_a_confirmed_content_address() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let mut raw = f.message(); // Leave the first attachment in place.
    let mut dirty = png();
    dirty.extend_from_slice(b"private image metadata");
    let cases = [
        (
            "86",
            "text/csv",
            b"label,value\nfixture-private,19\n".to_vec(),
        ),
        (
            "87",
            "application/pdf",
            b"%PDF-1.7\nfixture-private\n".to_vec(),
        ),
        ("88", "application/octet-stream", dirty),
    ];
    for (id, mime, bytes) in &cases {
        let file = descriptor(&f, id, "withheld", mime, bytes.len());
        raw["attachments"].as_array_mut().unwrap().push(file);
    }
    for (n, (id, _, bytes)) in cases.iter().enumerate() {
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(&raw["attachments"][n + 1], 200, bytes.clone()));
        steps.extend(snapshot(&raw));
        let out = fetch(&f, &vm, Some(id), steps).await;
        assert_eq!(out, expected(id, bytes));
        assert_eq!(
            vm.writes.lock().unwrap().last().unwrap(),
            &(out["vm_path"].as_str().unwrap().to_owned(), bytes.clone())
        );
    }
}

#[tokio::test]
async fn refreshes_only_the_selected_expired_link_and_rechecks_before_upload() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let raw = f.message();
    let mut fresh = raw.clone();
    fresh["attachments"][0]["url"] = format!("{}{PATH}?hm=rotated", f.discord.cdn_origin).into();
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&raw["attachments"][0], 403, vec![]));
    steps.extend(snapshot(&fresh));
    steps.push(cdn_reply(&fresh["attachments"][0], 200, png()));
    steps.extend(snapshot(&fresh));
    assert_eq!(
        fetch(&f, &vm, Some("85"), steps).await,
        expected("85", &png())
    );

    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&raw["attachments"][0], 404, vec![]));
    steps.extend(snapshot(&fresh));
    steps.push(cdn_reply(&fresh["attachments"][0], 403, vec![]));
    steps.extend(snapshot(&fresh));
    assert_eq!(
        fetch(&f, &vm, Some("85"), steps).await,
        json!({"state":"refused","attachment_id":"85","reason":"download_failed"})
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn redirects_stay_with_the_selected_file_and_short_reads_fail_closed() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let raw = f.message();
    let file = &raw["attachments"][0];
    let mut unsafe_redirect = cdn_reply(file, 302, vec![]);
    unsafe_redirect.headers = "Location: /channels/81/messages/82\r\n".into();
    for reply in [unsafe_redirect, cdn_reply(file, 200, png()[..25].to_vec())] {
        let mut steps = snapshot(&raw);
        steps.push(reply);
        steps.extend(snapshot(&raw));
        assert_eq!(
            fetch(&f, &vm, Some("85"), steps).await,
            json!({"state":"refused","attachment_id":"85","reason":"download_failed"})
        );
    }
    assert!(vm.writes.lock().unwrap().is_empty());

    let mut steps = snapshot(&raw);
    let mut redirect = cdn_reply(file, 307, vec![]);
    redirect.headers = "Location: ?hm=valid\r\n".into();
    steps.push(redirect);
    steps.push(Step::new(&format!("{PATH}?hm=valid"), 200, png()));
    steps.extend(snapshot(&raw));
    assert_eq!(
        fetch(&f, &vm, Some("85"), steps).await,
        expected("85", &png())
    );
}

#[tokio::test]
async fn unfulfillable_retry_after_leaves_time_for_the_next_attachment() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let mut raw = f.message();
    let other = descriptor(&f, "86", "notes.txt", "text/plain", 2);
    raw["attachments"]
        .as_array_mut()
        .unwrap()
        .push(other.clone());
    let mut limited = cdn_reply(&raw["attachments"][0], 429, vec![]);
    limited.headers = "Retry-After: 3\r\n".into();
    let mut steps = snapshot(&raw);
    steps.push(limited);
    steps.extend(snapshot(&raw));
    steps.extend(snapshot(&raw));
    steps.push(cdn_reply(&other, 200, b"OK".to_vec()));
    steps.extend(snapshot(&raw));
    let out = invoke(&f, &vm, &args(None), steps, Duration::from_secs(2)).await;
    assert_eq!(
        out,
        json!({"state":"complete","results":[
            {"state":"refused","attachment_id":"85","reason":"download_failed"},
            expected("86", b"OK")
        ]})
    );
}

#[tokio::test]
async fn explicit_fetch_waits_for_a_feasible_cdn_retry() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let raw = f.message();
    let file = &raw["attachments"][0];
    let mut limited = cdn_reply(file, 429, vec![]);
    limited.headers = "Retry-After: 4.1\r\n".into();
    let mut steps = snapshot(&raw);
    steps.push(limited);
    steps.push(cdn_reply(file, 200, png()));
    steps.extend(snapshot(&raw));
    let out = invoke(&f, &vm, &args(Some("85")), steps, Duration::from_secs(9)).await;
    assert_eq!(out, expected("85", &png()));
}

#[tokio::test]
async fn slow_cdn_body_completes_within_the_command_deadline() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let raw = f.message();
    let mut slow = cdn_reply(&raw["attachments"][0], 200, png());
    slow.pause_mid_body = Some(Duration::from_millis(4200));
    let mut steps = snapshot(&raw);
    steps.push(slow);
    steps.extend(snapshot(&raw));
    let out = invoke(&f, &vm, &args(Some("85")), steps, Duration::from_secs(9)).await;
    assert_eq!(out, expected("85", &png()));
}

#[tokio::test]
async fn refuses_revoked_hidden_missing_or_replaced_targets_before_writing() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let raw = f.message();
    let mut missing = raw.clone();
    missing["attachments"] = json!([]);
    missing["referenced_message"] = raw.clone();
    let mut hidden = raw.clone();
    hidden["content"] = "withheld".into();
    let mut webhook = raw.clone();
    webhook["webhook_id"] = "99".into();
    let mut foreign = raw.clone();
    foreign["guild_id"] = "99".into();
    let mut changed = raw.clone();
    changed["attachments"][0]["size"] = 12345.into();
    let mut moved = raw.clone();
    moved["attachments"][0]["url"] = "https://example.invalid/replacement".into();
    let mut deleted = scope(GRANT);
    deleted.push(Step::new(
        "/channels/81/messages/82",
        404,
        br#"{"code":10008}"#.to_vec(),
    ));

    for (after, reason) in [
        (snapshot(&missing), "unavailable"),
        (snapshot(&hidden), "filtered"),
        (snapshot(&webhook), "filtered"),
        (scope(GRANT & !(1 << 16)), "forbidden"),
        (deleted, "unavailable"),
        (snapshot(&foreign), "forbidden"),
        (snapshot(&changed), "unavailable"),
        (snapshot(&moved), "unavailable"),
    ] {
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(&raw["attachments"][0], 200, png()));
        steps.extend(after);
        assert_eq!(
            fetch(&f, &vm, Some("85"), steps).await,
            json!({"state":"refused","attachment_id":"85","reason":reason})
        );
    }
    for (steps, reason) in [
        (snapshot(&missing), "unavailable"),
        (snapshot(&hidden), "filtered"),
        (scope(GRANT & !(1 << 10)), "forbidden"),
    ] {
        assert_eq!(
            fetch(&f, &vm, Some("85"), steps).await,
            json!({"state":"refused","attachment_id":"85","reason":reason})
        );
    }
    assert!(vm.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn charges_each_original_byte_once_and_limits_both_batch_and_file_size() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let mut raw = f.message();
    let large = vec![b'x'; MAX_SOURCE_BYTES];
    let mut padded = png();
    padded.resize(MAX_SOURCE_BYTES, 0);
    let a = descriptor(&f, "85", "photo.png", "image/png", padded.len());
    let b = descriptor(&f, "86", "data", "image/png", large.len());
    let c = descriptor(&f, "87", "data", "text/csv", 1);
    let d = descriptor(&f, "88", "data", "text/csv", MAX_SOURCE_BYTES + 1);
    raw["attachments"] = json!([a, b, c, d]);
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&a, 200, padded.clone()));
    steps.extend(snapshot(&raw));
    steps.extend(snapshot(&raw));
    steps.push(cdn_reply(&b, 200, large.clone()));
    steps.extend(snapshot(&raw));
    steps.extend(snapshot(&raw));
    steps.extend(snapshot(&raw));
    let out = fetch(&f, &vm, None, steps).await;
    assert_eq!(
        out,
        json!({"state":"complete","results":[expected("85",&padded),expected("86",&large),
        {"state":"refused","attachment_id":"87","reason":"batch_limit"},
        {"state":"refused","attachment_id":"88","reason":"too_large"}]})
    );
    let writes = vm.writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    assert!(writes[0].1 == padded && writes[1].1 == large);
}

#[tokio::test]
async fn rejects_caller_paths_invalid_sources_and_malformed_batches_without_upload() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    for field in ["url", "filename", "vm_path", "source"] {
        let mut arg = args(Some("85"));
        arg[field] = "private caller value".into();
        assert_eq!(
            invoke(&f, &vm, &arg, vec![], Duration::from_secs(1)).await,
            Failure::Invalid.response()
        );
    }
    let mut null = args(None);
    null["attachment_id"] = Value::Null;
    assert_eq!(
        invoke(&f, &vm, &null, vec![], Duration::from_secs(1)).await,
        Failure::Invalid.response()
    );
    for id in ["../85", "085", "https://example.invalid/f", ""] {
        assert_eq!(
            fetch(&f, &vm, Some(id), vec![]).await,
            Failure::Invalid.response()
        );
    }
    let mut foreign = args(Some("85"));
    foreign["channel_id"] = "123".into();
    assert_eq!(
        invoke(&f, &vm, &foreign, vec![], Duration::from_secs(1)).await,
        json!({"state":"refused","attachment_id":"85","reason":"forbidden"})
    );

    let mut raw = f.message();
    let file = raw["attachments"][0].clone();
    raw["attachments"][0]["filename"] = Value::Null;
    assert_eq!(
        fetch(&f, &vm, Some("85"), snapshot(&raw)).await,
        json!({"state":"refused","attachment_id":"85","reason":"download_failed"})
    );
    raw["attachments"][0] = file.clone();
    raw["attachments"][0]["url"] =
        format!("{}/attachments/81/999/p.png", f.discord.cdn_origin).into();
    assert_eq!(
        fetch(&f, &vm, Some("85"), snapshot(&raw)).await,
        json!({"state":"refused","attachment_id":"85","reason":"download_failed"})
    );
    raw["attachments"] = json!([file, file]);
    assert_eq!(
        fetch(&f, &vm, None, snapshot(&raw)).await,
        json!({"state":"complete","results":[]})
    );
    raw["attachments"] = (1..=MAX_ATTACHMENTS + 1)
        .map(|n| json!({"id":n.to_string()}))
        .collect();
    assert_eq!(
        fetch(&f, &vm, None, snapshot(&raw)).await,
        Failure::Unavailable.response()
    );
    raw["attachments"] = json!([]);
    assert_eq!(
        fetch(&f, &vm, None, snapshot(&raw)).await,
        json!({"state":"complete","results":[]})
    );
    assert!(vm.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn batch_fetches_only_unique_projected_ids_in_order() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let duplicate = descriptor(&f, "95", "double.gif", "image/gif", 3);
    let good = descriptor(&f, "96", "good.txt", "text/plain", 3);
    let last = descriptor(&f, "94", "last.txt", "text/plain", 1);
    let mut raw = f.message();
    raw["attachments"] = json!([duplicate, good, duplicate, {"id":"invalid"}, last]);

    let projected = crate::message::project(
        &raw,
        f.discord.route("81").unwrap(),
        None,
        "42",
        &f.discord.config,
    )
    .unwrap();
    let ids: Vec<_> = projected["attachments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["96", "94"]);

    for id in [None, Some("95"), Some("96")] {
        let response = fetch(&f, &vm, id, scope(GRANT & !(1 << 16))).await;
        assert_eq!(response["state"], "refused");
        assert_eq!(response["reason"], "forbidden");
    }
    assert_eq!(
        fetch(&f, &vm, Some("95"), snapshot(&raw)).await,
        json!({"state":"refused","attachment_id":"95","reason":"unavailable"})
    );
    assert!(vm.writes.lock().unwrap().is_empty());

    let stages = |file: &Value, bytes: &[u8]| {
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(file, 200, bytes.to_vec()));
        steps.extend(snapshot(&raw));
        steps
    };
    let single = fetch(&f, &vm, Some("96"), stages(&good, b"abc")).await;
    assert_eq!(single, expected("96", b"abc"));
    let mut batch = stages(&good, b"abc");
    batch.extend(stages(&last, b"z"));
    assert_eq!(
        fetch(&f, &vm, None, batch).await,
        json!({"state":"complete","results":[single, expected("94", b"z")]})
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 3);

    let mut oversized = vec![duplicate; MAX_ATTACHMENTS];
    oversized.push(good);
    raw["attachments"] = json!(oversized);
    assert_eq!(
        fetch(&f, &vm, None, snapshot(&raw)).await,
        Failure::Unavailable.response()
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn transfer_error_and_deadline_hide_uncertain_paths_and_preserve_prior_receipts() {
    let f = Fixture::new().await;
    let mut raw = f.message();
    let bytes = b"same,bytes\n";
    let files: Vec<_> = ["85", "86", "87"]
        .into_iter()
        .map(|id| descriptor(&f, id, "same.csv", "text/csv", bytes.len()))
        .collect();
    raw["attachments"] = json!(files);
    let stages = |file: &Value| {
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(file, 200, bytes.to_vec()));
        steps.extend(snapshot(&raw));
        steps
    };
    let vm = Vm {
        interrupt: true,
        ..Vm::default()
    };
    assert_eq!(
        fetch(&f, &vm, Some("85"), stages(&files[0])).await,
        json!({"state":"unknown","attachment_id":"85"})
    );
    let vm = Vm {
        stall_on: Some(2),
        ..Vm::default()
    };
    let mut steps = stages(&files[0]);
    steps.extend(stages(&files[1]));
    assert_eq!(
        invoke(&f, &vm, &args(None), steps, Duration::from_secs(1)).await,
        json!({"state":"complete","results":[expected("85",bytes),
            {"state":"unknown","attachment_id":"86"},{"state":"refused","attachment_id":"87","reason":"unavailable"}]})
    );
    let writes = vm.writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    assert_ne!(writes[0].0, writes[1].0);
}

#[tokio::test]
async fn preserves_image_bytes_regardless_of_metadata_animation_validity_or_claims() {
    use crate::media::fixture;

    let f = Fixture::new().await;
    let opaque = b"arbitrary bytes".as_slice();
    let dirty = fixture("png-dirty", &[]);
    let oriented = fixture("jpeg-orient", &[]);
    let animation = fixture("apng", &[]);
    let over_16mp = fixture("png-over-16mp", &[]);
    let malformed = b"\x89PNG\r\n\x1a\ninvalid";
    for (name, mime, http, bytes) in [
        ("photo.png", "image/png", "", dirty.as_slice()),
        ("photo.jpg", "image/jpeg", "", oriented.as_slice()),
        ("motion.png", "image/png", "", animation.as_slice()),
        ("big.png", "image/png", "", over_16mp.as_slice()),
        ("invalid.png", "image/png", "", malformed.as_slice()),
        ("document", "image/PNG;version=1", "", opaque),
        ("document.JFIF", "application/octet-stream", "", opaque),
        (
            "document",
            "application/octet-stream",
            "Content-Type: image/jpeg\r\n",
            opaque,
        ),
        (
            "document",
            "application/octet-stream",
            "",
            b"\xff\xd8invalid JPEG".as_slice(),
        ),
    ] {
        let vm = Vm::default();
        let mut raw = f.message();
        let file = descriptor(&f, "85", name, mime, bytes.len());
        raw["attachments"] = json!([file]);
        let mut steps = snapshot(&raw);
        let mut reply = cdn_reply(&file, 200, bytes.to_vec());
        reply.headers = http.to_owned();
        steps.push(reply);
        steps.extend(snapshot(&raw));
        let out = fetch(&f, &vm, Some("85"), steps).await;
        assert_eq!(out, expected("85", bytes));
        assert_eq!(
            *vm.writes.lock().unwrap(),
            [(out["vm_path"].as_str().unwrap().to_owned(), bytes.to_vec())]
        );
    }
}

#[tokio::test]
async fn queued_fetch_respects_the_deadline_before_reading_the_message() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    assert_eq!(f.discord.attachment_slots.available_permits(), 2);
    let _busy = f.discord.attachment_slots.acquire_many(2).await.unwrap();
    assert_eq!(
        invoke(
            &f,
            &vm,
            &args(Some("85")),
            vec![],
            Duration::from_millis(20)
        )
        .await,
        json!({"state":"refused","reason":"unavailable","attachment_id":"85"})
    );
    assert!(vm.writes.lock().unwrap().is_empty());
}

mod components;
