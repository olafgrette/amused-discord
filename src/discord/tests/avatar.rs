use super::*;
use crate::discord::attachment_fixture::png;
use crate::vm_source::{AttachmentUploadError, VmSource};
use base64::{Engine, engine::general_purpose::STANDARD};

const ID: &str = "6f74ea6f-6ec6-40d4-80a1-8d032df1a6c9";
const HASH: &str = "984f1a777b5bac600c63471d00ca46aa";
const PATCH: &str = "PATCH /users/@me";
const COMMAND: &str = "discord.set_avatar";

fn args_for(id: &str) -> Value {
    json!({"change_id":id,"source":{"vm_path":format!("workspace/amused-discord/outbox/avatar/{id}/face.png")}})
}

fn args() -> Value {
    args_for(ID)
}

fn current(id: &str) -> Step {
    http("GET /users/@me", 200, json!({"id":id,"bot":true}))
}

pub(super) fn verify_patch(bytes: &[u8]) {
    let payload: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        payload,
        json!({"avatar":format!("data:image/png;base64,{}",STANDARD.encode(png()))})
    );
}

struct Vm(Vec<u8>);

impl VmSource for Vm {
    fn read<'a>(
        &'a self,
        path: &'a str,
        _: Instant,
    ) -> amused_sdk::BoxFuture<'a, anyhow::Result<crate::vm_source::Download>> {
        assert_eq!(path, args()["source"]["vm_path"]);
        Box::pin(async { Ok(crate::vm_source::Download::fixture(self.0.clone())) })
    }

    fn write_attachment<'a>(
        &'a self,
        _: &'a str,
        _: &'a [u8],
        _: Instant,
    ) -> amused_sdk::BoxFuture<'a, std::result::Result<(), AttachmentUploadError>> {
        panic!("unexpected VM write")
    }
}

async fn call(peer: &Peer, journal: &Journal, vm: Option<&Vm>, input: &Value) -> Value {
    peer.discord
        .invoke_scoped(
            Some(journal),
            vm.map(|v| v as &dyn VmSource),
            COMMAND,
            input,
            Duration::from_secs(6),
        )
        .await
}

#[tokio::test]
async fn restricts_avatar_to_one_uuid_scoped_vm_file() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let peer = Peer::new(vec![]).await;
    let invalid = Failure::Invalid.response();
    for path in [
        "https://example.org/image.png".to_owned(),
        "/etc/passwd".to_owned(),
        format!("workspace/amused-discord/outbox/81/{ID}/face.png"),
        format!("workspace/amused-discord/outbox/avatar/{ID}/../secret"),
        format!("workspace/amused-discord/outbox/avatar/{ID}/nested/face.png"),
        format!("workspace/amused-discord/outbox/avatar/{ID}/"),
        "workspace/amused-discord/outbox/avatar/another/face.png".to_owned(),
    ] {
        let mut input = args();
        input["source"]["vm_path"] = path.into();
        assert_eq!(call(&peer, &journal, None, &input).await, invalid);
    }
    for (key, value) in [
        ("change_id", json!("bad")),
        ("source", Value::Null),
        ("channel_id", json!("81")),
        ("bot_id", json!("42")),
        ("token", json!("user-input")),
    ] {
        let mut input = args();
        input[key] = value;
        assert_eq!(call(&peer, &journal, None, &input).await, invalid);
    }
    let mut input = args();
    input["source"]["url"] = "invalid".into();
    assert_eq!(call(&peer, &journal, None, &input).await, invalid);
    assert_eq!(
        peer.call(COMMAND, args()).await,
        Failure::Unavailable.response()
    );
    peer.finish().await;
}

#[tokio::test]
async fn refuses_invalid_images_and_non_bot_credentials_before_patch() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let peer = Peer::new(vec![
        http("GET /users/@me", 200, json!({"id":"42","bot":false})),
        current("42"),
        current("42"),
        current("42"),
    ])
    .await;
    assert_eq!(
        call(&peer, &journal, None, &args()).await,
        Failure::Forbidden.response()
    );
    for bytes in [
        b"GIF89a".to_vec(),
        png()[..20].to_vec(),
        vec![0; crate::media::MAX_SOURCE_BYTES + 1],
    ] {
        assert_eq!(
            call(&peer, &journal, Some(&Vm(bytes)), &args()).await,
            Failure::Invalid.response()
        );
    }
    peer.finish().await;
}

#[tokio::test]
async fn concurrent_avatar_change_and_restart_replay_only_the_bound_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let peer = Peer::new(vec![
        current("42"),
        http(PATCH, 200, json!({
            "id":"42", "bot":true, "avatar":HASH, "email":"private", "token":"fixture-only-token"
        })),
        current("42"),
        current("42"),
        current("42"),
        current("43"),
    ]).await;
    let vm = Vm(png());
    let request = args();
    let expected = json!({"state":"updated","change_id":ID,"bot_id":"42","avatar_hash":HASH});
    let (a, b) = tokio::join!(
        call(&peer, &journal, Some(&vm), &request),
        call(&peer, &journal, Some(&vm), &request)
    );
    assert_eq!(a, expected);
    assert_eq!(b, expected);
    let journal = journal.reopen_for_test(&dir.path().join("state"));
    let mut retry = args();
    retry["change_id"] = ID.to_uppercase().into();
    assert_eq!(call(&peer, &journal, None, &retry).await, expected);
    retry["source"]["vm_path"] =
        format!("workspace/amused-discord/outbox/avatar/{ID}/second.png").into();
    assert_eq!(
        call(&peer, &journal, None, &retry).await,
        Failure::Invalid.response()
    );
    assert_eq!(
        call(&peer, &journal, None, &request).await,
        Failure::Invalid.response()
    );
    peer.finish().await;
}

#[tokio::test]
async fn uncertain_avatar_updates_survive_restart_without_reapplying() {
    for reply in [
        Reply::Disconnect,
        Reply::Http(503, json!({"secret":"fixture-only-token"})),
        Reply::Http(408, json!({})),
        Reply::Http(200, json!({"id":"43","bot":true,"avatar":HASH})),
        Reply::Http(
            200,
            json!({"id":"42","bot":true,"avatar":"fixture-only-token"}),
        ),
        Reply::Http(200, json!({"id":"42","bot":true,"avatar":null})),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        let peer = Peer::new(vec![
            current("42"),
            Step(PATCH.into(), reply),
            current("42"),
        ])
        .await;
        let expected = json!({"state":"unknown","change_id":ID});
        assert_eq!(
            call(&peer, &journal, Some(&Vm(png())), &args()).await,
            expected
        );
        let journal = journal.reopen_for_test(&dir.path().join("state"));
        assert_eq!(call(&peer, &journal, None, &args()).await, expected);
        peer.finish().await;
    }
}

#[tokio::test]
async fn definitive_avatar_refusals_are_durable_and_respect_global_limits() {
    for (status, reason) in [
        (400, "invalid"),
        (403, "forbidden"),
        (413, "invalid"),
        (429, "rate_limited"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let journal = Journal::open(&dir.path().join("state")).unwrap();
        let peer = Peer::new(vec![
            current("42"),
            http(
                PATCH,
                status,
                json!({"global":true,"retry_after":60,"error":"fixture-only-token"}),
            ),
        ])
        .await;
        let expected = json!({"state":"refused","reason":reason});
        assert_eq!(
            call(&peer, &journal, Some(&Vm(png())), &args()).await,
            expected
        );
        assert_eq!(peer.discord.global_limit_clear(), status != 429);
        peer.finish().await;
        let fresh = Peer::new(vec![current("42")]).await;
        assert_eq!(call(&fresh, &journal, None, &args()).await, expected);
        fresh.finish().await;
    }
}

#[tokio::test]
async fn failed_identity_recheck_cannot_turn_an_uncertain_write_into_a_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let peer = Peer::new(vec![
        current("42"),
        Step(PATCH.into(), Reply::Disconnect),
        http("GET /users/@me", 503, json!({})),
        current("42"),
    ])
    .await;
    let expected = json!({"state":"unknown","change_id":ID});
    assert_eq!(
        call(&peer, &journal, Some(&Vm(png())), &args()).await,
        expected
    );
    assert_eq!(call(&peer, &journal, None, &args()).await, expected);
    assert_eq!(call(&peer, &journal, None, &args()).await, expected);
    peer.finish().await;
}

#[tokio::test]
async fn avatar_retry_after_applies_to_other_uuids_but_not_typing() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(&dir.path().join("state")).unwrap();
    let peer = Peer::new(vec![
        current("42"),
        http(PATCH, 429, json!({"global":false,"retry_after":60})),
        current("42"),
        current("42"),
    ])
    .await;
    let limited = json!({"state":"refused","reason":"rate_limited"});
    assert_eq!(
        call(&peer, &journal, Some(&Vm(png())), &args()).await,
        limited
    );
    let second = args_for("eab4b33f-4bc3-4634-8196-5894bdc552f2");
    assert_eq!(call(&peer, &journal, None, &second).await, limited);
    assert!(
        peer.discord
            .typing_allowed(peer.discord.route("81").unwrap())
    );
    assert_eq!(call(&peer, &journal, None, &args()).await, limited);
    peer.finish().await;
}
