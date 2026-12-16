//! A nonce alone never confirms a send. The raw uploads must match it.
use super::*;

#[tokio::test]
async fn verified_upload_replaces_a_conflicting_passive_attachment() {
    for rest in [true, false] {
        let f = Fixture::new().await;
        f.two_speakers();
        let args = json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],
            "send_id":SEND,"source":{"vm_path":ROOM_IMAGE}});
        let vm = RoomVm::new(ROOM_IMAGE);
        let mut verified = own("111", SEND, "", None);
        verified["attachments"] = json!([upload("211")]);
        let mut passive = verified.clone();
        passive["attachments"] = json!([{"id":"210","filename":"notes.txt","size":1}]);
        if rest {
            passive.as_object_mut().unwrap().remove("nonce");
            f.responses([Some((200, verified))]);
            let (started, release) = f.gate("/channels/81/messages");
            let (receipt, ()) = tokio::join!(f.send_with(&vm, &args), async {
                started.await.unwrap();
                f.echo(passive).await;
                release.send(()).unwrap();
            });
            assert_eq!(receipt["attachments"][0]["id"], "211", "{receipt}");
        } else {
            f.responses([None]);
            assert_eq!(f.send_with(&vm, &args).await["state"], "unknown");
            f.echo(passive).await;
            assert_eq!(f.send_with(&vm, &args).await["state"], "unknown");
            f.echo(verified).await;
        }
        for source in [PARENT, SECOND] {
            let recovery = f.lookup(source).await;
            let entries = recovery["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0]["send_id"], SEND);
            assert_eq!(entries[0]["attachments"][0]["id"], "211", "{recovery}");
            assert_eq!(entries[0]["attachments"][0]["filename"], "image.png");
        }
        let replay = f.send_with(&vm, &args).await;
        assert_eq!(replay["attachments"][0]["id"], "211");
        assert_eq!(*vm.reads.lock().unwrap(), 1);
    }
}

async fn scratchpad(f: &Fixture, source: &str) -> Value {
    let args = json!({"channel_id":"81","reply_to":source,"send_id":SEND,"note_id":FOLLOW_UP,
        "action":"add","kind":"note","text":"grounding check"});
    f.discord
        .invoke_with_journal(
            Some(&f.journal),
            "discord.scratchpad",
            &args,
            Duration::from_secs(4),
        )
        .await
}

#[tokio::test]
async fn an_uploaded_echo_cannot_confirm_a_text_reply_or_grant_a_note() {
    for caption in ["withheld", "visible caption"] {
        let f = Fixture::new().await;
        f.two_speakers();
        let mut args = room(SEND, &[PARENT, SECOND]);
        args["reply_to"] = SECOND.into();
        f.responses([None]);
        assert_eq!(f.call(&args).await, json!({"state":"unknown"}));
        let mut wrong = own("110", SEND, caption, Some(SECOND));
        wrong["attachments"] = json!([upload("200")]);
        f.echo(wrong).await;
        assert_eq!(f.call(&args).await, json!({"state":"unknown"}), "{caption}");
        assert_eq!(scratchpad(&f, PARENT).await["state"], "refused");
        for source in [PARENT, SECOND] {
            let rows = f.lookup(source).await["entries"].clone();
            // The echo can stay a passive receipt, but never this attempt's.
            assert!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .all(|row| row.get("attachment_sha256").is_none()
                        && (row["send_id"] != SEND || row["state"] == "unknown")),
                "{rows}"
            );
        }
        // The genuine text-only echo still confirms the same attempt.
        f.echo(own("111", SEND, caption, Some(SECOND))).await;
        let receipt = f.call(&args).await;
        assert_eq!(receipt["state"], "posted", "{receipt}");
        assert_eq!(receipt["message_id"], "111");
    }
}

#[tokio::test]
async fn a_room_image_is_confirmed_only_by_its_own_upload() {
    let mut notes = json!({"id":"210","filename":"notes.txt","size":1,"content_type":"text/plain"});
    let mut resized = upload("211");
    resized["width"] = 2.into();
    for (caption, file, posted) in [
        ("", notes.take(), false),
        (
            "withheld",
            json!({"id":"210","filename":"notes.txt","size":1}),
            false,
        ),
        ("withheld", resized, false),
        ("", upload("212"), true),
        ("withheld", upload("213"), true),
    ] {
        let f = Fixture::new().await;
        f.two_speakers();
        f.responses([None]);
        let image = json!({"channel_id":"81","context_message_ids":[PARENT,SECOND],
            "send_id":SEND,"source":{"vm_path":ROOM_IMAGE}});
        let vm = RoomVm::new(ROOM_IMAGE);
        assert_eq!(f.send_with(&vm, &image).await, json!({"state":"unknown"}));
        let mut echo = own("111", SEND, caption, None);
        echo["attachments"] = json!([file]);
        f.echo(echo).await;
        for source in [PARENT, SECOND] {
            let rows = f.lookup(source).await["entries"].clone();
            let row = rows
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["send_id"] == SEND)
                .unwrap();
            assert_eq!(row["state"] == "posted", posted, "{file} {row}");
            assert_eq!(row.get("message_id").is_some(), posted, "{row}");
            if caption == "withheld" {
                assert!(row.get("attachments").is_none(), "{row}");
            }
        }
        let replay = f.send_with(&vm, &image).await;
        assert_eq!(replay["state"] == "posted", posted, "{file} {replay}");
        assert_eq!(*vm.reads.lock().unwrap(), 1);
        if posted {
            assert_eq!(scratchpad(&f, PARENT).await["state"], "added");
        }
    }
}
