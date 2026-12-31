use super::*;
use crate::uploads::component_uploads;

fn media(file: &Value) -> Value {
    json!({"attachment_id":file["id"], "url":file["url"], "content_type":file["content_type"]})
}

#[tokio::test]
async fn refreshes_a_component_only_gif_and_writes_its_exact_original() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    // A 1x1 GIF89a with a comment extension.
    let gif = b"GIF89a\x01\0\x01\0\x80\0\0\0\0\0\xff\xff\xff!\xfe\x07comment\0,\0\0\0\0\x01\0\x01\0\0\x02\x02D\x01\0;";
    let file = descriptor(&f, "96", "my%20image.gif", "image/gif", gif.len());
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":17,"components":[
        {"type":9,"components":[{"type":10,"content":"thumbnail"}],
         "accessory":{"type":11,"media":media(&file)}}]}]);
    let mut fresh = raw.clone();
    let mut rotated = file.clone();
    rotated["url"] = file["url"]
        .as_str()
        .unwrap()
        .replace("signed-secret", "new")
        .into();
    fresh["components"][0]["components"][0]["accessory"]["media"]["url"] = rotated["url"].clone();
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&file, 403, Vec::new()));
    steps.extend(snapshot(&fresh));
    steps.push(cdn_reply(&rotated, 200, gif.to_vec()));
    steps.extend(snapshot(&fresh));
    assert_eq!(fetch(&f, &vm, Some("96"), steps).await, expected("96", gif));
    assert_eq!(vm.writes.lock().unwrap()[0].1, gif);
}

#[tokio::test]
async fn preserves_outer_then_component_order_and_fetches_each_unique_id_once() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let a = descriptor(&f, "90", "outer.bin", "application/octet-stream", 1);
    let b = descriptor(&f, "89", "notes.txt", "text/plain", 2);
    let c = descriptor(&f, "88", "movie.mp4", "video/mp4", 3);
    let mut video = media(&c);
    video["width"] = 1280.into();
    video["height"] = 720.into();
    let mut raw = f.message();
    raw["attachments"] = json!([a]);
    raw["components"] = json!([{"type":17,"components":[
        {"type":13,"name":"notes.txt","size":2,"file":media(&b)},
        {"type":12,"items":[{"media":video},{"media":media(&a)},{"media":media(&b)}]},
        {"type":11,"media":{"url":"attachment://outer.bin"}}
    ]}]);
    let found = component_uploads(&raw, Some("80"));
    assert_eq!(found[0], b);
    assert_eq!(
        found[1],
        json!({"id":"88","filename":"movie.mp4","content_type":"video/mp4",
        "width":1280,"height":720,"url":c["url"]})
    );
    let mut steps = Vec::new();
    for (file, bytes) in [(&a, &b"A"[..]), (&b, &b"BB"[..]), (&c, &b"CCC"[..])] {
        steps.extend(snapshot(&raw));
        steps.push(cdn_reply(file, 200, bytes.to_vec()));
        steps.extend(snapshot(&raw));
    }
    assert_eq!(
        fetch(&f, &vm, None, steps).await,
        json!({"state":"complete","results":[expected("90", b"A"), expected("89", b"BB"), expected("88", b"CCC")]})
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn rejects_missing_changed_or_revoked_component_authority_before_vm_write() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let file = descriptor(&f, "85", "original.bin", "application/octet-stream", 3);
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":13,"name":"original.bin","file":media(&file)}]);
    let mut moved = raw.clone();
    moved["components"][0]["file"]["url"] =
        format!("{}/attachments/99/85/original.bin", f.discord.cdn_origin).into();
    let mut renamed = raw.clone();
    renamed["components"][0] = json!({"type":13,"file":media(&descriptor(&f,"85","different.bin","application/octet-stream",3))});
    let mut gone = raw.clone();
    gone["components"] = json!([]);
    gone["referenced_message"] = raw.clone();
    let mut invalid_outer = raw.clone();
    invalid_outer["attachments"] = json!([{"id":"85","filename":"original.bin","content_type":"application/octet-stream","url":file["url"]}]);
    for (recheck, reason) in [
        (snapshot(&moved), "unavailable"),
        (snapshot(&renamed), "unavailable"),
        (snapshot(&gone), "unavailable"),
        (snapshot(&invalid_outer), "unavailable"),
        (scope(GRANT & !(1 << 16)), "forbidden"),
    ] {
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(&file, 200, b"abc".to_vec()));
        steps.extend(recheck);
        assert_eq!(
            fetch(&f, &vm, Some("85"), steps).await,
            json!({"state":"refused","attachment_id":"85","reason":reason})
        );
    }
    for size in [None, Some(json!(null)), Some(json!(-1)), Some(json!("3"))] {
        if let Some(size) = size {
            invalid_outer["attachments"][0]["size"] = size;
        }
        assert_eq!(
            fetch(&f, &vm, Some("85"), snapshot(&invalid_outer)).await,
            json!({"state":"refused","attachment_id":"85","reason":"download_failed"})
        );
    }
    assert!(vm.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_unsupported_or_conflicting_sources_without_a_cdn_request() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let file = descriptor(&f, "85", "a.pdf", "application/pdf", 3);
    let url = file["url"].as_str().unwrap();
    let valid = json!({"type":13,"file":media(&file)});
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["referenced_message"] = json!({"components":[valid]});
    raw["type"] = 19.into();
    raw["components"] = json!([
        {"type":13,"file":{"url":url}}, {"type":13,"file":{"url":"attachment://a.pdf","attachment_id":"85"}},
        {"type":13,"file":{"url":"https://example.invalid/a.pdf","proxy_url":url,"attachment_id":"85"}},
        {"type":12,"items":[{"media":{"url":url, "attachment_id":"86"}},
                             {"media":{"url":url.replace("/81/","/87/"),"attachment_id":"85"}}]},
        {"type":13,"name":"other.pdf","file":media(&file)},
        {"type":13,"file":{"url":url.replace("a.pdf","x%2fa.pdf"),"attachment_id":"85"}},
        {"type":2,"components":[valid],"accessory":valid}, {"type":9,"components":[valid],"accessory":valid},
        {"type":99,"file":media(&file)}, {"type":12,"items":[{"proxy_url":url,"attachment_id":"85"}]}
    ]);
    raw["embeds"] = json!([{"image":media(&file),"components":[valid]}]);
    let mut conflicting = raw.clone();
    conflicting["components"] = json!([valid,{"type":13,"file":media(&descriptor(&f,"85","other.pdf","application/pdf",3))},valid]);
    let mut inherited = raw.clone();
    inherited["components"] = json!([valid]);
    for (key, value) in [
        ("flags", json!(2)),
        ("message_reference", json!({"type":1})),
        ("message_reference", json!({"channel_id":"99"})),
        ("referenced_message", json!({"guild_id":"99"})),
        (
            "message_snapshots",
            json!([{"message":{"components":[valid]}}]),
        ),
    ] {
        let mut row = inherited.clone();
        row[key] = value;
        assert!(component_uploads(&row, Some("80")).is_empty());
    }
    for row in [&raw, &conflicting] {
        assert_eq!(
            fetch(&f, &vm, None, snapshot(row)).await,
            json!({"state":"complete","results":[]})
        );
    }
    raw["components"] = (1..=MAX_ATTACHMENTS + 1)
        .map(|id| {
            let file = descriptor(&f, &id.to_string(), "file", "application/octet-stream", 3);
            json!({"type":13, "file":media(&file)})
        })
        .collect();
    assert_eq!(
        fetch(&f, &vm, None, snapshot(&raw)).await,
        Failure::Unavailable.response()
    );
    assert!(vm.writes.lock().unwrap().is_empty());
}

// Exercise an unknown-size component through the same per-file admission and VM write
// path, with a small configurable batch budget and a CDN independent of REST.
async fn stream_component(
    responses: &[(Option<usize>, &[u8])],
    mut budget: usize,
) -> (Value, usize) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let mut f = Fixture::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    f.discord.cdn_origin = format!("http://{}", listener.local_addr().unwrap());
    let vm = Vm::default();
    let file = descriptor(&f, "85", "data.bin", "application/octet-stream", 0);
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":12,"items":[{"media":media(&file)}]}]);
    let fetch = Fetch {
        discord: &f.discord,
        journal: None,
        route: f.discord.route("81").unwrap(),
        message: "82",
        deadline: Instant::now() + Duration::from_secs(4),
    };
    let serve = async {
        for &(declared, bytes) in responses {
            let mut conn = BufReader::new(listener.accept().await.unwrap().0);
            let mut line = String::new();
            conn.read_line(&mut line).await.unwrap();
            assert_eq!(
                line,
                "GET /attachments/81/85/data.bin?hm=signed-secret HTTP/1.1\r\n"
            );
            loop {
                line.clear();
                assert!(conn.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                assert!(!line.to_ascii_lowercase().starts_with("authorization:"));
            }
            let length = declared
                .map(|n| format!("Content-Length: {n}\r\n"))
                .unwrap_or_default();
            let header = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n{length}\r\n");
            conn.get_mut().write_all(header.as_bytes()).await.unwrap();
            conn.get_mut().write_all(bytes).await.unwrap();
            if declared.is_some_and(|n| !bytes.is_empty() && n > bytes.len()) {
                // Deliver the partial chunk before the body terminates with an error.
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
    };
    let mut checks = snapshot(&raw);
    checks.extend(snapshot(&raw));
    let (result, (), ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            fetch.one(&vm, "85", None, &mut budget),
            f.serve(checks),
            serve
        )
    })
    .await
    .unwrap();
    assert_eq!(
        vm.writes.lock().unwrap().len(),
        usize::from(result["state"] == "fetched")
    );
    (result, budget)
}

#[tokio::test]
async fn unknown_length_streams_enforce_both_limits_and_charge_failed_attempts() {
    let (result, remaining) = stream_component(&[(None, b"abcdef")], 6).await;
    assert_eq!(result, expected("85", b"abcdef"));
    assert_eq!(remaining, 0);

    let limit = json!({"state":"refused","attachment_id":"85","reason":"batch_limit"});
    assert_eq!(
        stream_component(&[(None, b"abcdef")], 5).await,
        (limit.clone(), 0)
    );
    assert_eq!(
        stream_component(&[(Some(6), b"")], 5).await,
        (limit.clone(), 5)
    );
    assert_eq!(
        stream_component(&[(Some(6), b"abc"), (Some(6), b"")], 8).await,
        (limit, 5)
    );

    let large = json!({"state":"refused","attachment_id":"85","reason":"too_large"});
    assert_eq!(
        stream_component(&[(Some(MAX_SOURCE_BYTES + 1), b"")], BATCH_BYTES).await,
        (large.clone(), BATCH_BYTES)
    );
    let payload = vec![0; MAX_SOURCE_BYTES + 1];
    assert_eq!(
        stream_component(&[(None, &payload)], BATCH_BYTES).await,
        (large, BATCH_BYTES - payload.len())
    );
}

#[tokio::test]
async fn verifies_the_configured_cdn_and_the_file_component_size() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let file = descriptor(&f, "85", "data.bin", "application/octet-stream", 3);
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":13,"size":3,"file":media(&file)}]);
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&file, 200, b"long".to_vec()));
    steps.extend(snapshot(&raw));
    let failed = json!({"state":"refused","reason":"download_failed","attachment_id":"85"});
    assert_eq!(fetch(&f, &vm, Some("85"), steps).await, failed);

    let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    raw["components"][0]["file"]["url"] = format!(
        "http://{}/attachments/81/85/data.bin",
        other.local_addr().unwrap()
    )
    .into();
    assert_eq!(fetch(&f, &vm, Some("85"), snapshot(&raw)).await, failed);
    assert!(vm.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_the_first_forty_layout_slots_can_authorize_uploads() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let thumbnail = descriptor(&f, "85", "visible.gif", "image/gif", 3);
    let hidden = descriptor(&f, "86", "hidden.bin", "application/octet-stream", 3);
    // Each row uses six slots, including the invalid File in its first child slot.
    let row = json!({"type":1,"components":[{"type":13,"file":media(&hidden)},
        {"type":2},{"type":2},{"type":2},{"type":2}]});
    let mut components = vec![row; 6];
    components.push(json!({"type":17,"components":[
        {"type":9,"components":[{"type":10}],"accessory":{"type":11,"media":media(&thumbnail)}},
        {"type":13,"file":media(&hidden)}
    ]}));
    let mut raw = f.message();
    raw["attachments"] = json!([]);
    raw["components"] = json!(components);
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&thumbnail, 200, b"GIF".to_vec()));
    steps.extend(snapshot(&raw));
    assert_eq!(
        fetch(&f, &vm, None, steps).await,
        json!({"state":"complete","results":[expected("85", b"GIF")]})
    );
}

#[tokio::test]
async fn one_authorized_refresh_prefers_a_distinct_current_signature() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let old = descriptor(&f, "95", "data.txt", "text/plain", 3);
    let mut fresh = old.clone();
    fresh["url"] = old["url"]
        .as_str()
        .unwrap()
        .replace("signed-secret", "current")
        .into();
    let old_item = json!({"media":media(&old)});
    let new_item = json!({"media":media(&fresh)});
    let mut raw = f.message();
    raw["components"] = json!([{"type":12, "items":[old_item, old_item, new_item]}]);
    for outer in [json!([]), json!([old])] {
        raw["attachments"] = outer;
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(&old, 403, vec![]));
        steps.extend(snapshot(&raw));
        steps.push(cdn_reply(&fresh, 200, b"abc".to_vec()));
        steps.extend(snapshot(&raw));
        assert_eq!(
            fetch(&f, &vm, Some("95"), steps).await,
            expected("95", b"abc")
        );

        // The newer signature was visible initially but disappeared on the recheck.
        let mut revoked = raw.clone();
        revoked["components"][0]["items"] = json!([old_item]);
        let mut steps = snapshot(&raw);
        steps.push(cdn_reply(&old, 403, vec![]));
        steps.extend(snapshot(&revoked));
        steps.push(cdn_reply(&old, 403, vec![]));
        steps.extend(snapshot(&revoked));
        assert_eq!(
            fetch(&f, &vm, Some("95"), steps).await,
            json!({"state":"refused","attachment_id":"95","reason":"download_failed"})
        );
    }
    raw["attachments"] = json!([]);
    raw["components"][0]["items"] = json!([new_item, old_item]);
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&fresh, 200, b"abc".to_vec()));
    steps.extend(snapshot(&raw));
    assert_eq!(
        fetch(&f, &vm, Some("95"), steps).await,
        expected("95", b"abc")
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 3);

    // A new signature on a contradictory identity is never an alternate source.
    raw["components"][0]["items"] = json!([old_item]);
    let mut conflict = raw.clone();
    let mut different = new_item.clone();
    different["media"]["content_type"] = "image/png".into();
    conflict["components"][0]["items"] = json!([old_item, different]);
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&old, 403, vec![]));
    steps.extend(snapshot(&conflict));
    assert_eq!(
        fetch(&f, &vm, Some("95"), steps).await,
        json!({"state":"refused","attachment_id":"95","reason":"unavailable"})
    );
    assert_eq!(vm.writes.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn animation_evidence_requires_compatible_verified_components_and_a_unique_outer_file() {
    let f = Fixture::new().await;
    let file = descriptor(&f, "95", "motion.gif", "image/gif", 3);
    let mut animated = media(&file);
    animated["flags"] = 3.into(); // IS_ANIMATED plus an unrelated component bit
    let mut still = media(&file);
    still["flags"] = 0.into();
    let mut raw = f.message();
    for outer in [json!([]), json!([file])] {
        raw["attachments"] = outer;
        raw["components"] = json!([{"type":12,"items":[{"media":still},{"media":still}]}]);
        let revision = crate::intake::author_revision(&raw, None);
        for items in [
            json!([{"media":animated},{"media":still}]),
            json!([{"media":still},{"media":animated}]),
        ] {
            raw["components"] = json!([{"type":12,"items":items}]);
            let files = verified_component_uploads(&raw, "80", None);
            assert_eq!(files.len(), 1);
            assert_eq!(files[0]["flags"], 1 << 5);
            assert_eq!(crate::intake::author_revision(&raw, None), revision);
        }
    }
    // A conflicting component cannot displace the outer record or annotate it.
    raw["components"][0]["items"][0]["media"]["size"] = 30.into();
    assert!(verified_component_uploads(&raw, "80", None).is_empty());
    raw["components"][0]["items"][0]["media"]["size"] = 3.into();
    raw["attachments"] = json!([file, file]);
    assert!(verified_component_uploads(&raw, "80", None).is_empty());
    let vm = Vm::default();
    assert_eq!(
        fetch(&f, &vm, Some("95"), snapshot(&raw)).await,
        json!({"state":"refused","attachment_id":"95","reason":"unavailable"})
    );
    assert!(vm.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn context_menu_responses_fetch_only_their_own_uploads_under_a_local_default_reference() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let own = descriptor(&f, "95", "own.txt", "text/plain", 3);
    let other = descriptor(&f, "96", "parent.txt", "text/plain", 1);
    let mut raw = f.message();
    raw["type"] = 23.into();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":13,"file":media(&own)}]);
    raw["message_reference"] = json!({"channel_id":"81","message_id":"84","type":0});
    raw["referenced_message"] = json!({"id":"84","channel_id":"81","attachments":[other],
        "components":[{"type":13,"file":media(&other)}]});
    let mut steps = snapshot(&raw);
    steps.push(cdn_reply(&own, 200, b"abc".to_vec()));
    steps.extend(snapshot(&raw));
    assert_eq!(
        fetch(&f, &vm, None, steps).await,
        json!({"state":"complete","results":[expected("95", b"abc")]})
    );

    let omitted_type = json!({"channel_id":"81","message_id":"84"});
    raw["message_reference"] = omitted_type;
    assert_eq!(component_uploads(&raw, Some("80"))[0]["id"], "95");
    for (key, value) in [
        (
            "message_reference",
            json!({"channel_id":"81","message_id":"84","type":1}),
        ),
        (
            "message_reference",
            json!({"channel_id":"99","message_id":"84"}),
        ),
        ("message_reference", json!({"message_id":"84"})),
        ("referenced_message", json!({"channel_id":"81","id":"999"})),
        (
            "message_snapshots",
            json!([{"message":{"components":raw["components"]}}]),
        ),
        ("flags", json!(2)),
    ] {
        let mut inherited = raw.clone();
        inherited[key] = value;
        assert!(component_uploads(&inherited, Some("80")).is_empty());
    }
    assert_eq!(vm.writes.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn rest_component_fetch_checks_reference_guilds_against_the_route() {
    let f = Fixture::new().await;
    let vm = Vm::default();
    let file = descriptor(&f, "95", "own.txt", "text/plain", 3);
    let mut raw = f.message();
    raw.as_object_mut().unwrap().remove("guild_id");
    raw["type"] = 19.into();
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":13,"file":media(&file)}]);
    raw["message_reference"] = json!({"channel_id":"81","message_id":"84"});
    raw["referenced_message"] = json!({"channel_id":"81","id":"84"});
    assert_eq!(component_uploads(&raw, None).len(), 1);

    for source in ["message_reference", "referenced_message"] {
        let mut local = raw.clone();
        local[source]["guild_id"] = "80".into();
        assert!(component_uploads(&local, None).is_empty());
        let mut steps = snapshot(&local);
        steps.push(cdn_reply(&file, 200, b"abc".to_vec()));
        steps.extend(snapshot(&local));
        assert_eq!(
            fetch(&f, &vm, Some("95"), steps).await,
            expected("95", b"abc")
        );

        let mut foreign = local.clone();
        foreign[source]["guild_id"] = "99".into();
        let refused = json!({"state":"refused","attachment_id":"95","reason":"unavailable"});
        assert_eq!(
            fetch(&f, &vm, Some("95"), snapshot(&foreign)).await,
            refused
        );

        // A conflicting guild on the final REST read must also discard staged bytes.
        let mut steps = snapshot(&local);
        steps.push(cdn_reply(&file, 200, b"abc".to_vec()));
        steps.extend(snapshot(&foreign));
        assert_eq!(fetch(&f, &vm, Some("95"), steps).await, refused);
    }
    assert_eq!(vm.writes.lock().unwrap().len(), 2);
}
