use super::{ROW_LIMIT, ascii_json_len, config, message, view};
use serde_json::{Value, json};

#[test]
fn repeated_upload_has_one_inventory_row_and_joins_by_scoped_identity_or_unique_name() {
    let mut raw = message();
    let url = "https://cdn.discordapp.com/attachments/8100/8500/motion%20clip.gif";
    let file = json!({"id":"8500","filename":"motion clip.gif","flags":32,
        "content_type":"image/gif","url":format!("{url}?hm=old")});
    raw["attachments"] = json!([file]);
    raw["embeds"] = json!([{"type":"image","image":{"url":format!("{url}?hm=current"),"width":120},
        "thumbnail":{"url":"attachment://motion clip.gif","height":80},
        "proxy_url":"hidden"}]);
    raw["components"] = json!([{"type":12,"items":[{"media":{"attachment_id":"8500"}}]}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["attachments"],
        json!([{"id":"8500","filename":"motion clip.gif","content_type":"image/gif","fetch_via":"discord.fetch_attachment"}])
    );
    assert_eq!(
        out["embeds"],
        json!([{"type":"image",
        "image":{"source":"upload","attachment_id":"8500","presentation":"animation","width":120},
        "thumbnail":{"source":"upload","attachment_id":"8500","presentation":"animation","height":80}}])
    );
    assert_eq!(
        out["components"][0]["items"][0]["media"]["presentation"],
        "animation"
    );
}

#[test]
fn duplicate_outer_ids_are_unavailable_by_id_name_and_cdn_url() {
    let mut raw = message();
    let cfg = config();
    let cdn = "https://cdn.discordapp.com/attachments/8100/8500/a.gif";
    let first = json!({"id":"8500","filename":"a.gif","url":cdn});
    let before = json!({"id":"8555","filename":"first.txt"});
    let after = json!({"id":"8501","filename":"shared.gif"});
    let extra = json!({"attachment_id":"8502","url":"https://cdn.discordapp.com/attachments/8100/8502/last.gif"});
    for second in [json!({"id":"8500","filename":"shared.gif"}), first.clone()] {
        raw["attachments"] = json!([before, first, after, second]);
        raw["embeds"] = json!([{"type":"image","image":{"url":cdn},"thumbnail":{"url":"attachment://a.gif"}},
            {"type":"image","image":{"url":"attachment://shared.gif"}},
            {"type":"image","image":{"url":"https://example.test/attachments/8100/8500/a.gif"}}]);
        raw["components"] = json!([{"type":12,"items":[{"media":{"attachment_id":"8500","url":cdn}},{"media":extra}]}]);
        let out = view(&raw, &cfg).unwrap();
        let unavailable = json!({"source":"unavailable","presentation":"image"});
        assert_eq!(out["embeds"][0]["image"], unavailable);
        assert_eq!(out["embeds"][0]["thumbnail"], unavailable);
        if second["filename"] == "shared.gif" {
            // A valid row sharing a rejected alias cannot disambiguate that name.
            assert_eq!(out["embeds"][1]["image"], unavailable);
        } else {
            assert_eq!(out["embeds"][1]["image"]["attachment_id"], "8501");
        }
        assert_eq!(out["embeds"][2]["image"]["source"], "external");
        assert_eq!(
            out["components"][0]["items"][0]["media"],
            json!({"source":"unavailable"})
        );
        assert_eq!(
            out["components"][0]["items"][1]["media"]["attachment_id"],
            "8502"
        );
        assert_eq!(
            out["attachments"],
            json!([{"id":"8555","filename":"first.txt","fetch_via":"discord.fetch_attachment"},
                   {"id":"8501","filename":"shared.gif","fetch_via":"discord.fetch_attachment"},
                   {"id":"8502","filename":"last.gif","fetch_via":"discord.fetch_attachment"}])
        );
    }
}

#[test]
fn repeated_gallery_references_share_verified_animation_evidence() {
    let cfg = config();
    let mut raw = message();
    let url = "https://cdn.discordapp.com/attachments/8100/8500/motion.gif";
    let media = json!({"attachment_id":"8500","url":url,"content_type":"image/gif"});
    let mut animated = media.clone();
    animated["flags"] = 1.into();
    let outer = json!({"id":"8500","url":url,"filename":"motion.gif","content_type":"image/gif",
        "description":"Outer description","size":21});
    for attachments in [json!([]), json!([outer])] {
        raw["attachments"] = attachments.clone();
        for refs in [[&media, &animated], [&animated, &media]] {
            raw["components"] = json!([{"type":12,"items":[{"media":refs[0]},{"media":refs[1]}]}]);
            raw["embeds"] = json!([{"type":"image","image":{"url":"attachment://motion.gif"}}]);
            let out = view(&raw, &cfg).unwrap();
            let descriptor =
                json!({"source":"upload","attachment_id":"8500","presentation":"animation"});
            assert_eq!(out["embeds"][0]["image"], descriptor);
            assert_eq!(
                out["components"][0]["items"],
                json!([{"media":descriptor},{"media":descriptor}])
            );
            assert_eq!(out["attachments"].as_array().unwrap().len(), 1);
            if attachments[0].is_object() {
                assert_eq!(out["attachments"][0]["description"], "Outer description");
                assert_eq!(out["attachments"][0]["size"], 21);
            }
        }
    }
    raw["attachments"] = json!([outer]);
    animated["url"] = "https://cdn.discordapp.com/attachments/8100/8500/different.gif".into();
    raw["components"] = json!([{"type":12,"items":[{"media":animated}]}]);
    let out = view(&raw, &cfg).unwrap();
    assert_eq!(out["embeds"][0]["image"]["presentation"], "image");
}

#[test]
fn verified_embeds_and_gallery_references_share_motion_in_either_order() {
    let cfg = config();
    let url = "https://cdn.discordapp.com/attachments/8100/8500/motion.gif";
    let name = "attachment://motion.gif";
    let mut raw = message();
    raw["attachments"] = json!([{"id":"8500","url":url,"filename":"motion.gif"}]);
    for (flagged, flags, gallery_url) in [
        ("/embeds/0/image", 32, name),
        ("/embeds/1/image", 32, url),
        ("/components/0/items/0/media", 1, name),
        ("/components/0/items/1/media", 1, url),
    ] {
        raw["embeds"] = json!([
            {"type":"image","image":{"url":url}}, {"type":"image","image":{"url":url}},
            {"type":"video","thumbnail":{"url":name},"video":{"url":name}}
        ]);
        raw["components"] = json!([
            {"type":12,"items":[{"media":{"url":gallery_url}}, {"media":{"url":gallery_url,"content_type":"image/gif"}}]},
            {"type":13,"file":{"url":name}}, {"type":9,"accessory":{"type":11,"media":{"url":name}}}
        ]);
        raw.pointer_mut(flagged).unwrap()["flags"] = flags.into();
        let out = view(&raw, &cfg).unwrap();
        for (pointer, presentation) in [
            ("/embeds/0/image", "animation"),
            ("/embeds/1/image", "animation"),
            ("/components/0/items/0/media", "animation"),
            ("/components/0/items/1/media", "animation"),
            ("/components/2/accessory/media", "animation"),
            ("/embeds/2/thumbnail", "poster"),
            ("/embeds/2/video", "video"),
            ("/components/1/file", "file"),
        ] {
            assert_eq!(
                out.pointer(pointer),
                Some(
                    &json!({"source":"upload","attachment_id":"8500","presentation":presentation})
                ),
                "{flagged} => {pointer}"
            );
        }
    }
}

#[test]
fn motion_evidence_stays_with_its_verified_upload() {
    let mut raw = message();
    let local = "https://cdn.discordapp.com/attachments/8100/8500/same.gif";
    let other = "https://cdn.discordapp.com/attachments/8100/8501/same.gif";
    let foreign = "https://cdn.discordapp.com/attachments/8101/8500/same.gif";
    raw["attachments"] = json!([
        {"id":"8500","filename":"same.gif","url":local}, {"id":"8501","filename":"same.gif","url":other}
    ]);
    raw["embeds"] = json!([
        {"type":"image","image":{"url":local}},
        {"type":"image","image":{"url":other,"flags":32}},
        {"type":"image","image":{"url":foreign,"flags":32}},
        {"type":"image","image":{"url":"https://example.test/same.gif","attachment_id":"8500","flags":32}}
    ]);
    raw["components"] =
        json!([{"type":12,"items":[{"media":{"url":"attachment://same.gif","flags":1}}]}]);
    raw["message_snapshots"] =
        json!([{"message":{"embeds":[{"type":"image","image":{"url":local,"flags":32}}]}}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["embeds"][0]["image"],
        json!({"source":"upload","attachment_id":"8500","presentation":"image"})
    );
    assert_eq!(
        out["embeds"][1]["image"],
        json!({"source":"upload","attachment_id":"8501","presentation":"animation"})
    );
    assert_eq!(out["embeds"][2]["image"]["source"], "unavailable");
    assert_eq!(out["embeds"][3]["image"]["source"], "external");
    assert_eq!(
        out["components"][0]["items"][0]["media"]["source"],
        "unavailable"
    );
}

#[test]
fn gif_picker_exposes_video_backed_animation_and_only_a_poster_thumbnail() {
    let mut raw = message();
    raw["content"] = "https://example.test/share/23".into();
    raw["embeds"] = json!([{"type":"gifv","title":"third-party text","description":"third-party text",
        "thumbnail":{"url":"https://img.example.test/p","flags":32,"width":80,"height":40,"description":"third-party text"},
        "video":{"url":"https://img.example.test/v","proxy_url":"private","width":240,"height":120}}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["embeds"],
        json!([{"type":"gifv",
        "thumbnail":{"source":"external","presentation":"poster","width":80,"height":40},
        "video":{"source":"external","presentation":"animation","width":240,"height":120}}])
    );
    assert_eq!(out["text"], raw["content"]);
}

#[test]
fn gallery_file_and_thumbnail_share_component_only_upload() {
    let mut raw = message();
    let media = json!({"attachment_id":"8502","url":"https://cdn.discordapp.com/attachments/8100/8502/one.webp?hm=secret",
         "flags":1,"width":2,"height":3,"content_type":"image/webp"});
    raw["attachments"] = json!([]);
    raw["components"] = json!([{"type":17,"components":[
        {"type":12,"items":[{"media":media,"description":"withheld"},
                            {"media":{"url":"https://media.example.test/v","content_type":"video/mp4"}}]},
        {"type":13,"file":media,"name":"one.webp","size":31},
        {"type":9,"components":[{"type":10,"content":"Look here"}],"accessory":{"type":11,"media":media}}
    ]}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["attachments"],
        json!([{"id":"8502","filename":"one.webp","width":2,"height":3,
        "size":31,"content_type":"image/webp","fetch_via":"discord.fetch_attachment"}])
    );
    let children = &out["components"][0]["components"];
    let uploaded = json!({"source":"upload","attachment_id":"8502","presentation":"animation","width":2,"height":3});
    assert_eq!(
        children[0]["items"],
        json!([{"media":uploaded},{"media":{"source":"external","presentation":"video"}}])
    );
    assert_eq!(
        children[1]["file"],
        json!({"source":"upload","attachment_id":"8502","width":2,"height":3,"presentation":"file"})
    );
    assert_eq!(children[2]["accessory"]["media"], uploaded);
    assert!(!out.to_string().contains("hm="));
}

#[test]
fn external_component_media_accepts_omitted_or_null_attachment_ids() {
    let cfg = config();
    let mut raw = message();
    for (claim, source) in [
        (None, "external"),
        (Some(Value::Null), "external"),
        (Some(json!(8500)), "unavailable"),
        (Some(json!("invalid")), "unavailable"),
    ] {
        let mut media = json!({"url":"https://media.example.test/photo.jpg","content_type":"image/jpeg","width":640,"height":480});
        if let Some(claim) = claim {
            media["attachment_id"] = claim;
        }
        raw["components"] = json!([
            {"type":12,"items":[{"media":media}]},
            {"type":9,"components":[{"type":10,"content":"Photo"}],"accessory":{"type":11,"media":media}},
            {"type":13,"file":media}
        ]);
        let out = view(&raw, &cfg).unwrap();
        let image = json!({"source":source,"presentation":"image","width":640,"height":480});
        assert_eq!(out["components"][0]["items"][0]["media"], image);
        assert_eq!(out["components"][1]["accessory"]["media"], image);
        assert_eq!(
            out["components"][2]["file"],
            json!({"source":"unavailable","presentation":"file","width":640,"height":480})
        );
    }
}

#[test]
fn null_attachment_id_still_requires_a_matching_upload_for_cdn_media() {
    let mut raw = message();
    let url = "https://cdn.discordapp.com/attachments/8100/8500/photo.jpg";
    raw["attachments"] = json!([{"id":"8500","filename":"photo.jpg","url":url}]);
    raw["components"] = json!([{"type":12,"items":[
        {"media":{"url":url,"attachment_id":null}},
        {"media":{"url":"https://cdn.discordapp.com/attachments/8101/8500/photo.jpg","attachment_id":null}},
        {"media":{"url":url,"attachment_id":8500}}
    ]}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["components"][0]["items"],
        json!([
            {"media":{"source":"upload","attachment_id":"8500"}},
            {"media":{"source":"unavailable"}},
            {"media":{"source":"unavailable"}}
        ])
    );
}

#[test]
fn ambiguous_names_foreign_paths_and_proxy_only_media_cannot_claim_an_upload() {
    let mut raw = message();
    raw["attachments"] =
        json!([{"id":"8500","filename":"same.jpg"},{"id":"8501","filename":"same.jpg"}]);
    raw["embeds"] = json!([
        {"type":"image","image":{"url":"attachment://same.jpg"}},
        {"type":"image","image":{"url":"https://cdn.discordapp.com/attachments/8101/8500/same.jpg"}},
        {"type":"image","image":{"url":"https://cdn.discordapp.com/attachments/8100/8500/other.jpg"}},
        {"type":"image","image":{"attachment_id":"8500","proxy_url":"https://cdn.discordapp.com/attachments/8100/8500/same.jpg"}},
        {"type":"image","image":{"url":"https://media.discordapp.net/ephemeral-attachments/8100/8500/same.jpg"}},
        {"type":"image","image":{"url":"https://CDN.DISCORDAPP.COM/attachments/8100/8500/same.jpg"}},
        {"type":"image","image":{"url":"http://external.test/attachments/8100/8500/same.jpg"}},
        {"type":"image","image":{"url":"https://cdn.discordapp.com/avatars/8300/photo.png"}}
    ]);
    raw["components"] = json!([{"type":12,"items":[
        {"media":{"attachment_id":"8501"}},
        {"media":{"attachment_id":"8501","url":"attachment://same.jpg"}},
        {"media":{"attachment_id":"8501","url":"https://cdn.discordapp.com/attachments/8100/8500/same.jpg"}},
        {"media":{"attachment_id":"8522","url":"attachment://same.jpg"}}
    ]}]);
    let out = view(&raw, &config()).unwrap();
    for (index, embed) in out["embeds"].as_array().unwrap().iter().enumerate() {
        let source = if index < 6 { "unavailable" } else { "external" };
        assert_eq!(
            embed["image"],
            json!({"source":source,"presentation":"image"})
        );
    }
    let items = out["components"][0]["items"].as_array().unwrap();
    for item in &items[..2] {
        assert_eq!(item["media"]["attachment_id"], "8501");
    }
    for item in &items[2..] {
        assert_eq!(item["media"], json!({"source":"unavailable"}));
    }
}

#[test]
fn conflicting_cdn_identity_and_non_cdn_sources_cannot_confirm_a_file() {
    let mut raw = message();
    let cdn = "https://cdn.discordapp.com/attachments/8100/8500/p.gif";
    let external = "https://example.test/p.gif";
    raw["attachments"] = json!([
        {"id":"8500","filename":"p.gif","url":"https://cdn.discordapp.com/attachments/8101/8500/p.gif"},
        {"id":"8501","filename":"p.gif","url":external}
    ]);
    raw["components"] = json!([{"type":12,"items":[
        {"media":{"attachment_id":"8500","url":cdn}},
        {"media":{"attachment_id":"8501","url":external}},
        {"media":{"url":"https://cdn.discordapp.com/attachments/8100/8500/p.gif","content_type":"image/gif"}}
    ]}]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(
        out["components"][0]["items"],
        json!([
            {"media":{"source":"unavailable"}},
            {"media":{"source":"unavailable"}},
            {"media":{"source":"unavailable","presentation":"image"}}
        ])
    );
}

#[test]
fn links_without_unfurls_or_with_incomplete_previews_keep_the_admitted_link() {
    let mut raw = message();
    raw["content"] = "https://example.test/share/ok".into();
    raw["author"]["bot"] = true.into();
    raw["embeds"] = json!([]);
    let cfg = config();
    let out = view(&raw, &cfg).unwrap();
    assert_eq!(out["text"], raw["content"]);
    assert_eq!(out["embeds"], json!([]));
    raw["embeds"] = json!([
        {"type":"article","title":"fetched","description":"fetched","provider":{"name":"fetched"}},
        {"type":"components","components":[{"type":10,"content":"fetched"}]},
        {"type":"rich","title":"fetched","fields":[{"name":"fetched"}]},
        {"type":"video","thumbnail":{"proxy_url":"https://example.test/private"},"video":{}},
        {"type":"fetched"},
        {"type":null}
    ]);
    let out = view(&raw, &cfg).unwrap();
    assert_eq!(out["text"], raw["content"]);
    assert_eq!(
        out["embeds"],
        json!([
            {"type":"article"},{"type":"components"},{"type":"rich"},
            {"type":"video","thumbnail":{"source":"unavailable","presentation":"poster"},
                            "video":{"source":"unavailable","presentation":"video"}}
        ])
    );
}

#[test]
fn snapshots_private_siblings_and_unknown_shapes_supply_no_rendered_media() {
    let mut raw = message();
    let media = json!({"url":"https://cdn.discordapp.com/attachments/8100/8999/sibling.png",
        "attachment_id":"8999","width":617233});
    raw["message_reference"] = json!({"type":1});
    raw["message_snapshots"] = json!([{"message":{"attachments":[{"id":"8999","filename":"sibling.png"}],
        "embeds":[{"type":"image","image":media}],"components":[{"type":12,"items":[{"media":media}]}]}}]);
    raw["referenced_message"] =
        json!({"content":"withheld","attachments":[{"id":"8999","filename":"sibling.png"}]});
    raw["resolved"] = json!({"attachments":{"8999":media}});
    raw["components"] = json!([
        {"type":999,"content":"sibling","components":[{"type":13,"file":media}]},
        {"type":1,"components":[{"type":2,"label":"next","accessory":{"type":11,"media":media},
            "components":[{"type":10,"content":"sibling"}]}]}
    ]);
    let out = view(&raw, &config()).unwrap();
    assert_eq!(out["reference_kind"], "forward");
    assert_eq!(
        out["components"],
        json!([{"type":1,"components":[{"type":2,"label":"next"}]}])
    );
    assert!(out.get("attachments").is_none());
    for field in ["sibling", "8999", "617233", "withheld"] {
        assert!(!out.to_string().contains(field), "{field}");
    }
}

#[test]
fn off_shape_or_excess_components_cannot_add_inventory_rows() {
    let mut raw = message();
    let media = json!({"url":"https://cdn.discordapp.com/attachments/8100/8999/outside.png",
        "attachment_id":"8999","content_type":"image/png","size":10});
    let file = json!({"type":13,"file":media});
    let mut items = vec![json!({"media":{"url":"https://example.test/photo"}}); 10];
    items.push(json!({"media":media}));
    let mut full = vec![json!({"type":1,"components":vec![json!({"type":2}); 5]}); 7];
    full.push(file.clone());
    raw["attachments"] = json!([]);
    for components in [
        json!([{"type":9,"components":[file]}]),
        json!([{"type":12,"items":items}]),
        json!([{"type":11,"media":media}]),
        json!(full),
    ] {
        raw["components"] = components;
        let out = view(&raw, &config()).unwrap();
        assert_eq!(out["attachments"], json!([]));
    }
}

#[test]
fn component_and_embed_limits_preserve_budget_and_primary_text() {
    let mut raw = message();
    let item = json!({"media":{"url":"https://example.test/v","content_type":"video/mp4"}});
    let gallery = json!({"type":12,"items":vec![item;50]});
    raw["components"] = json!(vec![gallery; 80]);
    raw["embeds"] = json!(vec![json!({"type":"article"}); 30]);
    let cfg = config();
    let out = view(&raw, &cfg).unwrap();
    assert_eq!(out["embeds"].as_array().unwrap().len(), 10);
    assert_eq!(out["components"].as_array().unwrap().len(), 40);
    assert_eq!(out["components"][0]["items"].as_array().unwrap().len(), 10);
    raw["components"][0]["items"][0]["description"] = Value::from("🎵".repeat(6000));
    let out = view(&raw, &cfg).unwrap();
    assert!(ascii_json_len(&out) <= ROW_LIMIT);
    assert_eq!(out["text"], raw["content"]);
    assert!(
        out["truncated_fields"]
            .as_array()
            .unwrap()
            .contains(&json!("components"))
    );
}
