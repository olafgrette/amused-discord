use super::media::{Role, Uploads};
use super::{emoji, limited_collection, put, texts};
use crate::config::Config;
use crate::uploads::layout;
use serde_json::{Value, json};

pub(super) fn project(raw: &Value, uploads: &Uploads, config: &Config) -> Option<Value> {
    let mut remaining = layout::MAX_COMPONENTS;
    limited_collection(raw.get("components"), remaining, |c| {
        component(c, layout::ROOT_KINDS, &mut remaining, uploads, config)
    })
}

fn component(
    v: &Value,
    allowed: &[u64],
    remaining: &mut usize,
    uploads: &Uploads,
    config: &Config,
) -> Option<Value> {
    let kind = layout::admit(v, allowed, remaining)?;
    let mut out = json!({"type":kind});
    match kind {
        1 | 9 | 17 => {
            let (children, max) = layout::children(kind)?;
            put(
                &mut out,
                "components",
                limited_collection(v.get("components"), max.min(*remaining), |c| {
                    component(c, children, remaining, uploads, config)
                }),
            );
            if kind == 9 {
                put(
                    &mut out,
                    "accessory",
                    v.get("accessory").and_then(|c| {
                        component(c, layout::ACCESSORY_KINDS, remaining, uploads, config)
                    }),
                );
            }
        }
        2 => {
            texts(&mut out, v, &["label"], config);
            put(&mut out, "emoji", emoji(&v["emoji"], config));
        }
        3 | 5..=8 => {
            texts(&mut out, v, &["placeholder"], config);
            if kind == 3 {
                put(
                    &mut out,
                    "options",
                    limited_collection(v.get("options"), 25, |item| {
                        item.as_object()?;
                        let mut option = json!({});
                        texts(&mut option, item, &["label", "description"], config);
                        put(&mut option, "emoji", emoji(&item["emoji"], config));
                        Some(option)
                    }),
                );
            }
        }
        10 => texts(&mut out, v, &["content"], config),
        11 => {
            texts(&mut out, v, &["description"], config);
            out["media"] = uploads.media(&v["media"], Role::Thumbnail);
        }
        12 => {
            put(
                &mut out,
                "items",
                limited_collection(v.get("items"), layout::MAX_GALLERY_ITEMS, |item| {
                    item.as_object()?;
                    let mut visible = json!({"media":uploads.media(&item["media"], Role::Gallery)});
                    texts(&mut visible, item, &["description"], config);
                    Some(visible)
                }),
            );
        }
        13 => {
            texts(&mut out, v, &["name"], config);
            out["file"] = uploads.media(&v["file"], Role::File);
        }
        14 => {}
        _ => return None,
    }
    Some(out)
}
