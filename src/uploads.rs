//! Uploaded files referenced by the outer Discord message.

pub(crate) mod layout;

use crate::config::valid_id;
use serde_json::{Value, json};
use std::collections::{HashMap, hash_map::Entry};
use url::Url;

const DISCORD_CDN: &str = "https://cdn.discordapp.com";
pub(crate) const MAX_ATTACHMENTS: usize = 10;

// Check the original path before URL parsing can normalize dot segments or backslashes.
pub(crate) fn attachment_source(
    origin: &str,
    channel: &str,
    id: &str,
    raw: &str,
) -> Option<(Url, String)> {
    if raw.bytes().any(|b| b.is_ascii_control() || b == b' ') || raw.contains('#') {
        return None;
    }
    let path = raw.split_once('?').map_or(raw, |(path, _)| path);
    let segment = path.strip_prefix(&format!("{origin}/attachments/{channel}/{id}/"))?;
    let mut bytes = segment.bytes();
    let mut name = Vec::with_capacity(segment.len());
    while let Some(mut byte) = bytes.next() {
        if byte == b'%' {
            let high = char::from(bytes.next()?).to_digit(16)?;
            let low = char::from(bytes.next()?).to_digit(16)?;
            byte = (high * 16 + low) as u8;
        }
        if byte.is_ascii_control() || matches!(byte, b'/' | b'\\') {
            return None;
        }
        name.push(byte);
    }
    let name = String::from_utf8(name).ok()?;
    if matches!(name.as_str(), "" | "." | "..") {
        return None;
    }
    Some((Url::parse(raw).ok()?, name))
}

pub(crate) fn component_origin(_url: &str) -> &str {
    #[cfg(test)]
    if let Some((port, _)) = _url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|s| s.split_once('/'))
        && port.parse::<u16>().is_ok()
    {
        return &_url[..("http://127.0.0.1:".len() + port.len())];
    }
    DISCORD_CDN
}

fn descriptor(channel: &str, media: &Value, file_component: Option<&Value>) -> Option<Value> {
    let id = media["attachment_id"].as_str().filter(|s| valid_id(s))?;
    let raw_url = media["url"].as_str()?;
    let (_, name) = attachment_source(component_origin(raw_url), channel, id, raw_url)?;
    if [
        media.get("filename"),
        file_component.and_then(|f| f.get("name")),
    ]
    .into_iter()
    .flatten()
    .any(|v| v.as_str() != Some(&name))
    {
        return None;
    }

    let mut file = json!({"id":id, "url":raw_url, "filename":name});
    for size in [
        media.get("size"),
        file_component.and_then(|f| f.get("size")),
    ]
    .into_iter()
    .flatten()
    {
        if !size.is_u64() || file.get("size").is_some_and(|n| n != size) {
            return None;
        }
        file["size"] = size.clone();
    }
    for key in ["content_type", "width", "height"] {
        if let Some(value) = media.get(key).filter(|v| !v.is_null()) {
            if (key == "content_type" && !value.is_string())
                || (key != "content_type" && !value.is_u64())
            {
                return None;
            }
            file[key] = value.clone();
        }
    }
    // Unfurled media bit 0 corresponds to the attachment IS_ANIMATED bit (5).
    if media["flags"].as_u64().is_some_and(|flags| flags & 1 != 0) {
        file["flags"] = (1u64 << 5).into();
    }
    Some(file)
}

fn visit(
    component: &Value,
    allowed: &[u64],
    remaining: &mut usize,
    add: &mut impl FnMut(&Value, Option<&Value>),
) {
    let Some(kind) = layout::admit(component, allowed, remaining) else {
        return;
    };
    if let Some((kinds, max)) = layout::children(kind) {
        if let Some(children) = component["components"].as_array() {
            for child in children.iter().take(max.min(*remaining)) {
                visit(child, kinds, remaining, add);
            }
        }
        if kind == 9
            && let Some(accessory) = component.get("accessory")
        {
            visit(accessory, layout::ACCESSORY_KINDS, remaining, add);
        }
        return;
    }
    match kind {
        11 => add(&component["media"], None), // Section thumbnail
        12 => {
            if let Some(items) = component["items"].as_array() {
                for item in items.iter().take(layout::MAX_GALLERY_ITEMS) {
                    add(&item["media"], None);
                }
            }
        }
        13 => add(&component["file"], Some(component)),
        _ => {}
    }
}

const FILE_FIELDS: [&str; 5] = ["filename", "size", "content_type", "width", "height"];

fn compatible(a: &Value, b: &Value) -> bool {
    FILE_FIELDS
        .iter()
        .all(|key| a.get(key).zip(b.get(key)).is_none_or(|(x, y)| x == y))
}

// Signed queries and animation hints can vary across occurrences of one file.
// If verified records disagree on their file metadata, discard this component ID.
fn merge(mut first: Value, mut next: Value, expired_url: Option<&str>) -> Option<Value> {
    if !compatible(&first, &next)
        || component_origin(first["url"].as_str()?) != component_origin(next["url"].as_str()?)
    {
        return None;
    }
    for key in FILE_FIELDS.into_iter().chain(["flags"]) {
        if let Some(value) = next.get_mut(key) {
            first[key] = value.take();
        }
    }
    if expired_url.is_some_and(|url| first["url"] == url) {
        first["url"] = next["url"].take();
    }
    Some(first)
}

fn corroborates_outer(channel: &str, component: &Value, outer: &Value) -> Option<()> {
    let origin = component_origin(component["url"].as_str()?);
    let (_, name) = attachment_source(
        origin,
        channel,
        outer["id"].as_str()?,
        outer["url"].as_str()?,
    )?;
    (outer["filename"].as_str() == Some(&name) && compatible(component, outer)).then_some(())
}

fn inherited_components(raw: &Value, guild: Option<&str>) -> bool {
    // A received crosspost or forward can copy media into the outer layout.
    // Replies and same-channel context-menu responses can have their own components.
    const INHERITED_FLAGS: u64 = (1 << 1) | (1 << 3) | (1 << 14);
    let reference = &raw["message_reference"];
    let parent = &raw["referenced_message"];
    let context_menu = raw["type"] == 23
        && reference["channel_id"] == raw["channel_id"]
        && reference["message_id"].as_str().is_some_and(valid_id)
        && (parent.is_null() || parent["id"] == reference["message_id"]);
    raw.get("flags")
        .is_some_and(|v| v.as_u64().is_none_or(|f| f & INHERITED_FLAGS != 0))
        || (!raw["message_snapshots"].is_null()
            && raw["message_snapshots"]
                .as_array()
                .is_none_or(|s| !s.is_empty()))
        || reference.get("type").is_some_and(|v| v != 0)
        || (raw["type"] != 19 && !context_menu && (!reference.is_null() || !parent.is_null()))
        || [reference, parent].iter().any(|source| {
            source
                .get("channel_id")
                .is_some_and(|v| v != &raw["channel_id"])
                || source
                    .get("guild_id")
                    .is_some_and(|v| guild.is_none_or(|known| v.as_str() != Some(known)))
        })
}

pub(crate) fn component_uploads(raw: &Value, guild: Option<&str>) -> Vec<Value> {
    collect_components(raw, guild, None, false)
}

/// Also return components that corroborate a unique outer upload. On a refresh,
/// prefer the first compatible URL different from the expired URL in this snapshot.
pub(crate) fn verified_component_uploads(
    raw: &Value,
    guild: &str,
    expired_url: Option<&str>,
) -> Vec<Value> {
    collect_components(raw, Some(guild), expired_url, true)
}

fn collect_components(
    raw: &Value,
    guild: Option<&str>,
    expired_url: Option<&str>,
    include_outer: bool,
) -> Vec<Value> {
    let Some(channel) = raw["channel_id"].as_str().filter(|s| valid_id(s)) else {
        return Vec::new();
    };
    let Some(components) = raw["components"].as_array() else {
        return Vec::new();
    };
    // REST can omit the outer guild ID. Check references against the caller’s route.
    if inherited_components(raw, guild) {
        return Vec::new();
    }

    // Repeated outer IDs are malformed even when the two descriptors are identical.
    // They retain precedence and cannot gain a usable identity through components.
    let mut outer = HashMap::new();
    for file in raw["attachments"].as_array().into_iter().flatten() {
        if let Some(id) = file["id"].as_str() {
            outer
                .entry(id)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(file));
        }
    }
    let mut files = Vec::<Option<Value>>::new();
    let mut by_id = HashMap::<String, usize>::new();
    let mut add = |media: &Value, parent: Option<&Value>| {
        let Some(id) = media["attachment_id"].as_str() else {
            return;
        };
        if !include_outer && outer.contains_key(id) {
            return;
        }
        // Malformed references supply no evidence. Only two individually verified,
        // conflicting descriptors can disqualify an otherwise verified component ID.
        let Some(file) = descriptor(channel, media, parent) else {
            return;
        };
        match by_id.entry(id.to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(files.len());
                files.push(Some(file));
            }
            Entry::Occupied(entry) => {
                let slot = &mut files[*entry.get()];
                *slot = slot
                    .take()
                    .and_then(|first| merge(first, file, expired_url));
            }
        }
    };
    let mut remaining = layout::MAX_COMPONENTS;
    for component in components.iter().take(remaining) {
        visit(component, layout::ROOT_KINDS, &mut remaining, &mut add);
    }
    files
        .into_iter()
        .flatten()
        .filter_map(|file| {
            if let Some(record) = outer.get(file["id"].as_str()?) {
                corroborates_outer(channel, &file, record.as_ref()?)?;
            }
            Some(file)
        })
        .collect()
}
