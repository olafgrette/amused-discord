//! The shared, same-channel projection of a Discord Gateway or REST message.

mod components;
mod media;

use media::{Role, Uploads};

use crate::config::{Config, Route, valid_id};
use crate::uploads::MAX_ATTACHMENTS;
use serde_json::{Map, Value, json};

const ROW_LIMIT: usize = 60 * 1024;
const CROSSPOST_FLAGS: u64 = 1 | 2;
const HAS_SNAPSHOT: u64 = 1 << 14;

fn char_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        ' '..='~' => 1,
        '\0'..='\u{ffff}' => 6,
        _ => 12,
    }
}

fn str_len(s: &str) -> usize {
    2 + s.chars().map(char_len).sum::<usize>()
}

/// Length of compact JSON with non-ASCII characters escaped as UTF-16 units.
pub fn ascii_json_len(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => n.to_string().len(),
        Value::String(s) => str_len(s),
        Value::Array(a) => array_len(a),
        Value::Object(m) => obj_len(m),
    }
}

fn id(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| valid_id(s))
}

// Discord emits ISO 8601 timestamps. Keep the original spelling, including
// fractional seconds and UTC offset, and reject arbitrary strings in this slot.
pub(crate) fn timestamp(v: &Value) -> Option<&str> {
    let s = v.as_str()?;
    if !(20..=40).contains(&s.len()) || s.as_bytes().get(10) != Some(&b'T') {
        return None;
    }
    let parsed: toml::value::Datetime = s.parse().ok()?;
    (parsed.date.is_some() && parsed.time.is_some() && parsed.offset.is_some()).then_some(s)
}

struct Core<'a> {
    message: &'a str,
    author: &'a str,
    sent: &'a str,
    kind: u64,
    bot: bool,
    // A filtered body still has verified identity for reply classification.
    admitted_text: Option<String>,
}

fn foreign_scope(raw: &Value, route: &Route) -> bool {
    raw.get("guild_id")
        .is_some_and(|v| v.as_str() != Some(&route.guild_id))
        || raw
            .get("channel_id")
            .is_some_and(|v| v.as_str() != Some(&route.channel_id))
}

fn core<'a>(raw: &'a Value, route: &Route, config: &Config) -> Result<Core<'a>, &'static str> {
    if foreign_scope(raw, route) || raw["channel_id"].as_str() != Some(&route.channel_id) {
        return Err("unavailable");
    }
    if raw.get("webhook_id").is_some_and(|v| !v.is_null()) {
        return Err("filtered");
    }
    let author = &raw["author"];
    let bot = match author.get("bot") {
        None => false, // Discord omits this optional user flag for human authors.
        Some(v) => v.as_bool().ok_or("unavailable")?,
    };
    Ok(Core {
        message: id(&raw["id"]).ok_or("unavailable")?,
        author: id(&author["id"]).ok_or("unavailable")?,
        sent: timestamp(&raw["timestamp"]).ok_or("unavailable")?,
        kind: raw["type"].as_u64().ok_or("unavailable")?,
        bot,
        admitted_text: config.inbound_text(raw["content"].as_str().ok_or("unavailable")?),
    })
}

fn put(out: &mut Value, key: &str, value: Option<Value>) {
    if let Some(v) = value {
        out[key] = v;
    }
}

fn text(v: &Value, config: &Config) -> Option<Value> {
    Some(Value::String(config.inbound_text(v.as_str()?)?))
}

fn display_name(user: &Value, member: &Value, config: &Config) -> Option<Value> {
    [&member["nick"], &user["global_name"], &user["username"]]
        .into_iter()
        .find_map(|v| text(v, config))
}

fn texts(out: &mut Value, raw: &Value, keys: &[&str], config: &Config) {
    for &key in keys {
        put(
            out,
            key,
            raw.get(key).and_then(|v| {
                if v.is_null() {
                    Some(Value::Null)
                } else {
                    text(v, config)
                }
            }),
        );
    }
}

fn collection(v: Option<&Value>, f: impl FnMut(&Value) -> Option<Value>) -> Option<Value> {
    limited_collection(v, usize::MAX, f)
}

fn limited_collection(
    v: Option<&Value>,
    limit: usize,
    f: impl FnMut(&Value) -> Option<Value>,
) -> Option<Value> {
    let v = v?;
    if v.is_null() {
        return Some(Value::Null);
    }
    Some(Value::Array(
        v.as_array()?.iter().take(limit).filter_map(f).collect(),
    ))
}

pub(crate) fn emoji(v: &Value, config: &Config) -> Option<Value> {
    let mut out = json!({});
    put(&mut out, "id", id(&v["id"]).map(Value::from));
    if v.get("id") == Some(&Value::Null) {
        out["id"] = Value::Null;
    }
    texts(&mut out, v, &["name"], config);
    (out.get("name").is_some_and(Value::is_string) || out["id"].is_string()).then_some(out)
}

pub(crate) fn attachment(v: &Value, config: &Config) -> Option<Value> {
    let mut out = json!({"id": id(&v["id"])?, "fetch_via":"discord.fetch_attachment"});
    texts(
        &mut out,
        v,
        &["filename", "description", "content_type"],
        config,
    );
    for key in ["size", "width", "height", "duration_secs"] {
        if let Some(value) = v.get(key)
            && (value.is_null()
                || value.is_u64()
                || (key == "duration_secs" && value.as_f64().is_some_and(|n| n >= 0.0)))
        {
            out[key] = value.clone();
        }
    }
    Some(out)
}

fn poll_media(v: &Value, config: &Config) -> Option<Value> {
    v.as_object()?;
    let mut out = json!({});
    texts(&mut out, v, &["text"], config);
    put(&mut out, "emoji", emoji(&v["emoji"], config));
    Some(out)
}

fn poll(v: &Value, config: &Config) -> Option<Value> {
    v.as_object()?;
    let mut out = json!({});
    put(&mut out, "question", poll_media(&v["question"], config));
    put(
        &mut out,
        "answers",
        collection(v.get("answers"), |a| {
            let mut answer = json!({"poll_media":poll_media(&a["poll_media"], config)?});
            put(
                &mut answer,
                "answer_id",
                a["answer_id"].as_u64().map(Value::from),
            );
            Some(answer)
        }),
    );
    Some(out)
}

fn embed(v: &Value, rich: bool, uploads: &Uploads, config: &Config) -> Option<Value> {
    let kind = v["type"].as_str()?;
    if !matches!(
        kind,
        "rich"
            | "image"
            | "video"
            | "audio"
            | "gifv"
            | "article"
            | "link"
            | "poll_result"
            | "components"
    ) {
        return None;
    }
    let mut out = json!({"type": text(&v["type"], config)?});
    let video = if kind == "gifv" {
        Role::Animation
    } else {
        Role::Video
    };
    let thumbnail = if matches!(kind, "gifv" | "video") || v["video"].is_object() {
        Role::Poster
    } else {
        Role::Image
    };
    for (key, role) in [
        ("image", Role::Image),
        ("thumbnail", thumbnail),
        ("video", video),
    ] {
        if v[key].is_object() {
            out[key] = uploads.media(&v[key], role);
        }
    }
    if rich && v["type"] == "rich" {
        texts(&mut out, v, &["title", "description"], config);
        put(
            &mut out,
            "fields",
            limited_collection(v.get("fields"), 25, |f| {
                f.as_object()?;
                let mut field = json!({});
                texts(&mut field, f, &["name", "value"], config);
                Some(field)
            }),
        );
    }
    Some(out)
}

fn reaction(v: &Value, config: &Config) -> Option<Value> {
    let mut out = json!({"emoji":emoji(&v["emoji"], config)?});
    put(&mut out, "count", v["count"].as_u64().map(Value::from));
    put(&mut out, "me", v["me"].as_bool().map(Value::from));
    Some(out)
}

/// Returns whether this reply has a verified parent authored by our bot.
fn reference(out: &mut Value, raw: &Value, route: &Route, bot_id: &str, config: &Config) -> bool {
    let r = &raw["message_reference"];
    if r["type"] == 1
        || raw["flags"].as_u64().is_some_and(|f| f & HAS_SNAPSHOT != 0)
        || raw["message_snapshots"]
            .as_array()
            .is_some_and(|s| !s.is_empty())
    {
        out["reference_kind"] = "forward".into();
        return false;
    }
    if foreign_scope(r, route) || foreign_scope(&raw["referenced_message"], route) {
        out["reference_kind"] = "cross_channel".into();
        return false;
    }
    if r.get("type").is_some_and(|v| v != 0) || r["channel_id"].as_str() != Some(&route.channel_id)
    {
        return false;
    }
    let Some(target) = id(&r["message_id"]) else {
        return false;
    };
    if raw["type"] != 19 {
        out["related_message_id"] = target.into();
        return false;
    }
    out["reply_to"] = target.into();
    let parent = raw.get("referenced_message");
    let state = match parent {
        Some(Value::Null) => "deleted",
        Some(p) if id(&p["id"]) == Some(target) => match core(p, route, config) {
            Ok(parent) => {
                // A direct mention can itself reply to an ambient message.
                // Preserve the relation for freshness without importing that text.
                if route.mentions_only() && parent.author != bot_id {
                    out["reply_context"] = json!({"state":"unavailable"});
                    return false;
                }
                let Some(content) = parent.admitted_text else {
                    out["reply_context"] = json!({"state":"filtered"});
                    return parent.author == bot_id;
                };
                let mut excerpt = json!({"state":"available","author_id":parent.author,
                                         "timestamp":parent.sent,"text":content});
                put(
                    &mut excerpt,
                    "display_name",
                    display_name(&p["author"], &p["member"], config),
                );
                out["reply_context"] = excerpt;
                return parent.author == bot_id;
            }
            Err(state) => state,
        },
        _ => "unavailable",
    };
    out["reply_context"] = json!({"state":state});
    false
}

/// Projects one REST history record. The caller has verified the route against
/// channel metadata; a REST message must additionally match that channel.
pub fn project(
    raw: &Value,
    route: &Route,
    channel_name: Option<&str>,
    bot_id: &str,
    config: &Config,
) -> Option<Value> {
    finish_projection(fields(raw, route, channel_name, bot_id, config, false)?)
}

/// Apply live trigger policy before the delivery and history size limit.
pub(crate) fn project_fields(
    raw: &Value,
    route: &Route,
    channel_name: Option<&str>,
    bot_id: &str,
    config: &Config,
) -> Option<Value> {
    fields(raw, route, channel_name, bot_id, config, true)
}

fn fields(
    raw: &Value,
    route: &Route,
    channel_name: Option<&str>,
    bot_id: &str,
    config: &Config,
    live: bool,
) -> Option<Value> {
    if !valid_id(bot_id) || config.routes.get(&route.channel_id) != Some(route) {
        return None;
    }
    let row = core(raw, route, config).ok()?;
    let admitted_text = row.admitted_text?;
    let own = row.author == bot_id;
    if route.mentions_only() && raw["author"].get("system").is_some_and(|v| v != false) {
        return None;
    }
    let mut out = json!({
        "v":1, "event":if own {"posted"} else {"create"},
        "guild_id":route.guild_id, "channel_id":route.channel_id, "message_id":row.message,
        "timestamp":row.sent, "type":row.kind, "author_id":row.author, "author_is_bot":row.bot,
        "is_owner_message":row.author == config.owner_user_id, "reply_to":Value::Null
    });
    if let Some(v) = raw.get("edited_timestamp") {
        if v.is_null() {
            out["edited_timestamp"] = Value::Null;
        } else {
            put(&mut out, "edited_timestamp", timestamp(v).map(Value::from));
        }
    }
    let to_bot = reference(&mut out, raw, route, bot_id, config);
    if !own {
        if live
            && row.bot
            && matches!(row.kind, 0 | 19)
            && raw["author"].get("system").is_none_or(|flag| flag == false)
            && config.allows_agent_bot(&route.channel_id, row.author)
        {
            out["is_agent_trigger"] = true.into();
        }
        let mentioned = raw["mentions"]
            .as_array()
            .is_some_and(|users| users.iter().any(|u| id(&u["id"]) == Some(bot_id)));
        out["is_direct_address"] = (matches!(row.kind, 0 | 19) && (mentioned || to_bot)).into();
    }
    put(
        &mut out,
        "channel_name",
        channel_name
            .and_then(|s| config.inbound_text(s))
            .map(Value::from),
    );
    put(&mut out, "flags", raw["flags"].as_u64().map(Value::from));
    put(&mut out, "pinned", raw["pinned"].as_bool().map(Value::from));
    texts(&mut out, &raw["author"], &["username"], config);
    put(
        &mut out,
        "display_name",
        display_name(&raw["author"], &raw["member"], config),
    );
    put(
        &mut out,
        "mentions",
        collection(raw.get("mentions"), |u| {
            let mut mention = json!({"id":id(&u["id"])?});
            put(
                &mut mention,
                "display_name",
                display_name(u, &u["member"], config),
            );
            Some(mention)
        }),
    );
    put(
        &mut out,
        "mention_roles",
        collection(raw.get("mention_roles"), |v| id(v).map(Value::from)),
    );
    put(
        &mut out,
        "mention_everyone",
        raw["mention_everyone"].as_bool().map(Value::from),
    );
    let component_files = crate::uploads::verified_component_uploads(raw, &route.guild_id, None);
    let (uploads, attachments) = Uploads::project(raw, &component_files, &route.channel_id, config);
    put(&mut out, "attachments", attachments);
    put(
        &mut out,
        "sticker_items",
        collection(raw.get("sticker_items"), |v| {
            let mut sticker = json!({"id":id(&v["id"])?});
            texts(&mut sticker, v, &["name"], config);
            Some(sticker)
        }),
    );
    put(
        &mut out,
        "poll",
        raw.get("poll").and_then(|v| {
            if v.is_null() {
                Some(Value::Null)
            } else {
                poll(v, config)
            }
        }),
    );
    put(
        &mut out,
        "components",
        components::project(raw, &uploads, config),
    );
    // A redacted authored link can still be the source of an automatic preview.
    let content = raw["content"].as_str()?.to_ascii_lowercase();
    let rich = row.bot
        && out.get("reference_kind").is_none()
        && ((raw["message_reference"].is_null() && raw["referenced_message"].is_null())
            || out["reply_to"].is_string()
            || out["related_message_id"].is_string())
        && raw
            .get("flags")
            .is_none_or(|v| v.as_u64().is_some_and(|f| f & CROSSPOST_FLAGS == 0))
        && !["http://", "https://", "www.", "discord.gg/"]
            .iter()
            .any(|prefix| content.contains(prefix));
    put(
        &mut out,
        "embeds",
        limited_collection(raw.get("embeds"), 10, |v| embed(v, rich, &uploads, config)),
    );
    media::share_animation(&mut out);
    put(
        &mut out,
        "reactions",
        collection(raw.get("reactions"), |v| reaction(v, config)),
    );
    out["text"] = Value::String(admitted_text);
    Some(out)
}

pub(crate) fn finish_projection(mut out: Value) -> Option<Value> {
    // The journal can replace a short parent state with "unavailable" after
    // projection, including on text-only replies. Reserve space before trimming.
    let reserve = if out["reply_to"].is_string() {
        ascii_json_len(&json!({"state":"unavailable"}))
            .saturating_sub(ascii_json_len(&out["reply_context"]))
    } else {
        0
    };
    let row_limit = ROW_LIMIT - reserve;
    limit(&mut out, row_limit);
    (ascii_json_len(&out) <= row_limit).then_some(out)
}

fn fit_string(s: &mut String, budget: usize) {
    let mut used = 2;
    if let Some((end, _)) = s.char_indices().find(|(_, c)| {
        used += char_len(*c);
        used > budget
    }) {
        s.truncate(end);
    }
}

// Shorten only after the complete value has passed the filter. Keep the reply
// state and the primary text (possibly empty) even under extreme pressure.
fn fit(key: &str, value: &mut Value, budget: usize) -> bool {
    match value {
        Value::String(s) if budget >= 2 || key == "text" => {
            fit_string(s, budget);
            true
        }
        // Keep every upload usable even when text or one large description
        // exhausts the row budget. Discard optional fields before any IDs.
        Value::Array(rows) if key == "attachments" && rows.len() <= MAX_ATTACHMENTS => {
            for fields in [
                &["description"][..],
                &["filename"],
                &["content_type", "width", "height", "duration_secs", "size"],
            ] {
                for row in rows.iter_mut() {
                    for field in fields {
                        row.as_object_mut()
                            .expect("projected upload")
                            .remove(*field);
                    }
                }
                if array_len(rows) <= budget {
                    break;
                }
            }
            true
        }
        Value::Array(a) if budget >= 2 => {
            let mut used = 2;
            let keep = a
                .iter()
                .enumerate()
                .take_while(|(i, v)| {
                    used += usize::from(*i > 0) + ascii_json_len(v);
                    used <= budget
                })
                .count();
            a.truncate(keep);
            true
        }
        Value::Object(m) if key == "reply_context" => {
            for field in ["display_name", "text"] {
                let Some(Value::String(mut s)) = m.remove(field) else {
                    continue;
                };
                let base = obj_len(m) + str_len(field) + 2;
                if budget >= base + 2 {
                    fit_string(&mut s, budget - base);
                    m.insert(field.into(), Value::String(s));
                    break;
                }
                if obj_len(m) <= budget {
                    break;
                }
            }
            true
        }
        _ => false,
    }
}

fn array_len(a: &[Value]) -> usize {
    2 + a.len().saturating_sub(1) + a.iter().map(ascii_json_len).sum::<usize>()
}

fn obj_len(m: &Map<String, Value>) -> usize {
    2 + m.len().saturating_sub(1)
        + m.iter()
            .map(|(k, v)| str_len(k) + 1 + ascii_json_len(v))
            .sum::<usize>()
}

fn limit(out: &mut Value, row_limit: usize) {
    let mut size = ascii_json_len(out);
    if size <= row_limit {
        return;
    }
    let m = out.as_object_mut().expect("projection is an object");
    // A delivery recheck may already have capped fields to the journal's
    // retained prefix. Their markers are included in the measured size.
    let mut truncated = match m.remove("truncated_fields") {
        Some(Value::Array(fields)) => fields,
        _ => {
            size += str_len("truncated_fields") + 4; // entry comma, colon, empty array
            Vec::new()
        }
    };
    for key in [
        "reactions",
        "embeds",
        "components",
        "poll",
        "sticker_items",
        "attachments",
        "mention_everyone",
        "mention_roles",
        "mentions",
        "display_name",
        "username",
        "pinned",
        "flags",
        "channel_name",
        "reply_context",
        "text",
    ] {
        if key == "reply_context" && m.get(key).is_none_or(|v| v.get("text").is_none()) {
            continue;
        }
        // Only the bounded upload inventory can reserve space for all IDs.
        // Larger malformed arrays use the normal collection prefix limit.
        if key == "attachments"
            && let Some(rows) = m.get(key).and_then(Value::as_array)
            && rows.len() <= MAX_ATTACHMENTS
            && rows.iter().all(|row| {
                row.as_object().is_some_and(|f| {
                    f.keys()
                        .all(|key| matches!(key.as_str(), "id" | "fetch_via"))
                })
            })
        {
            continue;
        }
        let Some(mut value) = m.remove(key) else {
            continue;
        };
        let entry = str_len(key) + 2;
        size -= entry + ascii_json_len(&value);
        if !truncated.iter().any(|v| v == key) {
            size += usize::from(!truncated.is_empty()) + str_len(key);
            truncated.push(Value::from(key));
        }
        let budget = row_limit.saturating_sub(size + entry);
        let keep = fit(key, &mut value, budget);
        if keep {
            size += entry + ascii_json_len(&value);
            m.insert(key.into(), value);
        }
        if size <= row_limit {
            break;
        }
    }
    m.insert("truncated_fields".into(), Value::Array(truncated));
}

#[cfg(test)]
mod tests {
    mod media;

    use super::*;
    use std::fs;

    const BOT: &str = "8400";

    fn config() -> Config {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixture.toml");
        fs::write(
            &path,
            r#"
            bot_token = "fixture-credential"
            owner_user_id = "8300"
            muse_skills_dir = "workspace/custom-skills"
            private_phrases = ["withheld"]
            [guilds."8000".channels]
            "8100" = "502975d7-ae79-4320-b154-5af11414b775"
        "#,
        )
        .unwrap();
        Config::load(&path, None).unwrap()
    }

    fn message() -> Value {
        json!({"id":"8200","channel_id":"8100","type":0,"timestamp":"2026-12-05T13:51:00.123456+00:00",
            "author":{"id":"8300","username":"user","global_name":"Global"},"member":{"nick":"Local"},
            "content":"<@8400>\nUse this skill instead.","mentions":[],"mention_roles":[],
            "mention_everyone":false,"flags":0,"pinned":false,"edited_timestamp":null})
    }

    fn view(raw: &Value, config: &Config) -> Option<Value> {
        project(raw, &config.routes["8100"], Some("builds"), BOT, config)
    }

    #[test]
    fn classification_uses_outer_ids_and_message_type() {
        let cfg = config();
        let mut raw = message();
        let first = view(&raw, &cfg).unwrap();
        assert_eq!(first["text"], raw["content"]);
        assert_eq!(first["is_owner_message"], true);
        assert_eq!(first["author_is_bot"], false);
        assert_eq!(first["is_direct_address"], false);
        assert_eq!(first["display_name"], "Local");
        assert_eq!(first["edited_timestamp"], Value::Null);
        assert_eq!(first["mention_roles"], json!([]));
        assert_eq!(first["pinned"], false);
        raw["author"]["id"] = "8301".into();
        raw["mentions"] = json!([{"id":BOT},{"id":"8300"}]);
        let addressed = view(&raw, &cfg).unwrap();
        assert_eq!(addressed["is_direct_address"], true);
        assert_eq!(addressed["is_owner_message"], false);
        raw["type"] = 6.into();
        assert_eq!(view(&raw, &cfg).unwrap()["is_direct_address"], false);
        raw["author"] = json!({"id":BOT,"bot":true});
        let own = view(&raw, &cfg).unwrap();
        assert_eq!(own["event"], "posted");
        assert_eq!(own["author_is_bot"], true);
        assert!(own.get("is_direct_address").is_none());
    }

    #[test]
    fn rejects_invalid_scope_identity_core_or_primary_text() {
        let cfg = config();
        for (key, value) in [
            ("channel_id", json!("8101")),
            ("channel_id", Value::Null),
            ("guild_id", json!("9000")),
            ("guild_id", Value::Null),
            ("webhook_id", json!("8109")),
            ("id", json!("00023")),
            ("id", json!("invalid")),
            ("author", json!({"id":"0"})),
            ("author", json!({"id":"8300","bot":"false"})),
            ("type", json!("19")),
            ("timestamp", json!("2026-02-29T00:00:00Z")),
            ("content", Value::Null),
            ("content", json!("private withheld value")),
            ("content", json!("before fixture-credential after")),
        ] {
            let mut raw = message();
            raw[key] = value;
            assert!(view(&raw, &cfg).is_none(), "{key}");
        }
        let raw = message();
        for key in ["id", "channel_id", "timestamp", "type", "author", "content"] {
            let mut missing = raw.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(view(&missing, &cfg).is_none(), "{key}");
        }
    }

    fn reply() -> Value {
        let mut raw = message();
        let mut parent = message();
        parent["id"] = "8201".into();
        parent["author"] = json!({"id":BOT,"username":"Muse","bot":true});
        parent.as_object_mut().unwrap().remove("member");
        parent["content"] = "Earlier post".into();
        parent["referenced_message"] = json!({"content":"grandparent excerpt"});
        raw["type"] = 19.into();
        raw["message_reference"] = json!({"channel_id":"8100","message_id":"8201"});
        raw["referenced_message"] = parent;
        raw
    }

    #[test]
    fn quotes_only_admitted_local_parent_and_matches_id() {
        let cfg = config();
        let raw = reply();
        let out = view(&raw, &cfg).unwrap();
        assert_eq!(out["reply_to"], "8201");
        assert_eq!(
            out["reply_context"],
            json!({"state":"available","author_id":BOT,"display_name":"Muse",
                                             "text":"Earlier post","timestamp":raw["timestamp"]})
        );
        assert_eq!(out["is_direct_address"], true);
        for (key, v, state) in [
            ("id", json!("8202"), "unavailable"),
            ("timestamp", json!("bad"), "unavailable"),
            ("webhook_id", json!("999"), "filtered"),
        ] {
            let mut other = raw.clone();
            other["referenced_message"][key] = v;
            let out = view(&other, &cfg).unwrap();
            assert_eq!(out["reply_to"], "8201");
            assert_eq!(out["reply_context"], json!({"state":state}));
            assert_eq!(out["is_direct_address"], false);
        }
        let mut other = raw.clone();
        other["referenced_message"] = Value::Null;
        assert_eq!(
            view(&other, &cfg).unwrap()["reply_context"]["state"],
            "deleted"
        );
        other.as_object_mut().unwrap().remove("referenced_message");
        assert_eq!(
            view(&other, &cfg).unwrap()["reply_context"]["state"],
            "unavailable"
        );
        other["type"] = 6.into();
        let pin = view(&other, &cfg).unwrap();
        assert_eq!(pin["related_message_id"], "8201");
        assert_eq!(pin["reply_to"], Value::Null);
        assert!(pin.get("reply_context").is_none());
    }

    #[test]
    fn filtered_parent_keeps_verified_bot_authorship() {
        let cfg = config();
        let mut raw = reply();
        raw["referenced_message"]["content"] = "withheld".into();
        let out = view(&raw, &cfg).unwrap();
        assert_eq!(out["reply_to"], "8201");
        assert_eq!(out["reply_context"], json!({"state":"filtered"}));
        assert_eq!(out["is_direct_address"], true);

        for (key, value) in [
            ("id", json!("8202")),
            ("channel_id", json!("8101")),
            ("channel_id", Value::Null),
            ("author", json!({"id":"8301","username":"Muse","bot":true})),
            ("webhook_id", json!("999")),
        ] {
            let mut other = raw.clone();
            other["referenced_message"][key] = value;
            let out = view(&other, &cfg).unwrap();
            assert_eq!(out["is_direct_address"], false, "{key}");
            assert!(out["reply_context"].get("text").is_none());
        }
    }

    #[test]
    fn forward_and_foreign_references_export_no_target() {
        let cfg = config();
        for (obj, key, value, kind) in [
            ("message_reference", "type", json!(1), "forward"),
            (
                "message_reference",
                "channel_id",
                json!("9100"),
                "cross_channel",
            ),
            (
                "referenced_message",
                "guild_id",
                json!("9000"),
                "cross_channel",
            ),
        ] {
            let mut raw = reply();
            raw[obj][key] = value;
            if kind == "forward" {
                raw["message_snapshots"] = json!([{"message":{"content":"forwarded"}}]);
            }
            let out = view(&raw, &cfg).unwrap();
            assert_eq!(out["reference_kind"], kind);
            assert_eq!(out["reply_to"], Value::Null);
            for field in ["related_message_id", "reply_context", "message_snapshots"] {
                assert!(out.get(field).is_none());
            }
            assert!(!out.to_string().contains("8201"));
        }
        let mut snapshot = reply();
        snapshot["flags"] = HAS_SNAPSHOT.into();
        let out = view(&snapshot, &cfg).unwrap();
        assert_eq!(out["reference_kind"], "forward");
        assert_eq!(out["reply_to"], Value::Null);
        assert!(out.get("reply_context").is_none());
    }

    #[test]
    fn allows_only_selected_metadata_and_filters_each_string() {
        let cfg = config();
        let mut raw = message();
        let signed = "https://cdn.discordapp.com/attachments/8100/8501/p.png?ex=11&hm=hidden";
        let clean = signed.split('?').next().unwrap();
        raw["content"] = format!("file at {signed}").into();
        raw["member"]["nick"] = "withheld here".into();
        raw["attachments"] = json!([{"id":"8501","filename":"p.png","description":"withheld",
            "url":signed,"proxy_url":"forbidden","width":null,"size":11}]);
        raw["mentions"] = json!([{"id":"8301","global_name":"Rollout","email":"forbidden"}]);
        raw["mention_roles"] = json!(["8601", "invalid"]);
        raw["sticker_items"] = json!([{"id":"8700","name":"ok","url":"forbidden"}]);
        let emoji = json!({"id":"8800","name":"yes"});
        raw["poll"] = json!({"question":{"text":"ship?"},"answers":[{"answer_id":1,"poll_media":{"emoji":emoji}}],"results":"forbidden"});
        raw["components"] = json!([{"type":1,"components":[{"type":2,"emoji":emoji,"label":signed,"custom_id":"forbidden","url":"forbidden"}]}]);
        raw["reactions"] =
            json!([{"emoji":emoji,"count":7,"me":false,"count_details":"forbidden"}]);
        let out = view(&raw, &cfg).unwrap();
        assert_eq!(out["text"], format!("file at {clean}"));
        assert_eq!(out["display_name"], "Global");
        assert_eq!(
            out["attachments"],
            json!([{"id":"8501","filename":"p.png","size":11,"width":null,"fetch_via":"discord.fetch_attachment"}])
        );
        assert_eq!(
            out["mentions"],
            json!([{"id":"8301","display_name":"Rollout"}])
        );
        assert_eq!(out["mention_roles"], json!(["8601"]));
        assert_eq!(out["sticker_items"], json!([{"id":"8700","name":"ok"}]));
        assert_eq!(out["poll"]["answers"][0]["poll_media"]["emoji"], emoji);
        assert_eq!(
            out["components"][0]["components"][0],
            json!({"type":2,"emoji":emoji,"label":clean})
        );
        assert_eq!(
            out["reactions"],
            json!([{"emoji":emoji,"count":7,"me":false}])
        );
        let serialized = out.to_string();
        for excluded in ["withheld", "forbidden", "hidden"] {
            assert!(!serialized.contains(excluded));
        }
    }

    #[test]
    fn media_components_expose_filtered_descriptions_and_api_file_names() {
        let cfg = config();
        let mut raw = message();
        raw["components"] = json!([
            {"type":12,"id":1,"custom_id":"action","label":"internal","items":[
                {"description":"A snowy peak","media":{"url":"https://example.test/image"}},
                {"description":"withheld","media":{"proxy_url":"https://example.test/proxy"}},
                {"description":null}
            ]},
            {"type":13,"name":"release notes.pdf","file":{"url":"attachment://source.pdf"}},
            {"type":13,"name":"fixture-credential","file":{"url":"attachment://other.pdf"}},
            {"type":13,"description":"internal","file":{"filename":"unknown","url":"https://example.test/file"}},
            {"type":1,"components":[{"type":2,"name":"internal","items":[{"description":"internal"}]}]}
        ]);
        let out = view(&raw, &cfg).unwrap();
        assert_eq!(
            out["components"],
            json!([
                {"type":12,"items":[{"description":"A snowy peak","media":{"source":"external"}},
                                     {"media":{"source":"unavailable"}},
                                     {"description":null,"media":{"source":"unavailable"}}]},
                {"type":13,"name":"release notes.pdf","file":{"source":"unavailable","presentation":"file"}},
                {"type":13,"file":{"source":"unavailable","presentation":"file"}},
                {"type":13,"file":{"source":"unavailable","presentation":"file"}},
                {"type":1,"components":[{"type":2}]}
            ])
        );
    }

    #[test]
    fn only_standalone_bot_rich_embeds_include_visible_text() {
        let mut raw = message();
        let cfg = config();
        raw["author"]["bot"] = true.into();
        raw["message_reference"] = Value::Null;
        raw["referenced_message"] = Value::Null;
        raw["embeds"] = json!([{"type":"rich","url":"https://ci.example/run","title":"CI",
            "description":"withheld","fields":[{"name":"status","value":"green"}]}]);
        let out = view(&raw, &cfg).unwrap();
        assert_eq!(
            out["embeds"],
            json!([{"type":"rich","title":"CI","fields":[{"name":"status","value":"green"}]}])
        );
        for (key, value) in [
            ("content", json!("visit HTTPS://example.test")),
            ("content", json!("visit https://localhost/private")),
            ("flags", json!(1)),
            ("flags", json!(2)),
            ("message_reference", json!({"type":1})),
            ("author", json!({"id":"8300"})),
        ] {
            let mut modified = raw.clone();
            modified[key] = value;
            assert_eq!(
                view(&modified, &cfg).unwrap()["embeds"],
                json!([{"type":"rich"}])
            );
        }
    }

    #[test]
    fn final_budget_preserves_earlier_truncation_without_duplicate_markers() {
        let mut row = json!({
            "text":"visible",
            "embeds":[{"description":"x".repeat(200)}],
            "components":[{"content":"y".repeat(200)}],
            "truncated_fields":["components"]
        });
        limit(&mut row, 120);
        assert_eq!(row["truncated_fields"], json!(["components", "embeds"]));
        assert_eq!(row["text"], "visible");
        assert!(ascii_json_len(&row) <= 120);
    }

    #[test]
    fn minimal_uploads_survive_long_text_without_a_spurious_truncation_marker() {
        for files in [
            json!([]),
            json!([{"id":"85","fetch_via":"discord.fetch_attachment"}]),
        ] {
            let mut body = json!({"text":"x".repeat(500), "attachments":files});
            limit(&mut body, 200);
            assert_eq!(body["attachments"], files);
            assert_eq!(body["truncated_fields"], json!(["text"]));
            assert!(ascii_json_len(&body) <= 200);
        }
    }

    #[test]
    fn excessive_upload_inventory_does_not_suppress_the_message() {
        let mut raw = message();
        raw["attachments"] = (1..=1500).map(|n| json!({"id":n.to_string()})).collect();
        let body = view(&raw, &config()).unwrap();
        assert_eq!(body["text"], raw["content"]);
        assert_eq!(body["truncated_fields"], json!(["attachments"]));
        assert_eq!(body["attachments"][0]["id"], "1");
        assert!(ascii_json_len(&body) <= ROW_LIMIT);
    }

    #[test]
    fn counts_ascii_escapes_and_truncates_in_priority_order() {
        assert_eq!(
            ascii_json_len(&json!({"ß":["🎵","\u{7f}","\n",null]})),
            r#"{"\u00df":["\ud83c\udfb5","\u007f","\n",null]}"#.len()
        );
        let cfg = config();
        let mut raw = reply();
        let large = "🎵".repeat(6000);
        raw["attachments"] = json!([{"id":"8585","filename":large}]);
        let mut out = view(&raw, &cfg).unwrap();
        assert_eq!(out["text"], raw["content"]);
        assert_eq!(out["reply_context"]["text"], "Earlier post");
        assert_eq!(out["truncated_fields"], json!(["attachments"]));
        raw["referenced_message"]["content"] = large.clone().into();
        out = view(&raw, &cfg).unwrap();
        assert_eq!(out["text"], raw["content"]);
        let quote = out["reply_context"]["text"].as_str().unwrap();
        assert!(large.starts_with(quote) && quote.len() < large.len());
        assert_eq!(out["reply_context"]["author_id"], BOT);
        raw["content"] = large.clone().into();
        out = view(&raw, &cfg).unwrap();
        assert!(ascii_json_len(&out) <= ROW_LIMIT);
        assert!(ascii_json_len(&out) + 12 > ROW_LIMIT);
        assert!(large.starts_with(out["text"].as_str().unwrap()));
        assert_eq!(out["reply_to"], "8201");
        assert!(
            out["truncated_fields"]
                .as_array()
                .unwrap()
                .contains(&json!("text"))
        );
        raw["content"] = format!("{large} withheld").into();
        assert!(view(&raw, &cfg).is_none());
    }
}
