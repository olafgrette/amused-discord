//! Project live Discord messages before handing them to the delivery journal.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use toml::value::{Datetime, Offset};

use crate::config::{Config, Route, valid_id};
use crate::discord::Discord;
use crate::gateway::Dispatch;
use crate::journal::Journal;
use crate::journal::reactions::Change;
use crate::message::{finish_projection, project, project_fields};

fn id(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| valid_id(s))
}

fn items(value: &Value) -> &[Value] {
    value.as_array().map(Vec::as_slice).unwrap_or_default()
}

fn poll_media(value: &Value) -> (Option<&str>, Option<&str>, Option<&str>) {
    (
        value["text"].as_str(),
        value["emoji"]["id"].as_str(),
        value["emoji"]["name"].as_str(),
    )
}

fn parse_edit(s: &str) -> Option<Datetime> {
    let mut time = s.parse::<Datetime>().ok()?;
    // Discord uses UTC. Its REST and Gateway spellings may differ in the
    // zero offset or the number of trailing zeros in a fractional second.
    if time.offset == Some(Offset::Custom { minutes: 0 }) {
        time.offset = Some(Offset::Z);
    }
    Some(time)
}

fn edit_time(value: &Value) -> Option<String> {
    let s = value.as_str()?;
    Some(parse_edit(s).map_or_else(|| s.to_owned(), |time| time.to_string()))
}

pub(crate) fn truncated_to_millis(queued: &Value, rest: &Value) -> bool {
    let (Some(mut precise), Some(observed)) = (
        queued.as_str().and_then(parse_edit),
        rest.as_str().and_then(parse_edit),
    ) else {
        return false;
    };
    let Some(clock) = precise.time.as_mut() else {
        return false;
    };
    let remainder = clock.nanosecond % 1_000_000;
    clock.nanosecond -= remainder;
    remainder != 0 && precise == observed
}

/// Digest the unshortened author fields from a complete Gateway or REST
/// message. `reply_to` is its verified, channel-local relation from projection.
pub fn author_revision(raw: &Value, reply_to: Option<&str>) -> String {
    author_revision_in_guild(raw, reply_to, raw["guild_id"].as_str())
}

// REST message objects can omit guild_id. Use the authorized route for the
// same component inventory that projection and explicit attachment fetch use.
pub(crate) fn author_revision_in_guild(
    raw: &Value,
    reply_to: Option<&str>,
    guild: Option<&str>,
) -> String {
    revision_at(raw, reply_to, guild, &raw["edited_timestamp"])
}

// Automatic link previews can change independently of an edit. Only the
// projected, authored rich text should participate in this comparison.
fn rich_text(body: &Value) -> impl Iterator<Item = [&Value; 3]> {
    items(&body["embeds"])
        .iter()
        .filter(|embed| embed["type"] == "rich")
        .map(|embed| [&embed["title"], &embed["description"], &embed["fields"]])
        .filter(|fields| fields.iter().any(|v| !v.is_null()))
}

/// REST can truncate a Gateway edit to milliseconds. Only restore its precision
/// for delivery if the unshortened REST fields prove the exact queued revision.
/// Never round the journal's edit clock or a citation's freshness check.
pub(crate) fn precise_delivery_revision(
    raw: &Value,
    fresh: Option<&mut Value>,
    guild: &str,
    item: &crate::journal::Item,
) -> Option<String> {
    let queued = &item.body;
    let edited = &queued["edited_timestamp"];
    if !truncated_to_millis(edited, &raw["edited_timestamp"]) {
        return None;
    }
    // A withheld source can only withdraw text, never authorize delivery.
    let parent = fresh.as_deref().unwrap_or(queued)["reply_to"].as_str();
    let precise = revision_at(raw, parent, Some(guild), edited);
    if !item.matches_revision(&precise) {
        return None;
    }
    if let Some(body) = fresh {
        // Intake can retain only a prefix under the row budget. Compare and
        // deliver at most that prefix, even when the REST tail now fits.
        let mut trimmed = Vec::new();
        for key in ["embeds", "components"] {
            let retained = items(&queued[key]).len();
            if items(&queued["truncated_fields"]).iter().any(|v| v == key)
                && let Some(rows) = body.get_mut(key).and_then(Value::as_array_mut)
                && rows.len() > retained
            {
                rows.truncate(retained);
                trimmed.push(Value::from(key));
            }
        }
        if !trimmed.is_empty() {
            body["truncated_fields"] = Value::Array(trimmed);
        }
        // The durable digest omits these projected fields. A conflicting
        // authored embed or component can indicate a truly older snapshot.
        if body["type"] != queued["type"]
            || items(&body["components"]) != items(&queued["components"])
            || !rich_text(body).eq(rich_text(queued))
        {
            return None;
        }
    }
    Some(precise)
}

pub(crate) fn revision_at(
    raw: &Value,
    reply_to: Option<&str>,
    guild: Option<&str>,
    edited_timestamp: &Value,
) -> String {
    let component_files = crate::uploads::component_uploads(raw, guild);
    let attachments: Vec<_> = items(&raw["attachments"])
        .iter()
        .chain(&component_files)
        .map(|a| {
            (
                a["id"].as_str(),
                a["filename"].as_str(),
                a["description"].as_str(),
            )
        })
        .collect();
    let stickers: Vec<_> = items(&raw["sticker_items"])
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    let poll = &raw["poll"];
    let definition = poll.as_object().map(|_| {
        let answers: Vec<_> = items(&poll["answers"])
            .iter()
            .map(|a| (a["answer_id"].as_u64(), poll_media(&a["poll_media"])))
            .collect();
        (poll_media(&poll["question"]), answers)
    });
    let fields = (
        edit_time(edited_timestamp),
        raw["content"].as_str(),
        attachments,
        stickers,
        definition,
        reply_to,
    );
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &fields).expect("serializing message fields into a digest");
    format!("{:x}", digest.finalize())
}

enum ImageKind {
    PngOrJpeg,
    Other,
}

fn image_kind(a: &Value) -> Option<ImageKind> {
    let mime = a["content_type"]
        .as_str()
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    let ext = a["filename"]
        .as_str()
        .and_then(|s| s.rsplit_once('.'))
        .map(|(_, ext)| ext);
    let has_ext = |extensions: &[&str]| {
        ext.is_some_and(|ext| extensions.iter().any(|s| ext.eq_ignore_ascii_case(s)))
    };
    if mime.eq_ignore_ascii_case("image/png")
        || mime.eq_ignore_ascii_case("image/jpeg")
        || has_ext(&["png", "jpg", "jpeg", "jfif"])
    {
        return Some(ImageKind::PngOrJpeg);
    }
    (mime
        .get(..6)
        .is_some_and(|s| s.eq_ignore_ascii_case("image/"))
        || has_ext(&[
            "gif", "webp", "avif", "bmp", "heic", "heif", "tif", "tiff", "svg", "ico", "apng",
            "jxl",
        ])
        || (mime.is_empty() && a["width"].is_u64() && a["height"].is_u64()))
    .then_some(ImageKind::Other)
}

pub(crate) struct ImageCandidate<'a> {
    pub id: &'a str,
    pub attachment: &'a Value,
    pub size: Result<usize, &'static str>,
}

/// Select from the source before filtering optional strings or truncating descriptors.
pub(crate) fn image_candidate(raw: &Value) -> Option<ImageCandidate<'_>> {
    let attachments = items(&raw["attachments"]);
    let mut counts = HashMap::new();
    for id in attachments.iter().filter_map(|a| a["id"].as_str()) {
        *counts.entry(id).or_insert(0_usize) += 1;
    }
    let mut first = None;
    for attachment in attachments {
        let Some(id) = id(&attachment["id"]).filter(|key| counts.get(key) == Some(&1)) else {
            continue;
        };
        let size = match (image_kind(attachment), attachment["size"].as_u64()) {
            (None, _) => continue,
            (Some(ImageKind::Other), _) => Err("unsupported"),
            (_, None | Some(0)) => Err("download_failed"),
            (_, Some(n)) if n > crate::media::MAX_SOURCE_BYTES as u64 => Err("too_large"),
            (_, Some(n)) => Ok(n as usize),
        };
        let candidate = ImageCandidate {
            id,
            attachment,
            size,
        };
        if size.is_ok() {
            return Some(candidate);
        }
        first.get_or_insert(candidate);
    }
    first
}

fn possible_edit(patch: &Value) -> bool {
    [
        "content",
        "components",
        "attachments",
        "sticker_items",
        "message_reference",
    ]
    .iter()
    .any(|k| patch.get(k).is_some())
        || !patch["edited_timestamp"].is_null()
        || patch.get("poll").is_some_and(|p| {
            p.is_null() || p.get("question").is_some() || p.get("answers").is_some()
        })
}

// An update is a patch. Only use it as a replacement when it supplies the
// required message fields used by projection. Optional fields may be absent.
fn complete_update(raw: &Value) -> bool {
    id(&raw["author"]["id"]).is_some()
        && raw["author"].get("bot").is_none_or(Value::is_boolean)
        && raw["type"].is_u64()
        && raw["timestamp"].is_string()
        && raw["content"].is_string()
        && raw.get("edited_timestamp").is_some()
        && raw["mention_everyone"].is_boolean()
        && raw["pinned"].is_boolean()
        && ["mentions", "mention_roles", "attachments", "embeds"]
            .iter()
            .all(|key| raw[key].is_array())
}

struct Intake<'a> {
    config: &'a Config,
    discord: &'a Discord,
    journal: &'a Journal,
    route: &'a Route,
    bot_id: &'a str,
    now: i64,
}

impl Intake<'_> {
    fn reaction(&self, kind: &str, raw: &Value) -> Result<()> {
        let Some(message) = id(&raw["message_id"]) else {
            return Ok(());
        };
        let apply = |change| self.journal.reaction(self.route, message, change, self.now);
        if kind == "MESSAGE_REACTION_REMOVE_ALL" {
            return apply(Change::Clear { key: None });
        }
        // A custom emoji can be renamed or deleted. Match it by ID alone.
        let key = match &raw["emoji"]["id"] {
            Value::Null => raw["emoji"]["name"].as_str().and_then(|name| {
                // Discord allows single regional indicators as voting options.
                if matches!(name.chars().next(), Some('🇦'..='🇿')) && name.chars().count() == 1
                {
                    Some(name)
                } else {
                    emojis::get(name).map(|e| e.as_str())
                }
            }),
            value => id(value),
        };
        let Some(key) = key else { return Ok(()) };
        if kind == "MESSAGE_REACTION_REMOVE_EMOJI" {
            return apply(Change::Clear { key: Some(key) });
        }
        let Some(user) = id(&raw["user_id"]).filter(|u| *u != self.bot_id) else {
            return Ok(());
        };
        let burst = match (raw.get("burst"), raw.get("type")) {
            (None, None) => false,
            (Some(Value::Bool(b)), None) => *b,
            (flag, Some(t))
                if matches!(t.as_u64(), Some(0 | 1)) && flag.is_none_or(|f| f == (t == 1)) =>
            {
                t == 1
            }
            _ => return Ok(()),
        };
        if kind == "MESSAGE_REACTION_REMOVE" {
            return apply(Change::Remove { user, key, burst });
        }
        let actor = &raw["member"]["user"];
        if kind != "MESSAGE_REACTION_ADD"
            || actor["id"] != user
            || actor.get("bot").is_some_and(|v| v != false)
            || actor.get("system").is_some_and(|v| v != false)
            || raw
                .get("message_author_id")
                .is_some_and(|v| v != self.bot_id)
        {
            return Ok(());
        }
        // Discord may omit the target author. Require our own receipt in
        // that case. Delivery independently checks the live REST author.
        if raw.get("message_author_id").is_none()
            && self.journal.post_author(self.route, message)?.as_deref() != Some(self.bot_id)
        {
            return Ok(());
        }
        let Some(emoji) = crate::message::emoji(&raw["emoji"], self.config) else {
            return Ok(());
        };
        if emoji["name"]
            .as_str()
            .is_some_and(|s| s.chars().count() > 32)
        {
            return Ok(());
        }
        apply(Change::Add {
            user,
            emoji,
            key,
            burst,
        })
    }

    fn delete(&self, message_id: &str) -> Result<()> {
        // Discord's ID-only deletes can name a webhook or another withheld
        // message. Only an admitted body in this chat establishes its origin.
        if let Some(author) = self.journal.admitted_author(self.route, message_id)? {
            self.minimal(message_id, Some(&author), None, "delete", None)
        } else {
            self.journal
                .note_unseen_delete(self.route, message_id, self.now)
        }
    }

    fn minimal(
        &self,
        message_id: &str,
        author: Option<&str>,
        state: Option<&str>,
        revision: &str,
        observed_edit: Option<&str>,
    ) -> Result<()> {
        let known = match author {
            Some(a) => Some(a.to_owned()),
            None => self.journal.author(self.route, message_id)?,
        };
        let mut body = json!({
            "v":1, "event":if state.is_some() {"update"} else {"delete"},
            "guild_id":self.route.guild_id, "channel_id":self.route.channel_id, "message_id":message_id,
            "is_owner_message":known.as_deref() == Some(&self.config.owner_user_id)
        });
        if let Some(author) = known {
            body["author_id"] = author.into();
        }
        if let Some(state) = state {
            body["context_state"] = state.into();
        }
        self.journal
            .enqueue_observed(self.route, revision, &body, observed_edit, self.now)
    }

    fn invalidate(
        &self,
        message_id: &str,
        author: Option<&str>,
        raw: &Value,
        state: &str,
    ) -> Result<()> {
        let revision = format!(
            "{state}:{}",
            author_revision_in_guild(raw, None, Some(&self.route.guild_id))
        );
        self.minimal(
            message_id,
            author,
            Some(state),
            &revision,
            crate::message::timestamp(&raw["edited_timestamp"]),
        )
    }

    fn message(&self, raw: &Value, message_id: &str, update: bool) -> Result<()> {
        let author = id(&raw["author"]["id"]);
        let projection =
            project_fields(raw, self.route, None, self.bot_id, self.config).and_then(|body| {
                let candidate = if author == Some(self.bot_id) {
                    None
                } else {
                    image_candidate(raw)
                };
                finish_projection(body, candidate.map(|c| c.id))
            });
        let Some(mut body) = projection else {
            let state = if raw["content"]
                .as_str()
                .is_some_and(|s| self.config.inbound_text(s).is_none())
            {
                "filtered"
            } else {
                "unavailable"
            };
            eprintln!("Discord message {message_id} {state}");
            if update {
                return self.invalidate(message_id, author, raw, state);
            }
            self.withdraw_notes(raw, message_id)?;
            if state == "filtered" && author == Some(self.bot_id) {
                // A blocked caption cannot hide positive evidence of a POST.
                // Verify the Discord identity and reference with the usual projection.
                let mut identity = raw.clone();
                identity["content"] = "".into();
                if let Some(verified) =
                    project(&identity, self.route, None, self.bot_id, self.config)
                {
                    let receipt = json!({"event":"posted", "context_state":"filtered",
                        "guild_id":self.route.guild_id, "channel_id":self.route.channel_id, "message_id":message_id,
                        "author_id":self.bot_id, "reply_to":verified["reply_to"]});
                    return self.record_post(raw, &receipt);
                }
            }
            return Ok(());
        };
        if !update && body["event"] == "posted" {
            return self.record_post(raw, &body);
        }
        let revision =
            author_revision_in_guild(raw, body["reply_to"].as_str(), Some(&self.route.guild_id));
        if update {
            body["event"] = "update".into();
        }
        self.journal.enqueue(self.route, &revision, &body, self.now)
    }

    fn withdraw_notes(&self, raw: &Value, message_id: &str) -> Result<()> {
        self.journal.withdraw_scratchpad_message(
            self.route,
            message_id,
            raw["edited_timestamp"].as_str(),
            self.now,
        )
    }

    fn record_post(&self, raw: &Value, body: &Value) -> Result<()> {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

        let send_id = raw["nonce"]
            .as_str()
            // Projection can omit contradictory bot and reference fields,
            // especially when only a filtered identity survives.
            .filter(|nonce| {
                nonce.len() == 22
                    && Discord::is_own_post(raw, self.route, self.bot_id, body["reply_to"].as_str())
            })
            .and_then(|nonce| URL_SAFE_NO_PAD.decode(nonce).ok())
            .and_then(|bytes| uuid::Uuid::from_slice(&bytes).ok())
            .map(|uuid| uuid.to_string());
        let revision =
            author_revision_in_guild(raw, body["reply_to"].as_str(), Some(&self.route.guild_id));
        self.journal.record_post_with_files(
            self.route,
            &revision,
            body,
            send_id.as_deref(),
            // The raw list, not the possibly filtered projection, proves uploads.
            raw.get("attachments"),
            self.now,
        )?;
        Ok(())
    }

    async fn edit(&self, patch: &Value, message_id: &str) -> Result<()> {
        if !possible_edit(patch) {
            return Ok(());
        }
        if complete_update(patch) {
            return self.message(patch, message_id, true);
        }
        // No raw base is kept across events or Gateway sessions. Refetch one
        // current message, and never fill missing fields with old text.
        let current = self.discord.fetch_live(self.route, message_id).await;
        if let Ok(raw) = current
            && raw["id"] == message_id
            && raw["channel_id"] == self.route.channel_id
            && raw
                .get("guild_id")
                .is_none_or(|g| g == &self.route.guild_id)
        {
            if !raw["webhook_id"].is_null() {
                return self.withdraw_notes(&raw, message_id);
            }
            return self.message(&raw, message_id, true);
        }
        eprintln!("Discord message {message_id} unavailable after edit");
        self.invalidate(message_id, id(&patch["author"]["id"]), patch, "unavailable")
    }
}

pub async fn run(
    config: Arc<Config>,
    discord: Arc<Discord>,
    journal: Arc<Journal>,
    mut rx: mpsc::Receiver<Dispatch>,
) -> Result<()> {
    while let Some(dispatch) = rx.recv().await {
        let raw = &dispatch.data;
        let Some(route) = raw["channel_id"]
            .as_str()
            .and_then(|c| config.routes.get(c))
        else {
            continue;
        };
        if raw["guild_id"] != route.guild_id || !valid_id(&dispatch.bot_id) {
            continue;
        }
        let intake = Intake {
            config: &config,
            discord: &discord,
            journal: &journal,
            route,
            bot_id: &dispatch.bot_id,
            now: SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_secs()
                .try_into()?,
        };
        let message_id = id(&raw["id"]);
        if !raw["webhook_id"].is_null() {
            if matches!(dispatch.kind.as_str(), "MESSAGE_CREATE" | "MESSAGE_UPDATE")
                && let Some(message_id) = message_id
            {
                intake.withdraw_notes(raw, message_id)?;
            }
            continue;
        }
        if dispatch.kind.starts_with("MESSAGE_REACTION_") {
            intake.reaction(&dispatch.kind, raw)?;
            continue;
        }
        if dispatch.kind == "MESSAGE_DELETE_BULK" {
            for message_id in items(&raw["ids"]).iter().filter_map(id) {
                intake.delete(message_id)?;
            }
            continue;
        }
        let Some(message_id) = message_id else {
            continue;
        };
        match dispatch.kind.as_str() {
            "MESSAGE_CREATE" => intake.message(raw, message_id, false)?,
            "MESSAGE_UPDATE" => intake.edit(raw, message_id).await?,
            "MESSAGE_DELETE" => intake.delete(message_id)?,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
