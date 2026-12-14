use super::{Discord, Failure, Result, Route, now_seconds, project, valid_id};
use crate::intake::author_revision_in_guild;
use crate::journal::{
    Journal,
    scratchpad::{Mutation, Note, valid_note_text},
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, hash_map::Entry};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

const LOOKUP_BUDGET: Duration = Duration::from_secs(2);
const CROSSPOST_OR_SNAPSHOT: u64 = 1 | 2 | (1 << 14);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Args<'a> {
    channel_id: &'a str,
    reply_to: &'a str,
    send_id: &'a str,
    note_id: &'a str,
    action: &'a str,
    kind: Option<&'a str>,
    text: Option<&'a str>,
    person_id: Option<&'a str>,
}

pub(crate) fn eligible_trigger(body: &Value) -> bool {
    body["event"] == "create"
        && body["author_is_bot"] == false
        && body["author_id"].as_str().is_some_and(valid_id)
        && body["message_id"].as_str().is_some_and(valid_id)
        && body["text"].is_string()
        && body.get("context_state").is_none()
        && body.get("reference_kind").is_none()
        && body.get("related_message_id").is_none()
        && body
            .get("flags")
            .is_none_or(|f| f.as_u64().is_some_and(|f| f & CROSSPOST_OR_SNAPSHOT == 0))
        && match body["type"].as_u64() {
            Some(0) => body["reply_to"].is_null(),
            Some(19) => body["reply_to"].as_str().is_some_and(valid_id),
            _ => false,
        }
}

pub(crate) fn participants(body: &Value) -> Vec<&str> {
    if !eligible_trigger(body) {
        return Vec::new();
    }
    let author = body["author_id"].as_str().expect("checked author");
    let mut people = vec![author];
    if body["type"] == 19
        && body["reply_context"]["state"] == "available"
        && let Some(parent) = body["reply_context"]["author_id"]
            .as_str()
            .filter(|p| valid_id(p))
        && parent != author
    {
        people.push(parent);
    }
    people
}

struct Human {
    author: String,
    revision: String,
    // Only a complete, admitted human parent from the scoped trigger response
    // can add a participant. Mentions and references alone cannot identify one.
    parent: Option<(String, String)>,
}

impl Discord {
    async fn scratchpad_source(
        &self,
        route: &Route,
        id: &str,
        bot: &str,
        deadline: Instant,
    ) -> Result<Human> {
        if !valid_id(id) {
            return Err(Failure::Invalid);
        }
        let raw = self.get_message(route, id, deadline).await?;
        if raw["id"] != id
            || raw["channel_id"] != route.channel_id
            || raw.get("guild_id").is_some_and(|g| g != &route.guild_id)
        {
            return Err(Failure::Forbidden);
        }
        let body = self.scratchpad_human(&raw, route, bot)?;
        let reply_to = body["reply_to"].as_str();
        let embedded = &raw["referenced_message"];
        let parent = reply_to.and_then(|target| {
            if body["reply_context"]["state"] != "available" || embedded["id"] != target {
                return None;
            }
            let parent = self.scratchpad_human(embedded, route, bot).ok()?;
            Some((target.to_owned(), parent["author_id"].as_str()?.to_owned()))
        });
        Ok(Human {
            author: body["author_id"]
                .as_str()
                .expect("checked author")
                .to_owned(),
            revision: author_revision_in_guild(&raw, reply_to, Some(&route.guild_id)),
            parent,
        })
    }

    fn scratchpad_human(&self, raw: &Value, route: &Route, bot: &str) -> Result<Value> {
        let body = project(raw, route, None, bot, &self.config).ok_or_else(|| {
            if !raw["webhook_id"].is_null()
                || raw["content"]
                    .as_str()
                    .is_some_and(|t| self.config.inbound_text(t).is_none())
            {
                Failure::Filtered
            } else {
                Failure::Unavailable
            }
        })?;
        // History can safely omit unsupported reference metadata. Do not use
        // such a row as evidence when storing or disclosing a note.
        if body["event"] != "create"
            || body["author_is_bot"] == true
            || raw["author"]["system"] == true
            || !matches!(raw["type"].as_u64(), Some(0 | 19))
            || body.get("reference_kind").is_some()
            || body.get("related_message_id").is_some()
            || raw["flags"]
                .as_u64()
                .is_some_and(|f| f & CROSSPOST_OR_SNAPSHOT != 0)
        {
            return Err(Failure::Filtered);
        }
        if !eligible_trigger(&body)
            || raw["author"].get("system").is_some_and(|v| !v.is_boolean())
            || raw.get("flags").is_some_and(|f| !f.is_u64())
            || raw
                .get("message_snapshots")
                .is_some_and(|s| s.as_array().is_none_or(|s| !s.is_empty()))
            || (raw["type"] == 0
                && (!raw["message_reference"].is_null() || !raw["referenced_message"].is_null()))
            || (!raw["referenced_message"].is_null()
                && raw["referenced_message"]["id"] != body["reply_to"])
        {
            return Err(Failure::Unavailable);
        }
        Ok(body)
    }

    pub(super) async fn change_note(
        &self,
        journal: &Journal,
        raw: &Value,
        deadline: Instant,
    ) -> Result<Value> {
        if ["kind", "text", "person_id"]
            .iter()
            .any(|k| raw.get(k).is_some_and(Value::is_null))
        {
            return Err(Failure::Invalid);
        }
        let args = Args::deserialize(raw).map_err(|_| Failure::Invalid)?;
        let route = self.route(args.channel_id)?;
        if !valid_id(args.reply_to) || args.person_id.is_some_and(|p| !valid_id(p)) {
            return Err(Failure::Invalid);
        }
        let send_id = Uuid::parse_str(args.send_id)
            .map_err(|_| Failure::Invalid)?
            .to_string();
        let note_id = Uuid::parse_str(args.note_id)
            .map_err(|_| Failure::Invalid)?
            .to_string();
        let change = match (args.action, args.kind, args.text, args.person_id) {
            ("add", Some(kind @ ("decision" | "open-question" | "note")), Some(text), person)
                if valid_note_text(text) =>
            {
                if !self.config.outgoing_allowed(text) {
                    return Err(Failure::Filtered);
                }
                Mutation::Add {
                    kind: kind.into(),
                    text: text.into(),
                    person_id: person.map(str::to_owned),
                }
            }
            ("pin", None, None, None) => Mutation::Pin,
            ("resolve", None, None, None) => Mutation::Resolve,
            _ => return Err(Failure::Invalid),
        };
        let expected_bot = journal
            .note_reply_author(route, args.reply_to, &send_id, now_seconds())
            .map_err(|_| Failure::Unavailable)?
            .ok_or(Failure::Unavailable)?;
        let bot = self.outbound_access(route, deadline).await?;
        if bot != expected_bot {
            return Err(Failure::Forbidden);
        }
        let source = self
            .scratchpad_source(route, args.reply_to, &bot, deadline)
            .await;
        if matches!(change, Mutation::Pin) {
            let note = journal
                .note_for_pin(route, &note_id, now_seconds())
                .map_err(|_| Failure::Unavailable)?
                .ok_or(Failure::Unavailable)?;
            if note.bot_id != bot {
                return Err(Failure::Forbidden);
            }
            if !self.config.outgoing_allowed(&note.text) {
                return Err(Failure::Filtered);
            }
            if note.source_message_id == args.reply_to {
                check_note_source(journal, route, &note, source.as_ref())?;
            } else {
                // A later confirmed reply may pin an earlier note. Check that
                // reply's admission before using it to inspect the other source.
                let trigger = source.as_ref().map_err(|_| Failure::Unavailable)?;
                if !journal
                    .target_matches(route, args.reply_to, &trigger.revision, now_seconds())
                    .map_err(|_| Failure::Unavailable)?
                    || journal
                        .admitted_author(route, args.reply_to)
                        .map_err(|_| Failure::Unavailable)?
                        .as_deref()
                        != Some(&trigger.author)
                {
                    return Err(Failure::Unavailable);
                }
                let original = self
                    .scratchpad_source(route, &note.source_message_id, &bot, deadline)
                    .await;
                check_note_source(journal, route, &note, original.as_ref())?;
            }
        }
        let source = source?;
        if args.person_id.is_some_and(|p| p != source.author) {
            return Err(Failure::Forbidden);
        }
        if Instant::now() >= deadline {
            return Err(Failure::Unavailable);
        }
        journal
            .apply_note(
                route,
                args.reply_to,
                &send_id,
                &note_id,
                &source.author,
                &source.revision,
                change,
                now_seconds(),
            )
            .map_err(|_| Failure::Unavailable)
    }

    pub(crate) async fn scratchpad_context(
        &self,
        journal: &Journal,
        route: &Route,
        trigger: &Value,
    ) -> Vec<Note> {
        let deadline = Instant::now() + LOOKUP_BUDGET;
        let people = participants(trigger);
        if people.is_empty()
            || self.config.routes.get(&route.channel_id) != Some(route)
            || trigger["guild_id"] != route.guild_id
            || trigger["channel_id"] != route.channel_id
        {
            return Vec::new();
        }
        let id = trigger["message_id"].as_str().expect("checked trigger ID");
        let position = id.parse::<u64>().expect("checked trigger ID");
        let Ok(mut notes) = journal.note_candidates(route, &people, now_seconds()) else {
            eprintln!("Could not load notes for channel {}", route.channel_id);
            return Vec::new();
        };
        notes.truncate(4); // Journal orders pinned notes first.
        notes.retain(|n| {
            n.source_message_id
                .parse::<u64>()
                .is_ok_and(|s| s < position)
                && self.config.outgoing_allowed(&n.text)
        });
        if notes.is_empty() {
            return Vec::new();
        }
        let check = async {
            let bot = self.outbound_access(route, deadline).await?;
            let current = self.scratchpad_source(route, id, &bot, deadline).await?;
            if current.author != people[0] {
                return Err(Failure::Unavailable);
            }
            let parent = current.parent.as_ref().filter(|(id, author)| {
                trigger["reply_to"] == *id && people.contains(&author.as_str())
            });
            let mut sources = HashMap::new();
            let mut admitted = Vec::new();
            for note in notes {
                if note.bot_id != bot
                    || note.person_id.as_deref().is_some_and(|p| {
                        p != current.author && parent.is_none_or(|(_, author)| p != author)
                    })
                {
                    continue;
                }
                let source = match sources.entry(note.source_message_id.clone()) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert(
                        self.scratchpad_source(route, &note.source_message_id, &bot, deadline)
                            .await,
                    ),
                };
                if check_note_source(journal, route, &note, source.as_ref()).is_ok() {
                    admitted.push(note);
                }
            }
            Ok(admitted)
        };
        match timeout_at(deadline, check).await {
            Ok(Ok(notes)) => notes,
            // Enrichment is optional. A failed or timed-out recheck must
            // leave delivery of the independently verified trigger available.
            Ok(Err(_)) | Err(_) => Vec::new(),
        }
    }
}

fn check_note_source(
    journal: &Journal,
    route: &Route,
    note: &Note,
    source: std::result::Result<&Human, &Failure>,
) -> Result<()> {
    match source {
        Ok(s) if s.author == note.source_author_id && s.revision == note.source_revision => {
            return Ok(());
        }
        Ok(_) | Err(Failure::Missing | Failure::Filtered) => {
            journal
                .withdraw_note_source(route, note, now_seconds())
                .map_err(|_| Failure::Unavailable)?;
        }
        Err(_) => {}
    }
    Err(Failure::Unavailable)
}
