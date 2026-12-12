//! Text-only Create Message. Only the owner of a durable reservation may POST.

use super::{
    Discord, Failure, REST_BYTES, Result, Route, StatusCode, now_seconds, project, rate_limit_wait,
    read_json, valid_id,
};
use crate::intake::{author_revision, has_image};
use crate::journal::Journal;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

const SUPPRESS_NOTIFICATIONS: u64 = 1 << 12;
const MAX_SUBSEQUENT: usize = 50;

type SendResult<T> = std::result::Result<T, Value>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendArgs<'a> {
    channel_id: &'a str,
    reply_to: &'a str,
    send_id: &'a str,
    text: &'a str,
}

fn refused(reason: &str) -> Value {
    json!({"state":"refused", "reason":reason})
}

fn unavailable(_: anyhow::Error) -> Value {
    Failure::Unavailable.response()
}

#[derive(PartialEq)]
enum Phase {
    Checking,
    RateLimited,
    Posting,
    Settled,
}

struct Attempt<'a> {
    journal: &'a Journal,
    route: &'a Route,
    parent: &'a str,
    send_id: String,
    phase: Phase,
}

impl Attempt<'_> {
    // A Gateway receipt can win while the HTTP response is missing or invalid.
    fn finish(&mut self, refusal: Value) -> Value {
        let outcome = if self.phase == Phase::Posting {
            json!({"state":"unknown"})
        } else {
            refusal
        };
        self.phase = Phase::Settled;
        match self
            .journal
            .finish_send(self.route, &self.send_id, &outcome, now_seconds())
        {
            Ok(stored) => stored,
            Err(_) => {
                eprintln!("Could not settle Discord send attempt.");
                outcome
            }
        }
    }

    fn target_state(&self) -> SendResult<&'static str> {
        self.journal
            .target_state(self.route, self.parent, now_seconds())
            .map_err(unavailable)
    }

    fn changed(&self) -> Value {
        match self.target_state() {
            Ok("active") => refused("stale"),
            Ok(state) => refused(state),
            Err(failure) => failure,
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let reason = match self.phase {
            Phase::Settled => return,
            Phase::Checking => "interrupted_before_post",
            Phase::RateLimited | Phase::Posting => "unavailable",
        };
        self.finish(refused(reason));
    }
}

struct ChannelAccess {
    bot: String,
    can_send: bool,
}

impl Discord {
    pub(super) async fn outbound_access(&self, route: &Route, deadline: Instant) -> Result<String> {
        Ok(self.channel_access(route, deadline).await?.bot)
    }

    async fn channel_access(&self, route: &Route, deadline: Instant) -> Result<ChannelAccess> {
        if self.route(&route.channel_id)? != route {
            return Err(Failure::Forbidden);
        }
        timeout_at(deadline, async {
            let bot = self.bot_with_content_access(deadline).await?;
            let channel = self.channel(route, deadline).await?;
            let permissions = self.history_permission(&channel, &bot, deadline).await?;
            const SEND_MESSAGES: u128 = 1 << 11;
            const SEND_MESSAGES_IN_THREADS: u128 = 1 << 38;
            let write = match channel["type"].as_u64() {
                Some(10..=12) => SEND_MESSAGES_IN_THREADS,
                _ => SEND_MESSAGES,
            };
            Ok(ChannelAccess {
                bot,
                can_send: permissions & write != 0,
            })
        })
        .await
        .map_err(|_| Failure::Unavailable)?
    }

    pub(super) async fn send_text(
        &self,
        journal: &Journal,
        args: &Value,
        deadline: Instant,
    ) -> Value {
        let Ok(args) = SendArgs::deserialize(args) else {
            return Failure::Invalid.response();
        };
        let route = match self.route(args.channel_id) {
            Ok(route) => route,
            Err(error) => return error.response(),
        };
        let Ok(uuid) = Uuid::parse_str(args.send_id) else {
            return Failure::Invalid.response();
        };
        if !valid_id(args.reply_to)
            || args.text.trim().is_empty()
            || args.text.chars().count() > 2000
        {
            return Failure::Invalid.response();
        }
        let access = match self.channel_access(route, deadline).await {
            Ok(access) => access,
            Err(error) => return error.response(),
        };
        if Instant::now() >= deadline {
            return Failure::Unavailable.response();
        }
        let mut digest = Sha256::new();
        serde_json::to_writer(
            &mut digest,
            &(
                &route.guild_id,
                args.channel_id,
                route.session_id.to_string(),
                args.reply_to,
                args.text,
            ),
        )
        .expect("serializing text arguments into a digest");
        let digest = format!("{:x}", digest.finalize());
        let send_id = uuid.to_string();
        match journal.reserve_send(route, args.reply_to, &send_id, &digest, now_seconds()) {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => (),
            Err(error) => return unavailable(error),
        }
        let mut attempt = Attempt {
            journal,
            route,
            parent: args.reply_to,
            send_id,
            phase: Phase::Checking,
        };
        // An earlier post remains a confirmed post after a filter change. Its
        // receipt is filtered by the command dispatcher under the current policy.
        if !self.config.outgoing_allowed(args.text) {
            return attempt.finish(Failure::Filtered.response());
        }
        let nonce = URL_SAFE_NO_PAD.encode(uuid.as_bytes());
        let run = self.post_text(&mut attempt, args.text, &nonce, access, deadline);
        match timeout_at(deadline, run).await {
            // Only a receipt linked to this reservation confirms the attempt.
            // If record_post found conflicting evidence the attempt is unknown.
            Ok(Ok(())) => attempt.finish(json!({"state":"unknown"})),
            Ok(Err(failure)) => attempt.finish(failure),
            Err(_) => attempt.finish(Failure::Unavailable.response()),
        }
    }

    async fn post_text(
        &self,
        attempt: &mut Attempt<'_>,
        text: &str,
        nonce: &str,
        mut access: ChannelAccess,
        deadline: Instant,
    ) -> SendResult<()> {
        let route = attempt.route;
        let path = format!("/channels/{}/messages", route.channel_id);
        let url = format!("{}{path}", self.base);
        let payload = json!({
            "content":text, "nonce": nonce, "enforce_nonce":true,
            "message_reference": {"type":0, "channel_id":route.channel_id, "message_id":attempt.parent, "fail_if_not_exists":true},
            "allowed_mentions":{"parse":[], "replied_user":false}, "flags":SUPPRESS_NOTIFICATIONS
        });
        loop {
            if !access.can_send {
                return Err(Failure::Forbidden.response());
            }
            let revision = self
                .fresh_trigger(attempt, &path, &access.bot, deadline)
                .await?;
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable.response());
            }
            if !attempt
                .journal
                .start_post(
                    route,
                    attempt.parent,
                    &attempt.send_id,
                    &revision,
                    now_seconds(),
                )
                .map_err(unavailable)?
            {
                return Err(attempt.changed());
            }
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable.response());
            }
            attempt.phase = Phase::Posting;
            let resp = self
                .client
                .post(&url)
                .json(&payload)
                .send()
                .await
                .map_err(|error| {
                    if error.is_connect() {
                        attempt.phase = Phase::Checking;
                    }
                    Failure::Unavailable.response()
                })?;
            let status = resp.status();
            if status == StatusCode::TOO_MANY_REQUESTS {
                // A restart during backoff must recover this definite rejection.
                // The next POST sets the dispatch marker again after preflight.
                attempt.phase = Phase::RateLimited;
                if !attempt
                    .journal
                    .post_rejected(route, &attempt.send_id, now_seconds())
                    .map_err(unavailable)?
                {
                    return Err(Failure::Unavailable.response());
                }
                rate_limit_wait(resp, deadline)
                    .await
                    .map_err(|e| e.response())?;
                access = self
                    .channel_access(route, deadline)
                    .await
                    .map_err(|e| e.response())?;
                continue;
            }
            if status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT {
                attempt.phase = Phase::Checking;
                let failure = match status {
                    StatusCode::BAD_REQUEST => Failure::Invalid,
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Failure::Forbidden,
                    _ => Failure::from_status(status),
                };
                return Err(failure.response());
            }
            if status != StatusCode::OK {
                return Err(Failure::Unavailable.response());
            }
            let raw = read_json(resp, REST_BYTES)
                .await
                .map_err(|e| e.response())?;
            let body = self
                .confirm_post(&raw, route, &access.bot, attempt.parent, nonce)
                .ok_or_else(|| Failure::Unavailable.response())?;
            attempt
                .journal
                .record_post(
                    route,
                    &author_revision(&raw, Some(attempt.parent)),
                    &body,
                    Some(&attempt.send_id),
                    now_seconds(),
                )
                .map_err(unavailable)?;
            return Ok(());
        }
    }

    async fn fresh_trigger(
        &self,
        attempt: &Attempt<'_>,
        path: &str,
        bot: &str,
        deadline: Instant,
    ) -> SendResult<String> {
        let state = attempt.target_state()?;
        if state != "active" {
            return Err(refused(state));
        }
        let route = attempt.route;
        let parent = attempt.parent;
        let raw = self
            .get_message(route, parent, deadline)
            .await
            .map_err(|e| match e {
                Failure::Missing => refused("deleted"),
                other => other.response(),
            })?;
        if raw["id"] != parent || !in_route(&raw, route) {
            return Err(Failure::Forbidden.response());
        }
        if !raw["webhook_id"].is_null()
            || raw["content"]
                .as_str()
                .is_some_and(|s| self.config.inbound_text(s).is_none())
        {
            return Err(Failure::Filtered.response());
        }
        let body = project(&raw, route, None, bot, &self.config)
            .ok_or_else(|| Failure::Unavailable.response())?;
        let author = body["author_id"]
            .as_str()
            .ok_or_else(|| Failure::Unavailable.response())?;
        if body["event"] != "create"
            || body["author_is_bot"] != false
            || !matches!(body["type"].as_u64(), Some(0 | 19))
            || attempt
                .journal
                .admitted_author(route, parent)
                .map_err(unavailable)?
                .as_deref()
                != Some(author)
        {
            return Err(Failure::Unavailable.response());
        }
        let revision = author_revision(&raw, body["reply_to"].as_str());
        if !attempt
            .journal
            .target_matches(route, parent, &revision, now_seconds())
            .map_err(unavailable)?
        {
            return Err(attempt.changed());
        }
        if has_image(&raw) {
            return Err(Failure::Unavailable.response());
        }
        let history = self
            .get(
                &format!("{path}?after={parent}&limit={}", MAX_SUBSEQUENT + 1),
                deadline,
            )
            .await
            .map_err(|e| e.response())?;
        self.check_subsequent(&history, route, parent, author, bot)?;
        Ok(revision)
    }

    fn check_subsequent(
        &self,
        history: &Value,
        route: &Route,
        parent: &str,
        author: &str,
        bot: &str,
    ) -> SendResult<()> {
        let gap = || refused("history_gap");
        let rows = history
            .as_array()
            .filter(|rows| rows.len() <= MAX_SUBSEQUENT)
            .ok_or_else(gap)?;
        let mut previous = parent.parse::<u64>().map_err(|_| gap())?;
        let mut stale = false;
        let mut visible = vec![];
        // Discord returns newest first, including for after=. Validate the full
        // window before using it as evidence that unrelated traffic can pass.
        for row in rows.iter().rev() {
            let id = row["id"].as_str().filter(|s| valid_id(s)).ok_or_else(gap)?;
            let snowflake = id.parse::<u64>().map_err(|_| gap())?;
            let sender = row["author"]["id"]
                .as_str()
                .filter(|s| valid_id(s))
                .ok_or_else(gap)?;
            if !in_route(row, route) || snowflake <= previous {
                return Err(gap());
            }
            previous = snowflake;
            if sender == author || reply_to(row, route, parent).ok_or_else(gap)? {
                stale = true;
                if project(row, route, None, bot, &self.config).is_some() {
                    visible.push(id);
                }
            }
        }
        if stale {
            let mut outcome = refused("stale");
            if !visible.is_empty() {
                outcome["message_ids"] = json!(visible);
            }
            return Err(outcome);
        }
        Ok(())
    }

    fn confirm_post(
        &self,
        raw: &Value,
        route: &Route,
        bot: &str,
        parent: &str,
        nonce: &str,
    ) -> Option<Value> {
        let id = raw["id"].as_str().filter(|s| valid_id(s))?;
        if !in_route(raw, route)
            || id.parse::<u64>().ok()? <= parent.parse::<u64>().ok()?
            || raw["author"]["id"] != bot
            || raw["author"].get("bot").is_some_and(|flag| flag != true)
            || !raw["webhook_id"].is_null()
            || reply_to(raw, route, parent) != Some(true)
            || raw.get("nonce").is_some_and(|v| !v.is_null() && v != nonce)
        {
            return None;
        }
        let text = raw["content"].as_str()?;
        if self.config.inbound_text(text).is_none() {
            return Some(json!({"v":1, "event":"posted", "guild_id":route.guild_id,
                "channel_id":route.channel_id, "message_id":id, "reply_to":parent, "author_id":bot,
                "type":19, "author_is_bot":true, "is_owner_message":bot == self.config.owner_user_id,
                "timestamp":crate::message::timestamp(&raw["timestamp"])?, "context_state":"filtered"}));
        }
        let body = project(raw, route, None, bot, &self.config)?;
        (body["reply_to"] == parent).then_some(body)
    }
}

fn in_route(raw: &Value, route: &Route) -> bool {
    raw["channel_id"] == route.channel_id
        && raw.get("guild_id").is_none_or(|g| g == &route.guild_id)
}

// A default reference on a type-19 message is a reply. Pin notices,
// forwards and references into another channel cannot answer this trigger.
// None means the record is incomplete or contradicts its own reference.
fn reply_to(raw: &Value, route: &Route, parent: &str) -> Option<bool> {
    if raw["type"].as_u64()? != 19 {
        return Some(false);
    }
    let reference = &raw["message_reference"];
    if reference["type"] == 1
        || raw["flags"].as_u64().is_some_and(|v| v & (1 << 14) != 0)
        || raw["message_snapshots"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Some(false);
    }
    if reference.get("type").is_some_and(|v| v != 0) {
        return None;
    }
    let source = reference["channel_id"].as_str().filter(|s| valid_id(s))?;
    let target = reference["message_id"].as_str().filter(|s| valid_id(s))?;
    if source != route.channel_id
        || target != parent
        || reference
            .get("guild_id")
            .is_some_and(|v| v != &route.guild_id)
    {
        return Some(false);
    }
    let embedded = &raw["referenced_message"];
    if embedded
        .get("channel_id")
        .is_some_and(|v| v != &route.channel_id)
        || embedded
            .get("guild_id")
            .is_some_and(|v| v != &route.guild_id)
        || embedded.get("id").is_some_and(|v| v != parent)
    {
        return None;
    }
    Some(true)
}

#[cfg(test)]
mod tests;
