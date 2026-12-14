//! Create Message. Only the owner of a durable reservation may read the VM or POST.

use super::{
    Discord, Failure, REST_BYTES, Result, Route, StatusCode, now_seconds, project, read_json,
    valid_id, wait_for_retry,
};
use crate::config::valid_vm_path;
use crate::intake::author_revision_in_guild;
use crate::journal::Journal;
use crate::media::{ImageError, PreparedImage};
use crate::vm_source::{InvalidImageSource, VmSource};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

mod proactive;

const SUPPRESS_NOTIFICATIONS: u64 = 1 << 12;
const MAX_SUBSEQUENT: usize = 50;
// Each permit covers the source download, validation, and clean upload bytes
// until the last POST completes, including a Discord rate-limit wait.
static IMAGE_STAGING: Semaphore = Semaphore::const_new(2);

type SendResult<T> = std::result::Result<T, Value>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendArgs<'a> {
    channel_id: &'a str,
    reply_to: &'a str,
    send_id: &'a str,
    #[serde(default)]
    text: &'a str,
    #[serde(borrow)]
    source: Option<Source<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source<'a> {
    vm_path: &'a str,
}

impl Source<'_> {
    fn in_scope(&self, channel: &str, parent: &str) -> bool {
        let prefix = format!("workspace/amused-discord/outbox/{channel}/{parent}/");
        valid_vm_path(self.vm_path)
            && self
                .vm_path
                .strip_prefix(&prefix)
                .is_some_and(|name| !name.contains('/'))
    }
}

struct StagedImage {
    image: PreparedImage,
    filename: &'static str,
    sha256: [u8; 32],
    revision: String,
    _permit: SemaphorePermit<'static>,
}

impl StagedImage {
    fn multipart(&self, payload: &Value) -> SendResult<Form> {
        let file = Part::bytes(self.image.bytes.clone())
            .file_name(self.filename)
            .mime_str(self.image.mime)
            .map_err(|_| Failure::Unavailable.response())?;
        let json = Part::text(payload.to_string())
            .mime_str("application/json")
            .map_err(|_| Failure::Unavailable.response())?;
        Ok(Form::new()
            .part("payload_json", json)
            .part("files[0]", file))
    }

    fn confirmed_by(&self, raw: &Value) -> bool {
        let Some([file]) = raw["attachments"].as_array().map(Vec::as_slice) else {
            return false;
        };
        file["id"].as_str().is_some_and(valid_id)
            && file["filename"] == self.filename
            && file["size"].as_u64() == Some(self.image.bytes.len() as u64)
            && (file["content_type"].is_null() || file["content_type"] == self.image.mime)
            && (file["width"].is_null() || file["width"] == self.image.width)
            && (file["height"].is_null() || file["height"] == self.image.height)
    }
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
    discord: &'a Discord,
    journal: &'a Journal,
    route: &'a Route,
    send_id: String,
    phase: Phase,
}

impl Attempt<'_> {
    fn settle(
        &mut self,
        result: std::result::Result<SendResult<()>, tokio::time::error::Elapsed>,
    ) -> Value {
        match result {
            // Only a receipt linked to this reservation confirms the attempt.
            Ok(Ok(())) => self.finish(json!({"state":"unknown"})),
            Ok(Err(failure)) => self.finish(failure),
            Err(_) => self.finish(Failure::Unavailable.response()),
        }
    }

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

    fn changed(&self, parent: &str) -> Value {
        match self.journal.target_state(self.route, parent, now_seconds()) {
            Ok("active") => refused("stale"),
            Ok(state) => refused(state),
            Err(error) => unavailable(error),
        }
    }

    fn rejected_dispatch(&mut self) -> SendResult<()> {
        self.phase = Phase::RateLimited;
        if self
            .journal
            .post_rejected(self.route, &self.send_id, now_seconds())
            .map_err(unavailable)?
        {
            Ok(())
        } else {
            Err(Failure::Unavailable.response())
        }
    }

    /// A 429 is the only response that permits a new dispatch. Clear the
    /// durable write marker before any wait on a confirmed-unsent request.
    async fn post(
        &mut self,
        request: reqwest::RequestBuilder,
        deadline: Instant,
        expires_at: Option<i64>,
    ) -> SendResult<Option<Value>> {
        if Instant::now() >= deadline {
            return Err(Failure::Unavailable.response());
        }
        if !self.discord.global_limit_clear() {
            self.rejected_dispatch()?;
            self.discord
                .wait_for_global_limit(deadline)
                .await
                .map_err(|e| e.response())?;
            return Ok(None); // Recheck freshness after the wait.
        }
        if expires_at.is_some_and(|expiry| now_seconds() >= expiry) {
            return Err(refused("expired"));
        }
        self.phase = Phase::Posting;
        let response = request.send().await.map_err(|error| {
            if error.is_connect() {
                self.phase = Phase::Checking;
            }
            Failure::Unavailable.response()
        })?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let observation = self.discord.observe_rate_limit(None, response, deadline);
            let reset = self.rejected_dispatch();
            // Read any body-only limit even when a Gateway receipt won the race.
            let delay = observation.await;
            reset?;
            wait_for_retry(delay.map_err(|e| e.response())?, deadline)
                .await
                .map_err(|e| e.response())?;
            return Ok(None);
        }
        if status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT {
            self.phase = Phase::Checking;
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
        read_json(response, REST_BYTES)
            .await
            .map(Some)
            .map_err(|e| e.response())
    }

    fn record(&self, raw: &Value, parent: Option<&str>, body: &Value) -> SendResult<()> {
        self.journal
            .record_post(
                self.route,
                &author_revision_in_guild(raw, parent, Some(&self.route.guild_id)),
                body,
                Some(&self.send_id),
                now_seconds(),
            )
            .map_err(unavailable)?;
        Ok(())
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

impl ChannelAccess {
    fn require_write(&self) -> SendResult<()> {
        if !self.can_send {
            return Err(Failure::Forbidden.response());
        }
        Ok(())
    }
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
            const ATTACH_FILES: u128 = 1 << 15;
            const SEND_MESSAGES_IN_THREADS: u128 = 1 << 38;
            let send = match channel["type"].as_u64() {
                Some(10..=12) => SEND_MESSAGES_IN_THREADS,
                _ => SEND_MESSAGES,
            };
            let required = send | ATTACH_FILES;
            Ok(ChannelAccess {
                bot,
                can_send: permissions & required == required,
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
        vm: Option<&dyn VmSource>,
    ) -> Value {
        if args.get("source").is_some_and(Value::is_null) {
            return Failure::Invalid.response();
        }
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
            || (args.source.is_none() && args.text.trim().is_empty())
            || args.text.chars().count() > 2000
            || args
                .source
                .as_ref()
                .is_some_and(|s| !s.in_scope(args.channel_id, args.reply_to))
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
        // Preserve reservations written by text-only versions of the provider.
        if let Some(source) = &args.source {
            serde_json::to_writer(&mut digest, source.vm_path)
                .expect("serializing the source path into a digest");
        }
        let digest = format!("{:x}", digest.finalize());
        let send_id = uuid.to_string();
        match journal.reserve_send(route, args.reply_to, &send_id, &digest, now_seconds()) {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => (),
            Err(error) => return unavailable(error),
        }
        let mut attempt = Attempt {
            discord: self,
            journal,
            route,
            send_id,
            phase: Phase::Checking,
        };
        // An earlier post remains a confirmed post after a filter change. Its
        // receipt is filtered by the command dispatcher under the current policy.
        if !self.config.outgoing_allowed(args.text) {
            return attempt.finish(Failure::Filtered.response());
        }
        let nonce = URL_SAFE_NO_PAD.encode(uuid.as_bytes());
        let run = self.post_reply(&mut attempt, &args, &nonce, access, deadline, vm);
        let result = timeout_at(deadline, run).await;
        attempt.settle(result)
    }

    async fn post_reply(
        &self,
        attempt: &mut Attempt<'_>,
        args: &SendArgs<'_>,
        nonce: &str,
        mut access: ChannelAccess,
        deadline: Instant,
        vm: Option<&dyn VmSource>,
    ) -> SendResult<()> {
        let route = attempt.route;
        let path = format!("/channels/{}/messages", route.channel_id);
        let url = format!("{}{path}", self.base);
        let payload = json!({
            "content":args.text, "nonce": nonce, "enforce_nonce":true,
            "message_reference": {"type":0, "channel_id":route.channel_id, "message_id":args.reply_to, "fail_if_not_exists":true},
            "allowed_mentions":{"parse":[], "replied_user":false}, "flags":SUPPRESS_NOTIFICATIONS
        });
        let staged = if let Some(source) = &args.source {
            access.require_write()?;
            let vm = vm.ok_or_else(|| Failure::Unavailable.response())?;
            let permit = IMAGE_STAGING
                .acquire()
                .await
                .expect("open staging semaphore");
            let revision = self
                .fresh_trigger(attempt.journal, route, args.reply_to, &access.bot, deadline)
                .await?;
            let bytes = vm.read(source.vm_path, deadline).await.map_err(|error| {
                if error.is::<InvalidImageSource>() {
                    Failure::Invalid.response()
                } else {
                    Failure::Unavailable.response()
                }
            })?;
            let image = crate::media::prepare(bytes, false)
                .await
                .map_err(|error| match error {
                    ImageError::DownloadFailed => Failure::Unavailable.response(),
                    ImageError::Unsupported | ImageError::TooLarge => Failure::Invalid.response(),
                })?;
            let filename = match image.mime {
                "image/png" => "image.png",
                "image/jpeg" => "image.jpg",
                _ => return Err(Failure::Invalid.response()),
            };
            let sha256 = Sha256::digest(&image.bytes).into();
            access = self
                .channel_access(route, deadline)
                .await
                .map_err(|e| e.response())?;
            Some(StagedImage {
                image,
                filename,
                sha256,
                revision,
                _permit: permit,
            })
        } else {
            None
        };
        loop {
            access.require_write()?;
            let revision = self
                .fresh_trigger(attempt.journal, route, args.reply_to, &access.bot, deadline)
                .await?;
            if staged.as_ref().is_some_and(|s| s.revision != revision) {
                return Err(refused("stale"));
            }
            let request = self.client.post(&url);
            let request = match &staged {
                Some(staged) => request.multipart(staged.multipart(&payload)?),
                None => request.json(&payload),
            };
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable.response());
            }
            if !attempt
                .journal
                .start_post(
                    route,
                    args.reply_to,
                    &attempt.send_id,
                    &revision,
                    staged.as_ref().map(|s| &s.sha256),
                    now_seconds(),
                )
                .map_err(unavailable)?
            {
                return Err(attempt.changed(args.reply_to));
            }
            let Some(raw) = attempt.post(request, deadline, None).await? else {
                access = self
                    .channel_access(route, deadline)
                    .await
                    .map_err(|e| e.response())?;
                continue;
            };
            if staged.as_ref().is_some_and(|s| !s.confirmed_by(&raw)) {
                return Err(Failure::Unavailable.response());
            }
            let body = self
                .confirm_post(&raw, route, &access.bot, Some(args.reply_to), nonce)
                .ok_or_else(|| Failure::Unavailable.response())?;
            if staged.is_some()
                && body["truncated_fields"].as_array().is_some_and(|fields| {
                    fields
                        .iter()
                        .any(|field| field == "text" || field == "attachments")
                })
            {
                return Err(Failure::Unavailable.response());
            }
            return attempt.record(&raw, Some(args.reply_to), &body);
        }
    }

    pub(super) async fn require_channel_write(
        &self,
        route: &Route,
        deadline: Instant,
    ) -> SendResult<()> {
        self.channel_access(route, deadline)
            .await
            .map_err(|e| e.response())?
            .require_write()
    }

    async fn fresh_trigger(
        &self,
        journal: &Journal,
        route: &Route,
        parent: &str,
        bot: &str,
        deadline: Instant,
    ) -> SendResult<String> {
        let state = journal
            .target_state(route, parent, now_seconds())
            .map_err(unavailable)?;
        if state != "active" {
            return Err(refused(state));
        }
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
            || journal
                .admitted_author(route, parent)
                .map_err(unavailable)?
                .as_deref()
                != Some(author)
        {
            return Err(Failure::Unavailable.response());
        }
        let revision =
            author_revision_in_guild(&raw, body["reply_to"].as_str(), Some(&route.guild_id));
        let state = journal
            .target_revision_state(route, parent, &revision, now_seconds())
            .map_err(unavailable)?;
        if state != "active" {
            return Err(refused(state));
        }
        let path = format!("/channels/{}/messages", route.channel_id);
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

    pub(crate) fn is_own_post(raw: &Value, route: &Route, bot: &str, parent: Option<&str>) -> bool {
        if !in_route(raw, route)
            || raw["author"]["id"] != bot
            || raw["author"].get("bot").is_some_and(|flag| flag != true)
            || !raw["webhook_id"].is_null()
        {
            return false;
        }
        let Some(parent) = parent else {
            return Self::is_standalone_text_post(raw);
        };
        let id = raw["id"].as_str().and_then(|id| id.parse::<u64>().ok());
        let embedded = &raw["referenced_message"];
        id.zip(parent.parse::<u64>().ok())
            .is_some_and(|(id, parent)| id > parent)
            && raw.get("flags").is_none_or(Value::is_u64)
            && raw
                .get("message_snapshots")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
            && (embedded.is_null() || embedded["id"] == parent)
            && reply_to(raw, route, parent) == Some(true)
    }

    fn confirm_post(
        &self,
        raw: &Value,
        route: &Route,
        bot: &str,
        parent: Option<&str>,
        nonce: &str,
    ) -> Option<Value> {
        let id = raw["id"].as_str().filter(|s| valid_id(s))?;
        // Discord can omit the nonce on the HTTP response to a reply.
        if !Self::is_own_post(raw, route, bot, parent)
            || ((parent.is_none() || !raw["nonce"].is_null()) && raw["nonce"] != nonce)
        {
            return None;
        }
        let text = raw["content"].as_str()?;
        if self.config.inbound_text(text).is_none() {
            return Some(json!({"v":1, "event":"posted", "guild_id":route.guild_id,
                "channel_id":route.channel_id, "message_id":id, "reply_to":parent, "author_id":bot,
                "type":raw["type"], "author_is_bot":true, "is_owner_message":bot == self.config.owner_user_id,
                "timestamp":crate::message::timestamp(&raw["timestamp"])?, "context_state":"filtered"}));
        }
        let body = project(raw, route, None, bot, &self.config)?;
        (body["reply_to"].as_str() == parent).then_some(body)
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
