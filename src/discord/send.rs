//! Create Message. Only the owner of a durable reservation may read the VM or POST.

use super::{
    Discord, Failure, REST_BYTES, Result, Route, StatusCode, now_seconds, project, read_json,
    valid_id, wait_for_retry,
};
use crate::config::valid_vm_path;
use crate::intake::author_revision_in_guild;
use crate::journal::{ExpectedFile, Journal, MAX_CONTEXT, PostDispatch, StagedUpload};
use crate::media::{ImageError, PreparedImage};
use crate::vm_source::{InvalidImageSource, VmSource};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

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
    reply_to: Option<&'a str>,
    send_id: &'a str,
    #[serde(borrow)]
    context_message_ids: Option<Vec<&'a str>>,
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
    fn in_scope(&self, channel: &str, outbox: &str) -> bool {
        let prefix = format!("workspace/amused-discord/outbox/{channel}/{outbox}/");
        valid_vm_path(self.vm_path)
            && self
                .vm_path
                .strip_prefix(&prefix)
                .is_some_and(|name| !name.contains('/'))
    }
}

#[derive(PartialEq, Eq)]
enum Command {
    Send,
    Post,
}

/// The visible reply parent is independent of the ordered freshness citations.
struct Draft<'a> {
    parent: Option<&'a str>,
    context: Vec<&'a str>,
    text: &'a str,
    image: Option<Source<'a>>,
}

impl<'a> Draft<'a> {
    fn parse(args: SendArgs<'a>, command: Command, send_id: &str) -> Option<Self> {
        let parent = args.reply_to;
        if parent.is_some_and(|p| !valid_id(p)) {
            return None;
        }
        let mut context = match args.context_message_ids {
            Some(ids) if ids.is_empty() => return None,
            Some(ids) => ids,
            None if command == Command::Send => vec![parent?],
            None => vec![],
        };
        if context.len() > MAX_CONTEXT || !context.iter().all(|id| valid_id(id)) {
            return None;
        }
        context.sort_unstable_by_key(|id| id.parse::<u64>().expect("checked Discord ID"));
        // valid_id excludes leading zeros, so equal IDs are equal strings.
        if context.windows(2).any(|pair| pair[0] == pair[1])
            || (command == Command::Send && parent.is_some_and(|p| !context.contains(&p)))
        {
            return None;
        }
        let outbox = parent
            .or_else(|| context.last().copied())
            .unwrap_or(send_id);
        if (args.source.is_none() && args.text.trim().is_empty())
            || args.text.chars().count() > 2000
            || args
                .source
                .as_ref()
                .is_some_and(|s| !s.in_scope(args.channel_id, outbox))
        {
            return None;
        }
        Some(Self {
            parent,
            context,
            text: args.text,
            image: args.source,
        })
    }

    fn digest(&self, route: &Route) -> String {
        let mut digest = Sha256::new();
        let session = route.session_id.to_string();
        let channel = &route.channel_id;
        // A direct reply citing only its parent must replay older reservations.
        match self
            .parent
            .filter(|parent| self.context.as_slice() == [*parent])
        {
            Some(parent) => serde_json::to_writer(
                &mut digest,
                &(&route.guild_id, channel, &session, parent, self.text),
            ),
            None => serde_json::to_writer(
                &mut digest,
                &(
                    &route.guild_id,
                    channel,
                    &session,
                    "context",
                    self.parent,
                    &self.context,
                    self.text,
                ),
            ),
        }
        .expect("serializing text arguments into a digest");
        if let Some(source) = &self.image {
            serde_json::to_writer(&mut digest, source.vm_path)
                .expect("serializing the source path into a digest");
        }
        format!("{:x}", digest.finalize())
    }
}

struct StagedImage {
    image: PreparedImage,
    upload: StagedUpload,
    revisions: Vec<String>,
    _permit: SemaphorePermit<'static>,
}

impl StagedImage {
    fn multipart(&self, payload: &Value) -> SendResult<Form> {
        let file = Part::bytes(self.image.bytes.clone())
            .file_name(self.upload.file.filename.clone())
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
        matches!(raw["attachments"].as_array().map(Vec::as_slice),
            Some([file]) if self.upload.file.proven_by(file))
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
    Posting(i64),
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
        let (outcome, dispatched_us) = match self.phase {
            Phase::Posting(start) => (json!({"state":"unknown"}), start),
            _ => (refusal, crate::now_micros()),
        };
        self.phase = Phase::Settled;
        match self.journal.finish_attempt(
            self.route,
            &self.send_id,
            &outcome,
            now_seconds(),
            dispatched_us,
        ) {
            Ok(stored) => stored,
            Err(_) => {
                eprintln!("Could not settle Discord send attempt.");
                outcome
            }
        }
    }

    fn changed(&self, sources: &[&str]) -> Value {
        for source in sources {
            match self.journal.target_state(self.route, source, now_seconds()) {
                Ok("active") => (),
                Ok(state) => return refused(state),
                Err(error) => return unavailable(error),
            }
        }
        refused("stale")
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
        // The durable commit can itself block past the earliest citation.
        if expires_at.is_some_and(|expiry| now_seconds() >= expiry) {
            return Err(refused("expired"));
        }
        self.phase = Phase::Posting(crate::now_micros());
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
            .record_post_with_files(
                self.route,
                &author_revision_in_guild(raw, parent, Some(&self.route.guild_id)),
                body,
                Some(&self.send_id),
                raw.get("attachments"),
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
            Phase::RateLimited | Phase::Posting(_) => "unavailable",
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
        self.create_message(journal, args, deadline, vm, Command::Send)
            .await
    }

    pub(super) async fn post_text(
        &self,
        journal: &Journal,
        args: &Value,
        deadline: Instant,
        vm: Option<&dyn VmSource>,
    ) -> Value {
        self.create_message(journal, args, deadline, vm, Command::Post)
            .await
    }

    async fn create_message(
        &self,
        journal: &Journal,
        args: &Value,
        deadline: Instant,
        vm: Option<&dyn VmSource>,
        command: Command,
    ) -> Value {
        if ["source", "reply_to", "context_message_ids"]
            .iter()
            .any(|key| args.get(key).is_some_and(Value::is_null))
        {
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
        let send_id = uuid.to_string();
        let Some(draft) = Draft::parse(args, command, &send_id) else {
            return Failure::Invalid.response();
        };
        let access = match self.channel_access(route, deadline).await {
            Ok(access) => access,
            Err(error) => return error.response(),
        };
        if Instant::now() >= deadline {
            return Failure::Unavailable.response();
        }
        match journal.reserve_context_send(
            route,
            draft.parent,
            &draft.context,
            &send_id,
            &draft.digest(route),
            now_seconds(),
        ) {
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
        if !self.config.outgoing_allowed(draft.text) {
            return attempt.finish(Failure::Filtered.response());
        }
        let nonce = URL_SAFE_NO_PAD.encode(uuid.as_bytes());
        let run = self.dispatch_message(&mut attempt, &draft, &nonce, access, deadline, vm);
        let result = timeout_at(deadline, run).await;
        attempt.settle(result)
    }

    async fn dispatch_message(
        &self,
        attempt: &mut Attempt<'_>,
        draft: &Draft<'_>,
        nonce: &str,
        mut access: ChannelAccess,
        deadline: Instant,
        vm: Option<&dyn VmSource>,
    ) -> SendResult<()> {
        let route = attempt.route;
        let sources = &draft.context;
        let path = format!("/channels/{}/messages", route.channel_id);
        let url = format!("{}{path}", self.base);
        let mut payload = json!({
            "content":draft.text, "nonce": nonce, "enforce_nonce":true,
            "allowed_mentions":{"parse":[]}, "flags":SUPPRESS_NOTIFICATIONS
        });
        if let Some(parent) = draft.parent {
            payload["message_reference"] = json!({"type":0, "channel_id":route.channel_id,
                "message_id":parent, "fail_if_not_exists":true});
            payload["allowed_mentions"]["replied_user"] = false.into();
        }
        let staged = if let Some(source) = &draft.image {
            access.require_write()?;
            let vm = vm.ok_or_else(|| Failure::Unavailable.response())?;
            let permit = IMAGE_STAGING
                .acquire()
                .await
                .expect("open staging semaphore");
            let revisions = self
                .fresh_context(attempt.journal, route, sources, &access.bot, deadline)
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
            let upload = StagedUpload {
                sha256: Sha256::digest(&image.bytes).into(),
                file: ExpectedFile {
                    filename: filename.into(),
                    content_type: image.mime.into(),
                    size: image.bytes.len() as u64,
                    width: image.width,
                    height: image.height,
                },
            };
            access = self
                .channel_access(route, deadline)
                .await
                .map_err(|e| e.response())?;
            Some(StagedImage {
                image,
                upload,
                revisions: revisions
                    .into_iter()
                    .map(|(_, revision)| revision)
                    .collect(),
                _permit: permit,
            })
        } else {
            None
        };
        loop {
            access.require_write()?;
            let revisions = self
                .fresh_context(attempt.journal, route, sources, &access.bot, deadline)
                .await?;
            if staged
                .as_ref()
                .is_some_and(|s| !s.revisions.iter().eq(revisions.iter().map(|(_, r)| r)))
            {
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
            let expires_at = match attempt
                .journal
                .dispatch_post(
                    route,
                    &attempt.send_id,
                    &revisions,
                    staged.as_ref().map(|s| &s.upload),
                    self.config.post_rate_limit_per_minute(&route.channel_id),
                    crate::now_micros,
                )
                .map_err(unavailable)?
            {
                PostDispatch::Ready(expires_at) => expires_at,
                PostDispatch::Changed => return Err(attempt.changed(sources)),
                PostDispatch::RateLimited => return Err(refused("rate_limited")),
            };
            let Some(raw) = attempt.post(request, deadline, expires_at).await? else {
                access = self
                    .channel_access(route, deadline)
                    .await
                    .map_err(|e| e.response())?;
                continue;
            };
            let confirmed = match &staged {
                Some(staged) => staged.confirmed_by(&raw),
                None => raw
                    .get("attachments")
                    .is_none_or(|files| files.as_array().is_some_and(Vec::is_empty)),
            };
            if !confirmed {
                return Err(Failure::Unavailable.response());
            }
            let body = self
                .confirm_post(&raw, route, &access.bot, draft.parent, nonce)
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
            return attempt.record(&raw, draft.parent, &body);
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

    /// Verify every cited source and the activity after the oldest one.
    /// Returns each source's current revision in `sources` order.
    async fn fresh_context<'c>(
        &self,
        journal: &Journal,
        route: &Route,
        sources: &[&'c str],
        bot: &str,
        deadline: Instant,
    ) -> SendResult<Vec<(&'c str, String)>> {
        let Some(&oldest) = sources.first() else {
            return Ok(Vec::new());
        };
        for source in sources {
            let state = journal
                .target_state(route, source, now_seconds())
                .map_err(unavailable)?;
            if state != "active" {
                return Err(refused(state));
            }
        }
        let raw = self
            .get_message(route, oldest, deadline)
            .await
            .map_err(|e| match e {
                Failure::Missing => refused("deleted"),
                other => other.response(),
            })?;
        let mut cited = HashMap::new();
        let mut revisions = Vec::with_capacity(sources.len());
        let (author, revision) = self.verified_source(journal, route, oldest, &raw, bot)?;
        cited.insert(oldest, author);
        revisions.push((oldest, revision));
        let path = format!("/channels/{}/messages", route.channel_id);
        let history = self
            .get(
                &format!("{path}?after={oldest}&limit={}", MAX_SUBSEQUENT + 1),
                deadline,
            )
            .await
            .map_err(|e| e.response())?;
        let rows = subsequent_rows(&history, route, oldest)?;
        // A complete window after the oldest source contains every newer
        // source. One that is absent no longer exists in this channel.
        for &source in &sources[1..] {
            let raw = rows
                .iter()
                .find(|row| row["id"] == source)
                .ok_or_else(|| refused("deleted"))?;
            let (author, revision) = self.verified_source(journal, route, source, raw, bot)?;
            cited.insert(source, author);
            revisions.push((source, revision));
        }
        // Muse's earlier confirmed parts of this conversation. A reply to one
        // of them is new input even when its author is not cited.
        let mut targets: Vec<&str> = rows
            .iter()
            .filter_map(|row| reference_target(row, route).flatten())
            .filter(|target| !cited.contains_key(target))
            .collect();
        targets.sort_unstable();
        targets.dedup();
        let parts = journal
            .conversation_posts(route, bot, &targets, sources)
            .map_err(unavailable)?;
        let parts: HashSet<&str> = parts.iter().map(String::as_str).collect();
        self.check_activity(&rows, route, &cited, &parts, bot)?;
        Ok(revisions)
    }

    /// Each source must still match its admission and current author policy.
    /// Returns its author and current revision.
    fn verified_source(
        &self,
        journal: &Journal,
        route: &Route,
        id: &str,
        raw: &Value,
        bot: &str,
    ) -> SendResult<(String, String)> {
        if raw["id"] != id || !in_route(raw, route) {
            return Err(Failure::Forbidden.response());
        }
        if !raw["webhook_id"].is_null()
            || raw["content"]
                .as_str()
                .is_some_and(|s| self.config.inbound_text(s).is_none())
        {
            return Err(Failure::Filtered.response());
        }
        let body = crate::message::project_fields(raw, route, None, bot, &self.config)
            .and_then(|body| crate::message::finish_projection(body, None))
            .ok_or_else(|| Failure::Unavailable.response())?;
        let author = body["author_id"]
            .as_str()
            .ok_or_else(|| Failure::Unavailable.response())?;
        if body["event"] != "create"
            || (body["author_is_bot"] == true && body["is_agent_trigger"] != true)
            || !matches!(body["type"].as_u64(), Some(0 | 19))
            || journal
                .admitted_author(route, id)
                .map_err(unavailable)?
                .as_deref()
                != Some(author)
        {
            return Err(Failure::Unavailable.response());
        }
        if journal.target_is_bot(route, id).map_err(unavailable)? != body["author_is_bot"].as_bool()
        {
            return Err(refused("stale"));
        }
        let revision =
            author_revision_in_guild(raw, body["reply_to"].as_str(), Some(&route.guild_id));
        let state = journal
            .target_revision_state(route, id, &revision, now_seconds())
            .map_err(unavailable)?;
        if state != "active" {
            return Err(refused(state));
        }
        Ok((author.to_owned(), revision))
    }

    /// Later messages from a cited author, replies under a cited source, and
    /// replies under Muse's confirmed `parts` of this conversation are new
    /// input the draft has not accounted for unless they are cited
    /// themselves. A genuine own post is the bot's earlier output, not input.
    fn check_activity(
        &self,
        rows: &[&Value],
        route: &Route,
        cited: &HashMap<&str, String>,
        parts: &HashSet<&str>,
        bot: &str,
    ) -> SendResult<()> {
        let gap = || refused("history_gap");
        let mut first_by_author: HashMap<&str, u64> = HashMap::new();
        for (id, author) in cited {
            let snowflake = id.parse::<u64>().map_err(|_| gap())?;
            first_by_author
                .entry(author.as_str())
                .and_modify(|first| *first = (*first).min(snowflake))
                .or_insert(snowflake);
        }
        let mut stale = false;
        let mut visible = vec![];
        for row in rows {
            let id = row["id"].as_str().ok_or_else(gap)?;
            if cited.contains_key(id) {
                continue;
            }
            let snowflake = id.parse::<u64>().map_err(|_| gap())?;
            let sender = row["author"]["id"].as_str().ok_or_else(gap)?;
            let parent = match reference_target(row, route).ok_or_else(gap)? {
                Some(target) if cited.contains_key(target) || parts.contains(target) => {
                    if !embedded_reference_matches(row, route, target) {
                        return Err(gap());
                    }
                    Some(target)
                }
                _ => None,
            };
            let later = first_by_author
                .get(sender)
                .is_some_and(|first| snowflake > *first);
            if !later && parent.is_none() {
                continue;
            }
            if sender == bot && Self::is_own_post(row, route, bot, parent) {
                continue;
            }
            stale = true;
            if project(row, route, None, bot, &self.config).is_some() {
                visible.push(id);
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

    /// A standalone receipt carries nonblank text, one upload, or both.
    pub(crate) fn is_standalone_post(raw: &Value) -> bool {
        const CROSSPOST_OR_SNAPSHOT: u64 = 1 | 2 | (1 << 14);
        let attachments = match raw.get("attachments") {
            None => &[][..],
            Some(Value::Array(files)) => files,
            Some(_) => return false,
        };
        let Some(text) = raw["content"].as_str() else {
            return false;
        };
        let valid_content = match attachments {
            [] => !text.trim().is_empty(),
            [file] => file["id"].as_str().is_some_and(valid_id),
            _ => false,
        };
        raw["type"] == 0
            && valid_content
            && raw["author"].get("bot").is_none_or(|flag| flag == true)
            && raw["message_reference"].is_null()
            && raw["referenced_message"].is_null()
            && raw["poll"].is_null()
            && ["message_snapshots", "components", "sticker_items"]
                .iter()
                .all(|key| {
                    raw.get(key)
                        .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
                })
            && raw
                .get("flags")
                .is_none_or(|v| v.as_u64().is_some_and(|f| f & CROSSPOST_OR_SNAPSHOT == 0))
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
            return Self::is_standalone_post(raw);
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

/// Validate a complete window after `after`, oldest first. Discord returns
/// newest first, including for after=. Validate the full window before using
/// it as evidence that unrelated traffic can pass.
fn subsequent_rows<'h>(
    history: &'h Value,
    route: &Route,
    after: &str,
) -> SendResult<Vec<&'h Value>> {
    let gap = || refused("history_gap");
    let rows = history
        .as_array()
        .filter(|rows| rows.len() <= MAX_SUBSEQUENT)
        .ok_or_else(gap)?;
    let mut previous = after.parse::<u64>().map_err(|_| gap())?;
    let mut ordered = Vec::with_capacity(rows.len());
    for row in rows.iter().rev() {
        let id = row["id"].as_str().filter(|s| valid_id(s)).ok_or_else(gap)?;
        let snowflake = id.parse::<u64>().map_err(|_| gap())?;
        row["author"]["id"]
            .as_str()
            .filter(|s| valid_id(s))
            .ok_or_else(gap)?;
        if !in_route(row, route) || snowflake <= previous {
            return Err(gap());
        }
        previous = snowflake;
        ordered.push(row);
    }
    Ok(ordered)
}

// A default reference on a type-19 message is a reply. Pin notices,
// forwards and references into another channel cannot answer this trigger.
// None means the record is incomplete or contradicts its own reference.
fn reply_to(raw: &Value, route: &Route, parent: &str) -> Option<bool> {
    match reference_target(raw, route)? {
        Some(target) if target == parent => {
            embedded_reference_matches(raw, route, parent).then_some(true)
        }
        _ => Some(false),
    }
}

/// The same-channel message a reply answers, `Some(None)` for anything else,
/// or None for an incomplete reference.
fn reference_target<'r>(raw: &'r Value, route: &Route) -> Option<Option<&'r str>> {
    if raw["type"].as_u64()? != 19 {
        return Some(None);
    }
    let reference = &raw["message_reference"];
    if reference["type"] == 1
        || raw["flags"].as_u64().is_some_and(|v| v & (1 << 14) != 0)
        || raw["message_snapshots"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Some(None);
    }
    if reference.get("type").is_some_and(|v| v != 0) {
        return None;
    }
    let source = reference["channel_id"].as_str().filter(|s| valid_id(s))?;
    let target = reference["message_id"].as_str().filter(|s| valid_id(s))?;
    if source != route.channel_id
        || reference
            .get("guild_id")
            .is_some_and(|v| v != &route.guild_id)
    {
        return Some(None);
    }
    Some(Some(target))
}

fn embedded_reference_matches(raw: &Value, route: &Route, parent: &str) -> bool {
    let embedded = &raw["referenced_message"];
    !(embedded
        .get("channel_id")
        .is_some_and(|v| v != &route.channel_id)
        || embedded
            .get("guild_id")
            .is_some_and(|v| v != &route.guild_id)
        || embedded.get("id").is_some_and(|v| v != parent))
}

#[cfg(test)]
mod tests;
