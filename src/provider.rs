mod activity;

use crate::{
    config::{Config, Route, SKILL_FILE},
    discord::{
        DeliveryView, Discord,
        scratchpad::{eligible_trigger, participants},
    },
    gateway::{self, Dispatch, GatewayControl},
    intake,
    journal::{Delivery, Journal, scratchpad::Note},
    message::ascii_json_len,
    now_seconds as unix_seconds,
};
use amused_sdk::{
    BoxFuture, ChatSendError, Client, CommandSpec, Connection, InvokeRequest, ParamSpec, Provider,
    ProviderDescription, RpcError, TransferError, TransferOpenParams,
};
use anyhow::{Context, Result, anyhow, bail};
use futures_util::future::try_join_all;
use rand::Rng;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Semaphore, mpsc},
    time::{Instant, sleep},
};

const SKILL: &[u8] = include_bytes!("../skills/amused-discord/SKILL.md");
const COMMAND_TIMEOUT_MS: u64 = 30_000;
const MAX_DELIVERIES: usize = 8;
const MAX_PROACTIVE_CHECKS: usize = 8;

struct ProviderSession {
    discord: Arc<Discord>,
    journal: Arc<Journal>,
    skill_installed: Arc<AtomicBool>,
}

fn catalog() -> ProviderDescription {
    let channel = ParamSpec::new("string", "Destination Discord channel or thread ID.");
    let cursor = ParamSpec::new("string", "Continuation returned by this command.");
    let limit = ParamSpec::new(
        "integer",
        "Maximum entries to inspect, 1 to 50. The default is 20. Follow the cursor even on an empty page.",
    );
    let mut channels =
        CommandSpec::new("List accessible channels and threads configured for this provider.");
    channels.optional = BTreeMap::from([
        ("cursor".into(), cursor.clone()),
        ("limit".into(), limit.clone()),
    ]);
    let mut read =
        CommandSpec::new("Read a page of filtered channel history, oldest first within the page.");
    read.required.insert("channel_id".into(), channel.clone());
    let parent = ParamSpec::new(
        "string",
        "Discord ID of the live human message being answered.",
    );
    let message = ParamSpec::new(
        "string",
        "Discord ID of a recorded bot post in this channel.",
    );
    let text = ParamSpec::new("string", "Reply text, up to 2,000 characters.");
    read.optional = BTreeMap::from([
        ("cursor".into(), cursor),
        ("limit".into(), limit),
        (
            "reply_to".into(),
            ParamSpec::new(
                "string",
                "Return the trigger and its journaled reply attempts and posts.",
            ),
        ),
    ]);
    let send_ids = BTreeMap::from([
        ("channel_id".into(), channel.clone()),
        (
            "send_id".into(),
            ParamSpec::new(
                "string",
                "Stable UUID for one Discord post. Give each follow-up a new UUID.",
            ),
        ),
    ]);
    let mut scratchpad = CommandSpec::new(
        "Add, pin or resolve a local note after a confirmed send grounded in the cited human message.",
    );
    scratchpad.required = send_ids.clone();
    scratchpad.required.extend([
        ("reply_to".into(), parent),
        (
            "note_id".into(),
            ParamSpec::new("string", "Stable caller-chosen UUID for this note."),
        ),
        (
            "action".into(),
            ParamSpec::new("string", "One of add, pin or resolve."),
        ),
    ]);
    scratchpad.optional = BTreeMap::from([
        (
            "kind".into(),
            ParamSpec::new(
                "string",
                "Required for add. One of decision, open-question or note.",
            ),
        ),
        (
            "text".into(),
            ParamSpec::new(
                "string",
                "Required for add. One line of up to 300 Unicode characters.",
            ),
        ),
        (
            "person_id".into(),
            ParamSpec::new(
                "string",
                "For a personal add, the Discord ID of the source author. Omit for channel scope.",
            ),
        ),
    ]);
    let mut send = CommandSpec::new(
        "Post to the room or reply to a person using recent live conversation. Supply context_message_ids, reply_to, or both. Follow-ups can reuse the same human context.",
    );
    send.required = send_ids;
    send.optional = BTreeMap::from([
        (
            "reply_to".into(),
            ParamSpec::new(
                "string",
                "Attach a Discord reply to this human message. Omit to address the room. If context_message_ids is supplied, it must include this ID.",
            ),
        ),
        (
            "context_message_ids".into(),
            ParamSpec::new(
                "array",
                "One to 50 distinct live human message IDs in this channel. Defaults to the single reply_to ID.",
            ),
        ),
        ("text".into(), text.clone()),
        (
            "source".into(),
            ParamSpec::new(
                "object",
                "Image source with vm_path under workspace/amused-discord/outbox/<channel_id>/<message_id>/. Use reply_to or, for a room post, the newest cited ID.",
            ),
        ),
    ]);
    let mut proactive = CommandSpec::new(
        "Post one standalone text message using a live opportunity from this channel's side chat.",
    );
    proactive.required = BTreeMap::from([
        ("channel_id".into(), channel.clone()),
        (
            "opportunity_id".into(),
            ParamSpec::new("string", "UUID from the proactive_opportunity event."),
        ),
        (
            "text".into(),
            ParamSpec::new("string", "Message text, up to 2,000 characters."),
        ),
    ]);
    let mut edit =
        CommandSpec::new("Edit the text of a recorded bot post and preserve its attachments.");
    edit.required = BTreeMap::from([
        ("channel_id".into(), channel.clone()),
        ("message_id".into(), message.clone()),
        ("text".into(), text),
    ]);
    let mut delete = CommandSpec::new("Delete a recorded bot post in this channel.");
    delete.required = BTreeMap::from([
        ("channel_id".into(), channel.clone()),
        ("message_id".into(), message),
    ]);
    let mut fetch = CommandSpec::new(
        "Copy one attachment from a visible Discord message to the Muse VM. Omit attachment_id to fetch all uploads on that message and get individual results.",
    );
    fetch.required = BTreeMap::from([
        ("channel_id".into(), channel.clone()),
        (
            "message_id".into(),
            ParamSpec::new("string", "Discord message ID in this channel."),
        ),
    ]);
    fetch.optional.insert(
        "attachment_id".into(),
        ParamSpec::new("string", "Discord attachment ID from the message."),
    );
    let mut react = CommandSpec::new("Add one normal reaction as the bot to a visible message.");
    react.required = BTreeMap::from([
        ("channel_id".into(), channel),
        (
            "message_id".into(),
            ParamSpec::new("string", "Discord message ID in this channel."),
        ),
        (
            "emoji".into(),
            ParamSpec::new(
                "string",
                "One Unicode emoji or custom emoji in name:id form.",
            ),
        ),
    ]);
    for spec in [
        &mut channels,
        &mut read,
        &mut react,
        &mut scratchpad,
        &mut send,
        &mut proactive,
        &mut edit,
        &mut delete,
        &mut fetch,
    ] {
        spec.timeout_ms = Some(COMMAND_TIMEOUT_MS);
    }
    ProviderDescription {
        commands: BTreeMap::from([
            ("discord.list_channels".into(), channels),
            ("discord.read".into(), read),
            ("discord.react".into(), react),
            ("discord.scratchpad".into(), scratchpad),
            ("discord.send".into(), send),
            ("discord.post_proactive".into(), proactive),
            ("discord.edit".into(), edit),
            ("discord.delete".into(), delete),
            ("discord.fetch_attachment".into(), fetch),
        ]),
    }
}

impl Provider for ProviderSession {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            if self.skill_installed.load(Ordering::Acquire) {
                Ok(catalog())
            } else {
                Ok(ProviderDescription::default())
            }
        })
    }

    fn invoke(
        &self,
        request: InvokeRequest,
        client: Client,
    ) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            if !self.skill_installed.load(Ordering::Acquire) {
                return Ok(json!({"state":"refused","reason":"unavailable"}));
            }
            if !COMMAND_NAMES.contains(&request.command.as_str()) {
                return Err(RpcError::new(-32601, "unknown Discord command"));
            }
            let timeout = Duration::from_millis(
                request
                    .timeout_ms
                    .unwrap_or(COMMAND_TIMEOUT_MS)
                    .min(COMMAND_TIMEOUT_MS),
            );
            // Leave time for the SDK to deliver the typed result before the broker expires it.
            let work_budget = timeout - (timeout / 10).min(Duration::from_millis(100));
            Ok(self
                .discord
                .invoke_scoped(
                    Some(&self.journal),
                    Some(&client),
                    &request.command,
                    &request.args,
                    work_budget,
                )
                .await)
        })
    }
}

/// Each broker connection owns a fresh readiness flag. A prior VM upload cannot make
/// a newly connected provider callable before that connection's upload is confirmed.
async fn serve(socket: &Path, bridge: &Bridge) -> Result<()> {
    let ready = Arc::new(AtomicBool::new(false));
    let conn = Connection::connect_provider(
        socket,
        ProviderSession {
            discord: bridge.discord.clone(),
            journal: bridge.journal.clone(),
            skill_installed: ready.clone(),
        },
    )
    .await
    .context("AMuseD connection or handshake failed")?;
    let client = conn.client();
    if !client.hello().namespaces.contains("discord") {
        bail!("AMuseD denied the discord namespace");
    }
    for op in ["vm.upload", "chat.send_text", "chat.image", "vm.download"] {
        if !client.granted_operations().contains(op) {
            bail!("AMuseD denied {op}");
        }
    }
    let skill_path = format!("{}/{SKILL_FILE}", bridge.config.muse_skills_dir);
    let params = TransferOpenParams::VmUploadOverwrite {
        vm_path: skill_path.to_owned(),
        expected_bytes: Some(SKILL.len() as u64),
    };
    let receipt = client
        .upload_from(params, &mut &SKILL[..], Duration::from_secs(30))
        .await
        .map_err(|err| match err {
            TransferError::Rejected(rpc) => {
                anyhow!("AMuseD rejected the skill upload (RPC {})", rpc.code)
            }
            TransferError::OutcomeUnknown(_) => anyhow!("AMuseD skill upload acknowledgement lost"),
            _ => anyhow!("AMuseD did not confirm the skill upload"),
        })?;
    if receipt.bytes != SKILL.len() as u64
        || receipt.result.get("vm_path").and_then(Value::as_str) != Some(skill_path.as_str())
    {
        bail!("AMuseD returned an inconsistent skill receipt");
    }
    ready.store(true, Ordering::Release);
    client
        .commands_changed()
        .await
        .context("AMuseD catalog notification failed")?;
    eprintln!("Discord skill installed. Command catalog submitted.");
    tokio::select! {
        biased;
        result = conn.wait_closed() => result.context("AMuseD connection ended with an error"),
        result = bridge.deliver(&client) => result,
        never = activity::watch(socket, &bridge.config, &bridge.discord, &client) => match never {},
    }
}

const HEADER: &str = "Discord event. Use the amused-discord skill.";

fn attach_notes(body: &mut Value, notes: Vec<Note>) {
    let Some(trigger_id) = body["message_id"]
        .as_str()
        .and_then(|id| id.parse::<u64>().ok())
    else {
        return;
    };
    let people = participants(body);
    let mut entries = Vec::new();
    let mut bytes = ascii_json_len(body) + r#","scratchpad":[]"#.len();
    for note in notes {
        if !note
            .source_message_id
            .parse::<u64>()
            .is_ok_and(|id| id < trigger_id)
            || note
                .person_id
                .as_deref()
                .is_some_and(|id| !people.contains(&id))
        {
            continue;
        }
        let mut entry = json!({
            "note_id":note.note_id, "source_message_id":note.source_message_id,
            "kind":note.kind, "text":note.text, "pinned":note.pinned,
        });
        if let Some(id) = note.person_id {
            entry["person_id"] = id.into();
        }
        if let Some(expiry) = note.expires_at {
            entry["expires_at"] = expiry.into();
        }
        let size = ascii_json_len(&entry) + usize::from(!entries.is_empty());
        if bytes + size <= 60 * 1024 {
            bytes += size;
            entries.push(entry);
            if entries.len() == 4 {
                break;
            }
        }
    }
    if !entries.is_empty() {
        body["scratchpad"] = Value::Array(entries);
    }
}

fn image_delivery_failure(error: TransferError) -> Delivery {
    let refused = match error {
        TransferError::OutcomeUnknown(_) | TransferError::ImageMessage { .. } => {
            return Delivery::Unknown;
        }
        TransferError::Rejected(rpc) => matches!(
            rpc.data.as_ref().and_then(|data| data["kind"].as_str()),
            Some("invalid" | "invalid_target" | "denied")
        ),
        // The pinned broker includes the HTTP status in a confirmed refusal.
        // Unclassified failures retain a bounded opportunity to deliver pixels.
        TransferError::Failed(reason) => reason
            .strip_prefix("Muse refused the request: HTTP ")
            .and_then(|code| code.parse::<u16>().ok())
            .is_some_and(|code| (400..500).contains(&code) && !matches!(code, 408 | 425 | 429)),
        TransferError::NotDispatched(_)
        | TransferError::Interrupted(_)
        | TransferError::Cancelled(_)
        | TransferError::Local(_) => false,
    };
    if refused {
        Delivery::RetryAsText
    } else {
        Delivery::RetryImage
    }
}

async fn send_envelope(
    client: &Client,
    session: &str,
    text: &str,
    image: Option<crate::media::PreparedImage>,
) -> Result<String, Delivery> {
    let Some(image) = image else {
        return client
            .send_chat_text(session, text)
            .await
            .map(|ack| ack.message_id)
            .map_err(|error| match error {
                ChatSendError::OutcomeUnknown(_) => Delivery::Unknown,
                ChatSendError::Refused(_)
                | ChatSendError::NotSent(_)
                | ChatSendError::SubscriptionEnded(_) => Delivery::Retry,
            });
    };
    let size = image.bytes.len();
    if size == 0 || size > crate::media::MAX_INLINE_BYTES {
        return Err(Delivery::RetryAsText);
    }
    let params = TransferOpenParams::chat_image(session, text, image.mime, Some(size as u64));
    let receipt = client
        .upload_from(params, &mut image.bytes.as_slice(), Duration::from_secs(30))
        .await
        .map_err(image_delivery_failure)?;
    let ack = receipt.result;
    if receipt.bytes != size as u64 || ack["session_id"] != session || ack["is_thread"] != true {
        return Err(Delivery::Unknown);
    }
    ack["message_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or(Delivery::Unknown)
}

const COMMAND_NAMES: [&str; 9] = [
    "discord.list_channels",
    "discord.read",
    "discord.react",
    "discord.scratchpad",
    "discord.send",
    "discord.post_proactive",
    "discord.edit",
    "discord.delete",
    "discord.fetch_attachment",
];

#[derive(Debug)]
struct JournalFailure;

impl std::fmt::Display for JournalFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("delivery journal failure")
    }
}

// Cancellation after claim (broker disconnect, another route's error or SIGTERM)
// has the same uncertainty as a crash. Persist it before releasing this session.
struct Claim<'a> {
    journal: &'a Journal,
    id: i64,
    settled: bool,
}

impl Claim<'_> {
    fn accept(mut self, message_id: &str) -> Result<()> {
        self.journal
            .accept(self.id, message_id, unix_seconds())
            .context(JournalFailure)?;
        self.settled = true;
        Ok(())
    }

    fn settle(mut self, outcome: Delivery) -> Result<()> {
        self.journal
            .settle(self.id, outcome, unix_seconds())
            .context(JournalFailure)?;
        self.settled = true;
        Ok(())
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if !self.settled
            && self
                .journal
                .settle(self.id, Delivery::Unknown, unix_seconds())
                .is_err()
        {
            eprintln!("Could not mark interrupted envelope {} unknown", self.id);
        }
    }
}

struct Bridge {
    config: Arc<Config>,
    discord: Arc<Discord>,
    journal: Arc<Journal>,
}

pub(crate) fn catalog_ready(status: &Value) -> bool {
    let names = status["catalog"]["acknowledged"].as_array();
    status["registered"] == true
        && status["catalog"]["synchronized"] == true
        && names.is_some_and(|names| {
            COMMAND_NAMES
                .iter()
                .all(|name| names.iter().any(|item| item.as_str() == Some(name)))
        })
}

impl Bridge {
    async fn deliver(&self, client: &Client) -> Result<()> {
        // A slow history GET must leave delivery capacity available, even when
        // all eight background checks are running.
        let delivery_limit = Semaphore::new(MAX_DELIVERIES);
        let deliveries = try_join_all(
            self.config
                .routes
                .values()
                .map(|route| self.deliver_route(client, route, &delivery_limit)),
        );
        let checks = self.check_routes(client, &delivery_limit);
        tokio::try_join!(biased; deliveries, checks)?;
        Ok(())
    }

    async fn deliver_route(&self, client: &Client, route: &Route, limit: &Semaphore) -> Result<()> {
        let session = route.session_id.to_string();
        let mut backoff = Duration::from_secs(1);
        let mut reconciled_head = None;
        loop {
            let now = unix_seconds();
            let Some(item) = self.journal.peek(route, now).context(JournalFailure)? else {
                sleep(Duration::from_secs(1)).await;
                continue;
            };
            // A lagging REST replica can keep returning an older edit. Give
            // that head time to converge without delaying a replacement row.
            if reconciled_head == Some(item.id) {
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            let permit = limit.acquire().await?;
            let mut notes = Vec::new();
            let view = if catalog_ready(&client.status_get().await?) {
                if eligible_trigger(&item.body) {
                    notes = self
                        .discord
                        .scratchpad_context(&self.journal, route, &item.body)
                        .await;
                }
                let view = self.discord.delivery_view(route, &item).await;
                if matches!(view, DeliveryView::Wait) || catalog_ready(&client.status_get().await?)
                {
                    view
                } else {
                    DeliveryView::Wait
                }
            } else {
                DeliveryView::Wait
            };
            let (mut body, image) = match view {
                DeliveryView::Wait => {
                    if backoff == Duration::from_secs(1) {
                        eprintln!(
                            "Channel {} waiting for catalog or Discord permissions",
                            route.channel_id
                        );
                    }
                    drop(permit);
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    reconciled_head = None;
                    continue;
                }
                DeliveryView::Withhold { state, edited_at } => {
                    self.journal
                        .withhold_source(
                            route,
                            item.id,
                            state,
                            edited_at.as_deref(),
                            unix_seconds(),
                        )
                        .context(JournalFailure)?;
                    reconciled_head = Some(item.id);
                    continue;
                }
                DeliveryView::Ready {
                    mut body,
                    observation,
                    image,
                } => {
                    if let Some(source) = observation
                        && !item.matches_revision(&source.revision)
                    {
                        // Record exactly the revision Muse will see. The
                        // journal preserves a create if it was never sent.
                        body["event"] = "update".into();
                        self.journal
                            .replace_observed(
                                route,
                                item.id,
                                &source.revision,
                                &body,
                                source.edited_at.as_deref(),
                                unix_seconds(),
                            )
                            .context(JournalFailure)?;
                        reconciled_head = Some(item.id);
                        continue;
                    }
                    (body, image)
                }
            };
            reconciled_head = None;
            backoff = Duration::from_secs(1);
            body["is_owner_message"] =
                (body["author_id"].as_str() == Some(&self.config.owner_user_id)).into();
            if body.get("text").is_some()
                && let Some(parent) = body["reply_to"].as_str()
                && let Some(state) = self
                    .journal
                    .parent_state(route, parent)
                    .context(JournalFailure)?
            {
                body["reply_context"] = json!({"state":state});
            }
            if !self
                .journal
                .claim_item(route, &item, unix_seconds())
                .context(JournalFailure)?
            {
                continue;
            }
            let claim = Claim {
                journal: &self.journal,
                id: item.id,
                settled: false,
            };
            if !notes.is_empty() && eligible_trigger(&body) {
                // Gateway redaction or a mutation may have retired a note while the
                // primary envelope waited for its own preflight and catalog check.
                match self.journal.confirm_notes(route, &notes, unix_seconds()) {
                    Ok(current) => attach_notes(&mut body, current),
                    Err(_) => eprintln!("Could not confirm notes for channel {}", route.channel_id),
                }
            }
            let text = format!("{HEADER}\n{body}");
            match send_envelope(client, &session, &text, image).await {
                Ok(message_id) => {
                    claim.accept(&message_id)?;
                    eprintln!(
                        "Delivered channel {} envelope {}",
                        route.channel_id, item.id
                    );
                }
                Err(Delivery::Unknown) => {
                    claim.settle(Delivery::Unknown)?;
                    eprintln!(
                        "Unknown delivery for channel {} envelope {}",
                        route.channel_id, item.id
                    );
                }
                Err(outcome) => {
                    claim.settle(outcome)?;
                    drop(permit);
                    if outcome == Delivery::Retry {
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        }
    }

    async fn check_routes(&self, client: &Client, deliveries: &Semaphore) -> Result<()> {
        let mut schedules = Vec::new();
        for route in self
            .config
            .routes
            .values()
            .filter(|r| self.config.proactive_enabled(&r.channel_id))
        {
            let due = self
                .journal
                .proactive_deadline(route, next_proactive_check(unix_seconds()))
                .context(JournalFailure)?;
            schedules.push((due, route));
        }
        if schedules.is_empty() {
            return Ok(());
        }
        loop {
            schedules.sort_unstable_by_key(|&(due, _)| due);
            let now = unix_seconds();
            if schedules[0].0 > now {
                // Re-read wall time after suspend or clock correction.
                sleep(Duration::from_secs((schedules[0].0 - now).min(60) as u64)).await;
                continue;
            }
            // Check once per due batch. An unacknowledged catalog, a transient
            // status failure or a full foreground queue leaves the deadline on disk.
            let ready = matches!(
                tokio::time::timeout(Duration::from_secs(5), client.status_get()).await,
                Ok(Ok(status)) if catalog_ready(&status)
            );
            if !ready || deliveries.available_permits() == 0 {
                sleep(Duration::from_secs(1)).await;
                continue;
            }
            // Oldest first, including across batches. At most eight checks can
            // be in flight and none holds an ordinary delivery permit.
            let due = schedules
                .iter_mut()
                .take(MAX_PROACTIVE_CHECKS)
                .take_while(|(at, _)| *at <= now);
            try_join_all(due.map(|(at, route)| self.check_route(client, route, at))).await?;
        }
    }

    async fn check_route(&self, client: &Client, route: &Route, next_due: &mut i64) -> Result<()> {
        let now = unix_seconds();
        let (taken, next) = self
            .journal
            .take_proactive_tick(route, now, next_proactive_check(now))
            .context(JournalFailure)?;
        *next_due = next;
        if taken {
            let deadline = Instant::now() + Duration::from_secs(5);
            let wake = self.wake_proactive(client, route, deadline);
            match tokio::time::timeout_at(deadline, wake).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) if err.is::<JournalFailure>() => return Err(err),
                _ => eprintln!(
                    "Unconfirmed proactive check in channel {}",
                    route.channel_id
                ),
            }
        }
        Ok(())
    }

    async fn wake_proactive(
        &self,
        client: &Client,
        route: &Route,
        deadline: Instant,
    ) -> Result<()> {
        let Some(cooldown) = self.config.proactive_cooldown_seconds(&route.channel_id) else {
            return Ok(());
        };
        let Ok(latest) = self.discord.proactive_baseline(route, deadline).await else {
            return Ok(());
        };
        if !catalog_ready(&client.status_get().await?) {
            return Ok(());
        }
        let id = uuid::Builder::from_random_bytes(rand::random())
            .into_uuid()
            .to_string();
        let now = unix_seconds();
        // Recheck the ordinary queue in the same transaction that grants the offer.
        if self
            .journal
            .offer_proactive(route, &id, latest.as_deref(), cooldown, now)
            .context(JournalFailure)?
        {
            let body = json!({
                "v": 1, "event": "proactive_opportunity", "guild_id": route.guild_id,
                "channel_id": route.channel_id, "opportunity_id": id,
                "expires_at_unix": now + crate::journal::PROACTIVE_TTL,
            });
            client
                .send_chat_text(&route.session_id.to_string(), &format!("{HEADER}\n{body}"))
                .await?;
        }
        Ok(())
    }

    async fn broker(&self, socket: &Path) -> Result<()> {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            let result = serve(socket, self).await;
            if started.elapsed() >= Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            if let Err(err) = result {
                if err.is::<JournalFailure>() {
                    return Err(err);
                }
                eprintln!("AMuseD connection unavailable: {err}");
            }
            eprintln!("Reconnecting to AMuseD in {}s", backoff.as_secs());
            sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    async fn maintain(&self, control: &GatewayControl) -> Result<()> {
        loop {
            self.journal.maintain(unix_seconds())?;
            self.journal.checkpoint_live_ms(control.latest_live_ms())?;
            sleep(Duration::from_secs(60)).await;
        }
    }

    async fn run<F, Fut>(&self, socket: &Path, gateway: F) -> Result<()>
    where
        F: FnOnce(mpsc::Sender<Dispatch>, GatewayControl) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let proactive: Vec<_> = self
            .config
            .routes
            .values()
            .filter(|route| self.config.proactive_enabled(&route.channel_id))
            .collect();
        self.journal
            .reconcile_proactive_routes(&proactive, unix_seconds())?;
        let (tx, rx) = mpsc::channel(64);
        let (shutdown, stop) = tokio::sync::watch::channel(false);
        let previous = self.journal.last_live_ms()?;
        if previous == 0 {
            // Even a crash before the first live checkpoint leaves a lower
            // bound for the next process to report when it starts at live traffic.
            self.journal.checkpoint_live_ms(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)?
                    .as_millis()
                    .try_into()?,
            )?;
        }
        let control = GatewayControl::new(stop, previous);
        let gateway = gateway(tx, control.clone());
        tokio::pin!(gateway);
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let intake = intake::run(
            self.config.clone(),
            self.discord.clone(),
            self.journal.clone(),
            rx,
        );
        tokio::pin!(intake);
        let result = tokio::select! {
            result = self.broker(socket) => return result,
            result = self.maintain(&control) => return result,
            result = &mut gateway => Some(result),
            result = &mut intake => return result,
            _ = terminate.recv() => None,
            _ = interrupt.recv() => None,
        };
        // The broker is closed. Stop the socket reader, then drain both the
        // transport buffer and intake queue while this process owns the journal.
        shutdown.send_replace(true);
        let drain = async {
            if result.is_some() {
                intake.await
            } else {
                tokio::try_join!(gateway, intake).map(|_| ())
            }
        };
        match tokio::time::timeout(Duration::from_secs(6), drain).await {
            Ok(drained) => drained?,
            Err(_) => eprintln!("Shutdown timed out draining Gateway intake; gap possible"),
        }
        self.journal.checkpoint_live_ms(control.latest_live_ms())?;
        result.unwrap_or(Ok(()))
    }
}

fn next_proactive_check(now: i64) -> i64 {
    now + rand::thread_rng().gen_range(12 * 3600..=24 * 3600)
}

pub async fn run(config: Arc<Config>, socket: &Path, state_dir: &Path) -> Result<()> {
    crate::media::check_runtime().await?;
    let bridge = Bridge {
        discord: Arc::new(Discord::new(config.clone())?),
        journal: Arc::new(Journal::open(state_dir)?),
        config: config.clone(),
    };
    bridge
        .run(socket, |tx, control| {
            gateway::run(config.token(), tx, control)
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_waits_for_every_command_acknowledgement() {
        let mut status = json!({"registered":true, "catalog":{"synchronized":true, "acknowledged":COMMAND_NAMES}});
        assert!(catalog_ready(&status));
        for missing in COMMAND_NAMES {
            let names: Vec<_> = COMMAND_NAMES
                .into_iter()
                .filter(|&name| name != missing)
                .collect();
            status["catalog"]["acknowledged"] = json!(names);
            assert!(!catalog_ready(&status), "{missing}");
        }
    }

    // Launched by tests/broker_acceptance.py with private WS, HTTP and Unix peers.
    #[tokio::test]
    #[ignore = "requires the local broker acceptance peers"]
    async fn broker_fixture() {
        let root = std::path::PathBuf::from(std::env::var_os("DISCORD_TEST_ROOT").unwrap());
        let port = std::env::var("DISCORD_TEST_HTTP_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = std::env::var("DISCORD_TEST_WS").unwrap();
        let config = Arc::new(Config::load(&root.join("config.toml"), None).unwrap());
        let bridge = Bridge {
            config: config.clone(),
            discord: Arc::new(Discord::loopback(config.clone(), port)),
            journal: Arc::new(Journal::open(&root.join("state")).unwrap()),
        };
        bridge
            .run(&root.join("control.sock"), |tx, control| {
                gateway::run_loopback(config.token(), tx, &endpoint, control)
            })
            .await
            .unwrap();
    }
}
