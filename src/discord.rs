use crate::config::{Config, Route, valid_id};
use crate::journal::Journal;
use crate::message::{ascii_json_len, project};
use anyhow::anyhow;
use reqwest::header::{AUTHORIZATION, CONTENT_LENGTH, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};

#[cfg(test)]
mod attachment_fixture;
mod avatar;
mod cdn;
mod fetch_attachment;
mod mutation;
mod outbox;
mod reactions;
mod recovery;
pub(crate) mod scratchpad;
mod send;
mod typing;
mod typing_limits;

use crate::now_seconds;

const API: &str = "https://discord.com/api/v10";
const PAGE_BYTES: usize = 64 * 1024;
const REST_BYTES: usize = 16 * 1024 * 1024;

pub struct Discord {
    client: Client,
    cdn: Client,
    cdn_origin: String,
    config: Arc<Config>,
    base: String,
    mutation_lock: tokio::sync::Mutex<()>,
    avatar_lock: tokio::sync::Mutex<()>,
    attachment_slots: tokio::sync::Semaphore,
    typing_limits: std::sync::Mutex<typing_limits::TypingLimits>,
}

pub(crate) enum DeliveryView {
    Ready {
        body: Value,
        observation: Option<SourceRevision>,
    },
    Withhold {
        state: &'static str,
        edited_at: Option<String>,
    },
    DiscardReactionTarget(String, Option<i64>),
    Wait,
}

pub(crate) struct SourceRevision {
    pub revision: String,
    pub edited_at: Option<String>,
}

#[derive(Debug)]
enum Failure {
    Invalid,
    Forbidden,
    Missing,
    Filtered,
    Unavailable,
}

type Result<T> = std::result::Result<T, Failure>;

impl Failure {
    fn reason(&self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::Forbidden => "forbidden",
            Self::Filtered => "filtered",
            Self::Missing | Self::Unavailable => "unavailable",
        }
    }

    fn response(&self) -> Value {
        json!({"state":"refused", "reason":self.reason()})
    }

    fn from_status(status: StatusCode) -> Self {
        match status {
            StatusCode::FORBIDDEN => Self::Forbidden,
            StatusCode::NOT_FOUND => Self::Missing,
            _ => Self::Unavailable,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListArgs<'a> {
    cursor: Option<&'a str>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs<'a> {
    channel_id: &'a str,
    cursor: Option<&'a str>,
    limit: Option<usize>,
    reply_to: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReactArgs<'a> {
    channel_id: &'a str,
    message_id: &'a str,
    emoji: &'a str,
}

fn page_limit(limit: Option<usize>) -> Result<usize> {
    let limit = limit.unwrap_or(20);
    (1..=50)
        .contains(&limit)
        .then_some(limit)
        .ok_or(Failure::Invalid)
}

fn position<'a>(cursor: Option<&'a str>, prefix: &str) -> Result<Option<&'a str>> {
    cursor
        .map(|s| {
            s.strip_prefix(prefix)
                .filter(|id| valid_id(id))
                .ok_or(Failure::Invalid)
        })
        .transpose()
}

// Compute the complete page size with its candidate cursor before consuming a row.
fn fits(bytes_with_null_cursor: usize, cursor: &Option<String>) -> bool {
    bytes_with_null_cursor - ascii_json_len(&Value::Null) + ascii_json_len(&json!(cursor))
        <= PAGE_BYTES
}

impl Discord {
    pub fn new(config: Arc<Config>) -> anyhow::Result<Self> {
        let mut auth = HeaderValue::from_str(&format!("Bot {}", config.token()))
            .map_err(|_| anyhow!("invalid Discord credential"))?;
        auth.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, auth);
        let client = Client::builder()
            .user_agent(concat!(
                "DiscordBot (https://github.com/olafgrette/amused-discord, ",
                env!("CARGO_PKG_VERSION"),
                ")"
            ))
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .build()
            .map_err(|_| anyhow!("could not initialize Discord HTTP client"))?;
        let cdn = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .build()
            .map_err(|_| anyhow!("could not initialize attachment HTTP client"))?;
        Ok(Self {
            client,
            cdn,
            cdn_origin: "https://cdn.discordapp.com".into(),
            config,
            base: API.into(),
            mutation_lock: tokio::sync::Mutex::new(()),
            avatar_lock: tokio::sync::Mutex::new(()),
            attachment_slots: tokio::sync::Semaphore::new(2),
            typing_limits: Default::default(),
        })
    }

    pub async fn invoke(&self, command: &str, args: &Value, budget: Duration) -> Value {
        self.invoke_with_journal(None, command, args, budget).await
    }

    pub async fn invoke_with_journal(
        &self,
        journal: Option<&Journal>,
        command: &str,
        args: &Value,
        budget: Duration,
    ) -> Value {
        self.invoke_scoped(journal, None, command, args, budget)
            .await
    }

    pub(crate) async fn invoke_scoped(
        &self,
        journal: Option<&Journal>,
        vm: Option<&dyn crate::vm_source::VmSource>,
        command: &str,
        args: &Value,
        budget: Duration,
    ) -> Value {
        let Some(deadline) = Instant::now().checked_add(budget) else {
            return Failure::Invalid.response();
        };
        if !args.is_object() {
            return Failure::Invalid.response();
        }
        if Instant::now() >= deadline {
            return Failure::Unavailable.response();
        }
        // Write handlers own the deadline so cancellation cannot erase the
        // distinction between a definite refusal and an ambiguous write.
        if command == "discord.fetch_attachment" {
            return self.fetch_attachments(journal, vm, args, deadline).await;
        }
        if matches!(
            command,
            "discord.send"
                | "discord.post"
                | "discord.edit"
                | "discord.delete"
                | "discord.set_avatar"
        ) {
            let Some(journal) = journal else {
                return Failure::Unavailable.response();
            };
            let result = match command {
                "discord.set_avatar" => return self.set_avatar(journal, args, deadline, vm).await,
                "discord.send" => self.send_text(journal, args, deadline, vm).await,
                "discord.post" => self.post_text(journal, args, deadline, vm).await,
                _ => self.change_post(journal, command, args, deadline).await,
            };
            return self.receipt_view(result);
        }
        let mut possible_write = false;
        let run = async {
            match command {
                "discord.scratchpad" => {
                    self.change_note(journal.ok_or(Failure::Unavailable)?, args, deadline)
                        .await
                }
                "discord.list_channels" => {
                    self.list(
                        ListArgs::deserialize(args).map_err(|_| Failure::Invalid)?,
                        deadline,
                    )
                    .await
                }
                "discord.read" if args.get("send_id").is_some() => {
                    self.recover_post(journal.ok_or(Failure::Unavailable)?, args, deadline)
                        .await
                }
                "discord.read" => {
                    let read = ReadArgs::deserialize(args).map_err(|_| Failure::Invalid)?;
                    if let Some(parent) = read.reply_to {
                        self.recovery_page(
                            journal.ok_or(Failure::Unavailable)?,
                            read,
                            parent,
                            deadline,
                        )
                        .await
                    } else {
                        self.read(read, deadline).await
                    }
                }
                "discord.react" => {
                    self.react(
                        journal,
                        ReactArgs::deserialize(args).map_err(|_| Failure::Invalid)?,
                        deadline,
                        &mut possible_write,
                    )
                    .await
                }
                _ => Err(Failure::Invalid),
            }
        };
        match timeout_at(deadline, run)
            .await
            .unwrap_or(Err(Failure::Unavailable))
        {
            Ok(result) => result,
            Err(_) if possible_write => json!({"state":"unknown"}),
            Err(err) => err.response(),
        }
    }

    fn route(&self, id: &str) -> Result<&Route> {
        if !valid_id(id) {
            return Err(Failure::Invalid);
        }
        self.config.routes.get(id).ok_or(Failure::Forbidden)
    }

    fn finish_delivery(&self, route: &Route, mut body: Value) -> Result<Value> {
        // Even metadata-only events can predate a policy change. Apply the
        // current policy before reserving space for optional content.
        self.config.stamp_policy(&route.channel_id, &mut body);
        crate::message::finish_projection(body).ok_or(Failure::Unavailable)
    }

    /// A pending envelope may outlive its source, its quoted parent, a
    /// permission grant, or the privacy policy that first admitted its text.
    pub(crate) async fn delivery_view(
        &self,
        journal: &Journal,
        route: &Route,
        item: &crate::journal::Item,
    ) -> DeliveryView {
        let queued = &item.body;
        let deadline = Instant::now() + Duration::from_secs(30);
        let check = async {
            if self.route(&route.channel_id)? != route {
                return Err(Failure::Forbidden);
            }
            let bot = self.bot_with_content_access(deadline).await?;
            let channel = self.channel(route, deadline).await?;
            let permissions = self.history_permission(&channel, &bot, deadline).await?;
            let send = if matches!(channel["type"].as_u64(), Some(10..=12)) {
                1 << 38
            } else {
                1 << 11
            };
            let required = send | (1 << 15); // ATTACH_FILES
            if permissions & required != required {
                return Err(Failure::Forbidden);
            }
            if queued["event"] == "reactions" {
                return self
                    .reaction_view(journal, route, queued, &bot, deadline)
                    .await;
            }
            if queued.get("text").is_none() {
                return Ok(DeliveryView::Ready {
                    body: self.finish_delivery(route, queued.clone())?,
                    observation: None,
                });
            }
            let id = queued["message_id"]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or(Failure::Invalid)?;
            let raw = match self.get_message(route, id, deadline).await {
                Err(Failure::Missing) => {
                    return Ok(DeliveryView::Withhold {
                        state: "deleted",
                        edited_at: None,
                    });
                }
                result => result?,
            };
            if raw["id"] != id
                || raw["author"]["id"] != queued["author_id"]
                || raw["channel_id"] != route.channel_id
                || raw
                    .get("guild_id")
                    .is_some_and(|guild| guild != &route.guild_id)
            {
                return Ok(DeliveryView::Withhold {
                    state: "unavailable",
                    edited_at: None,
                });
            }
            let mut fresh = crate::message::project_fields(
                &raw,
                route,
                channel["name"].as_str(),
                &bot,
                &self.config,
            );
            let precise = crate::intake::precise_delivery_revision(
                &raw,
                fresh.as_mut(),
                &route.guild_id,
                item,
            );
            // A newly filtered edit must be able to invalidate the same
            // pending source without moving its high-resolution clock back.
            let timestamp = if precise.is_some() { queued } else { &raw };
            let edited_at =
                crate::message::timestamp(&timestamp["edited_timestamp"]).map(str::to_owned);
            let Some(mut body) = fresh else {
                let filtered = !raw["webhook_id"].is_null()
                    || raw["content"]
                        .as_str()
                        .is_some_and(|s| self.config.inbound_text(s).is_none());
                let state = if filtered { "filtered" } else { "unavailable" };
                if queued["event"] == "update" {
                    let revision = format!(
                        "{state}:{}",
                        crate::intake::author_revision_in_guild(&raw, None, Some(&route.guild_id))
                    );
                    let body = json!({
                        "v":1, "event":"update", "guild_id":route.guild_id, "channel_id":route.channel_id,
                        "message_id":id, "author_id":queued["author_id"], "is_owner_message":queued["is_owner_message"],
                        "context_state": state,
                    });
                    return Ok(DeliveryView::Ready {
                        body: self.finish_delivery(route, body)?,
                        observation: Some(SourceRevision {
                            revision,
                            edited_at,
                        }),
                    });
                }
                return Ok(DeliveryView::Withhold { state, edited_at });
            };
            // Recheck the peer policy after restart. A bot that was
            // background traffic at intake cannot become a new trigger.
            if queued["author_is_bot"] != body["author_is_bot"] {
                return Ok(DeliveryView::Withhold {
                    state: "unavailable",
                    edited_at,
                });
            }
            if queued["event"] != "create" || queued["is_agent_trigger"] != true {
                body.as_object_mut()
                    .expect("projected message")
                    .remove("is_agent_trigger");
            }
            // A REST row can omit the referenced message. Its author is
            // immutable, so a verified same-parent bot reply still addresses us.
            if body["event"] == "create"
                && body["type"] == 19
                && body["reply_to"].is_string()
                && body["reply_to"] == queued["reply_to"]
                && queued["reply_context"]["author_id"].as_str() == Some(bot.as_str())
            {
                body["is_direct_address"] = true.into();
            }
            if queued["event"] == "update" {
                body["event"] = "update".into();
            } else if queued["event"] != body["event"] {
                return Ok(DeliveryView::Withhold {
                    state: "unavailable",
                    edited_at,
                });
            }
            let revision = precise.unwrap_or_else(|| {
                crate::intake::author_revision_in_guild(
                    &raw,
                    body["reply_to"].as_str(),
                    Some(&route.guild_id),
                )
            });
            // Do not turn an edit seen only on REST into a fresh wake. An
            // unchanged create must still address the current bot and pass
            // the current peer policy, even if it queued in full mode.
            if route.mentions_only()
                && (!item.matches_revision(&revision)
                    || !crate::intake::direct_trigger(journal, route, &bot, &raw, &mut body)
                        .map_err(|_| Failure::Unavailable)?)
            {
                return Ok(DeliveryView::Withhold {
                    state: "unavailable",
                    edited_at,
                });
            }
            Ok(DeliveryView::Ready {
                body: self.finish_delivery(route, body)?,
                observation: Some(SourceRevision {
                    revision,
                    edited_at,
                }),
            })
        };
        match timeout_at(deadline, check).await {
            Ok(Ok(view)) => view,
            _ => DeliveryView::Wait,
        }
    }

    /// Fetch one current revision when a Gateway edit supplies only a patch.
    pub async fn fetch_live(&self, route: &Route, id: &str) -> anyhow::Result<Value> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let fetch = async {
            if !valid_id(id) || self.route(&route.channel_id)? != route {
                return Err(Failure::Forbidden);
            }
            self.channel(route, deadline).await?;
            let path = format!("/channels/{}/messages/{id}", route.channel_id);
            let value = self.get(&path, deadline).await?;
            if value["id"] != id || value["channel_id"] != route.channel_id {
                return Err(Failure::Forbidden);
            }
            Ok(value)
        };
        timeout_at(deadline, fetch)
            .await
            .unwrap_or(Err(Failure::Unavailable))
            .map_err(|_| anyhow!("Discord message unavailable"))
    }

    #[cfg(test)]
    pub(crate) fn loopback(config: Arc<Config>, port: u16) -> Self {
        let mut discord = Self::new(config).unwrap();
        discord.base = format!("http://127.0.0.1:{port}");
        discord.cdn_origin = discord.base.clone();
        discord
    }

    async fn get(&self, path: &str, deadline: Instant) -> Result<Value> {
        let response = self.get_response(path, deadline).await?;
        if response.status() == StatusCode::OK {
            read_json(response, REST_BYTES).await
        } else {
            Err(Failure::from_status(response.status()))
        }
    }

    /// A disappeared route or a proxy's 404 cannot establish that the message
    /// was deleted. Only Discord's Unknown Message error supports a tombstone.
    async fn get_message(&self, route: &Route, id: &str, deadline: Instant) -> Result<Value> {
        let path = format!("/channels/{}/messages/{id}", route.channel_id);
        let response = self.get_response(&path, deadline).await?;
        match response.status() {
            StatusCode::OK => read_json(response, REST_BYTES).await,
            StatusCode::NOT_FOUND => {
                if read_json(response, 4096).await?["code"] == 10008 {
                    Err(Failure::Missing)
                } else {
                    Err(Failure::Unavailable)
                }
            }
            status => Err(Failure::from_status(status)),
        }
    }

    async fn get_response(&self, path: &str, deadline: Instant) -> Result<Response> {
        loop {
            self.wait_for_global_limit(deadline).await?;
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable);
            }
            let response = self
                .client
                .get(format!("{}{path}", self.base))
                .send()
                .await
                .map_err(|_| Failure::Unavailable)?;
            if response.status() != StatusCode::TOO_MANY_REQUESTS {
                return Ok(response);
            }
            self.wait_for_authenticated_retry(response, deadline)
                .await?;
        }
    }

    async fn bot_with_content_access(&self, deadline: Instant) -> Result<String> {
        let app = self.get("/applications/@me", deadline).await?;
        const MESSAGE_CONTENT: u128 = (1 << 18) | (1 << 19);
        let flags = match app.get("flags_new") {
            Some(bits) => bits.as_str().and_then(|s| s.parse::<u128>().ok()),
            None => app["flags"].as_u64().map(u128::from),
        };
        if flags.ok_or(Failure::Unavailable)? & MESSAGE_CONTENT == 0 {
            return Err(Failure::Unavailable);
        }
        let current_user;
        let bot = match app.get("bot") {
            Some(user) => user,
            None => {
                current_user = self.get("/users/@me", deadline).await?;
                &current_user
            }
        };
        bot["id"]
            .as_str()
            .filter(|id| valid_id(id))
            .map(str::to_owned)
            .ok_or(Failure::Unavailable)
    }

    async fn channel(&self, route: &Route, deadline: Instant) -> Result<Value> {
        let channel = self
            .get(&format!("/channels/{}", route.channel_id), deadline)
            .await?;
        if channel["id"] != route.channel_id || channel["guild_id"] != route.guild_id {
            return Err(Failure::Forbidden);
        }
        // Text, voice, announcement, threads, and stage voice carry message history.
        match channel["type"].as_u64() {
            Some(0 | 2 | 5 | 10..=13) => Ok(channel),
            Some(_) => Err(Failure::Forbidden),
            None => Err(Failure::Unavailable),
        }
    }

    async fn history_permission(
        &self,
        channel: &Value,
        bot: &str,
        deadline: Instant,
    ) -> Result<u128> {
        let id = channel["id"].as_str().ok_or(Failure::Unavailable)?;
        let perms = self
            .get(
                &format!("/channels/{id}/permissions/member/{bot}"),
                deadline,
            )
            .await?;
        let bits: u128 = perms["permissions"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or(Failure::Unavailable)?;
        const VIEW_CHANNEL: u128 = 1 << 10;
        const READ_MESSAGE_HISTORY: u128 = 1 << 16;
        const CONNECT: u128 = 1 << 20;
        let mut needed = VIEW_CHANNEL | READ_MESSAGE_HISTORY;
        if matches!(channel["type"].as_u64(), Some(2 | 13)) {
            needed |= CONNECT;
        }
        (bits & needed == needed)
            .then_some(bits)
            .ok_or(Failure::Forbidden)
    }

    async fn channel_row(&self, route: &Route, bot: &str, deadline: Instant) -> Result<Value> {
        let channel = self.channel(route, deadline).await?;
        self.history_permission(&channel, bot, deadline).await?;
        let mut row = json!({
            "channel_id": route.channel_id,
            "skill_name": self.config.room_skill_name(&route.channel_id),
        });
        self.config.stamp_policy(&route.channel_id, &mut row);
        row["intake_mode"] = json!(route.intake_mode);
        if let Some(name) = channel["name"]
            .as_str()
            .and_then(|s| self.config.inbound_text(s))
        {
            row["name"] = Value::String(name);
        }
        Ok(row)
    }

    async fn list(&self, args: ListArgs<'_>, deadline: Instant) -> Result<Value> {
        let limit = page_limit(args.limit)?;
        let routes = &self.config.routes;
        let start = match position(args.cursor, "channels:offset:")? {
            Some(offset) => offset
                .parse::<usize>()
                .ok()
                .filter(|&n| n < routes.len())
                .ok_or(Failure::Invalid)?,
            None => 0,
        };
        let bot = self.bot_with_content_access(deadline).await?;
        let mut page = json!({"channels":[], "next_cursor":null});
        let mut rows = vec![];
        let mut bytes = ascii_json_len(&page);
        let mut consumed = start;
        let cursor = |index| (index < routes.len()).then(|| format!("channels:offset:{index}"));
        // Finish the page with the last completed position if a later request stalls.
        let scan_deadline = deadline
            - (deadline.saturating_duration_since(Instant::now()) / 10)
                .min(Duration::from_millis(50));
        for route in routes.values().skip(start).take(limit) {
            let result =
                timeout_at(scan_deadline, self.channel_row(route, &bot, scan_deadline)).await;
            let row = match result.unwrap_or(Err(Failure::Unavailable)) {
                Ok(row) => Some(row),
                Err(Failure::Forbidden | Failure::Missing) => None,
                Err(Failure::Unavailable) if consumed > start => break,
                Err(err) => return Err(err),
            };
            let next = cursor(consumed + 1);
            let size = bytes
                + row
                    .as_ref()
                    .map_or(0, |row| usize::from(!rows.is_empty()) + ascii_json_len(row));
            if !fits(size, &next) {
                if consumed == start {
                    return Err(Failure::Unavailable);
                }
                break;
            }
            bytes = size;
            consumed += 1;
            if let Some(row) = row {
                rows.push(row);
            }
        }
        page["channels"] = rows.into();
        page["next_cursor"] = cursor(consumed).into();
        Ok(page)
    }

    async fn read(&self, args: ReadArgs<'_>, deadline: Instant) -> Result<Value> {
        let route = self.route(args.channel_id)?;
        if route.mentions_only() {
            return Err(Failure::Forbidden);
        }
        let limit = page_limit(args.limit)?;
        let prefix = format!("history:{}:{}:", route.guild_id, route.channel_id);
        let before = position(args.cursor, &prefix)?;
        let bot = self.bot_with_content_access(deadline).await?;
        let channel = self.channel(route, deadline).await?;
        let name = channel["name"]
            .as_str()
            .and_then(|s| self.config.inbound_text(s));
        let mut path = format!(
            "/channels/{}/messages?limit={}",
            route.channel_id,
            limit + 1
        );
        if let Some(id) = before {
            path.push_str("&before=");
            path.push_str(id);
        }
        let response = self.get(&path, deadline).await?;
        let raw = response.as_array().ok_or(Failure::Unavailable)?;
        if raw.is_empty() {
            // Discord also returns [] when READ_MESSAGE_HISTORY is missing.
            self.history_permission(&channel, &bot, deadline).await?;
        }
        if raw.len() > limit + 1 {
            return Err(Failure::Unavailable);
        }
        let mut previous = before.and_then(|s| s.parse::<u64>().ok());
        let mut page = json!({"messages":[], "next_cursor":null});
        self.config.stamp_policy(&route.channel_id, &mut page);
        let mut rows = vec![];
        let mut bytes = ascii_json_len(&page);
        let mut cursor = None;
        for (i, message) in raw.iter().take(limit).enumerate() {
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable);
            }
            let id = message["id"]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or(Failure::Unavailable)?;
            let numeric_id = id.parse::<u64>().map_err(|_| Failure::Unavailable)?;
            if previous.is_some_and(|prev| numeric_id >= prev) {
                return Err(Failure::Unavailable);
            }
            previous = Some(numeric_id);
            let next = (i + 1 < raw.len()).then(|| format!("{prefix}{id}"));
            if let Some(row) = project(message, route, name.as_deref(), &bot, &self.config) {
                let size = bytes + usize::from(!rows.is_empty()) + ascii_json_len(&row);
                if !fits(size, &next) {
                    if rows.is_empty() {
                        return Err(Failure::Unavailable);
                    }
                    break;
                }
                bytes = size;
                rows.push(row);
            }
            // Filtered rows consume a position. A row rejected for size does not.
            cursor = next;
        }
        rows.reverse();
        page["messages"] = rows.into();
        page["next_cursor"] = cursor.into();
        Ok(page)
    }

    // Reject guessed IDs before a reaction or attachment lookup can fetch
    // an ambient message. Recheck the actual revision after the GET.
    fn message_route(
        &self,
        journal: Option<&Journal>,
        channel: &str,
        message: &str,
    ) -> Result<&Route> {
        let route = self.route(channel)?;
        if route.mentions_only()
            && journal
                .ok_or(Failure::Unavailable)?
                .target_state(route, message, now_seconds())
                .map_err(|_| Failure::Unavailable)?
                != "active"
        {
            return Err(Failure::Forbidden);
        }
        Ok(route)
    }

    fn check_message_access(
        &self,
        journal: Option<&Journal>,
        route: &Route,
        raw: &Value,
        bot: &str,
    ) -> Result<()> {
        let body = project(raw, route, None, bot, &self.config).ok_or(Failure::Filtered)?;
        if route.mentions_only() {
            let revision = crate::intake::author_revision_in_guild(
                raw,
                body["reply_to"].as_str(),
                Some(&route.guild_id),
            );
            if !journal
                .ok_or(Failure::Unavailable)?
                .target_matches(
                    route,
                    raw["id"].as_str().ok_or(Failure::Invalid)?,
                    &revision,
                    now_seconds(),
                )
                .map_err(|_| Failure::Unavailable)?
            {
                return Err(Failure::Forbidden);
            }
        }
        Ok(())
    }

    async fn react(
        &self,
        journal: Option<&Journal>,
        args: ReactArgs<'_>,
        deadline: Instant,
        possible_write: &mut bool,
    ) -> Result<Value> {
        if !valid_id(args.message_id) || !valid_emoji(args.emoji) {
            return Err(Failure::Invalid);
        }
        let route = self.message_route(journal, args.channel_id, args.message_id)?;
        if !self.config.outgoing_allowed(args.emoji) {
            return Err(Failure::Filtered);
        }
        let target = format!(
            "/channels/{}/messages/{}",
            route.channel_id, args.message_id
        );
        let encoded: String = url::form_urlencoded::byte_serialize(args.emoji.as_bytes()).collect();
        let url = format!("{}{target}/reactions/{encoded}/@me", self.base);
        let receipt = || json!({"state":"reacted", "channel_id":args.channel_id, "message_id":args.message_id, "emoji":args.emoji});
        loop {
            let bot = self.bot_with_content_access(deadline).await?;
            self.channel(route, deadline).await?;
            // GET of a specific message enforces VIEW_CHANNEL and READ_MESSAGE_HISTORY.
            let raw = self.get(&target, deadline).await?;
            if raw["id"] != args.message_id || raw["channel_id"] != args.channel_id {
                return Err(Failure::Forbidden);
            }
            self.check_message_access(journal, route, &raw, &bot)?;
            if *possible_write && has_own_reaction(&raw, args.emoji) {
                return Ok(receipt());
            }
            if !self.global_limit_clear() {
                continue; // The next GET waits, then rechecks this target.
            }
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable);
            }
            let earlier_ambiguity = *possible_write;
            *possible_write = true;
            match self
                .client
                .put(&url)
                .header(CONTENT_LENGTH, "0")
                .send()
                .await
            {
                Ok(resp) if resp.status() == StatusCode::NO_CONTENT => return Ok(receipt()),
                Ok(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS => {
                    *possible_write = earlier_ambiguity;
                    self.wait_for_authenticated_retry(resp, deadline).await?;
                    continue;
                }
                Ok(resp)
                    if resp.status().is_client_error()
                        && resp.status() != StatusCode::REQUEST_TIMEOUT =>
                {
                    *possible_write = earlier_ambiguity;
                    return Err(Failure::from_status(resp.status()));
                }
                Err(e) if e.is_connect() => {
                    *possible_write = earlier_ambiguity;
                    return Err(Failure::Unavailable);
                }
                _ => (),
            }
            // Retry this idempotent PUT once, after repeating scope and target checks.
            if earlier_ambiguity {
                return Err(Failure::Unavailable);
            }
        }
    }
}

fn valid_emoji(s: &str) -> bool {
    emojis::get(s).is_some()
        || s.split_once(':').is_some_and(|(name, id)| {
            (2..=32).contains(&name.len())
                && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                && valid_id(id)
        })
}

fn has_own_reaction(message: &Value, emoji: &str) -> bool {
    message["reactions"].as_array().is_some_and(|reactions| {
        reactions.iter().any(|r| {
            if r["me"] != true {
                return false;
            }
            match emoji.split_once(':') {
                Some((_, id)) => r["emoji"]["id"] == id,
                None => {
                    r["emoji"]["id"].is_null()
                        && r["emoji"]["name"]
                            .as_str()
                            .and_then(emojis::get)
                            .map(|e| e.as_str())
                            == emojis::get(emoji).map(|e| e.as_str())
                }
            }
        })
    })
}

async fn read_json(mut response: Response, limit: usize) -> Result<Value> {
    let mut bytes = vec![];
    while let Some(chunk) = response.chunk().await.map_err(|_| Failure::Unavailable)? {
        if chunk.len() > limit - bytes.len() {
            return Err(Failure::Unavailable);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| Failure::Unavailable)
}

async fn rate_limit_wait(response: Response, deadline: Instant) -> Result<()> {
    let delay = rate_limit_delay(response).await?;
    wait_for_retry(delay, deadline).await
}

async fn wait_for_retry(delay: Duration, deadline: Instant) -> Result<()> {
    let until = Instant::now()
        .checked_add(delay)
        .filter(|t| *t < deadline)
        .ok_or(Failure::Unavailable)?;
    sleep_until(until).await;
    Ok(())
}

async fn rate_limit_delay(response: Response) -> Result<Duration> {
    let header = retry_after(response.headers());
    match header {
        Some(delay) => Ok(delay),
        None => body_retry_after(&read_json(response, 4096).await?).ok_or(Failure::Unavailable),
    }
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds = headers
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())?
        .parse()
        .ok()?;
    retry_duration(seconds)
}

fn body_retry_after(body: &Value) -> Option<Duration> {
    retry_duration(body["retry_after"].as_f64()?)
}

fn retry_duration(seconds: f64) -> Option<Duration> {
    Some(
        Duration::try_from_secs_f64(seconds)
            .ok()?
            .max(Duration::from_millis(1)),
    )
}

#[cfg(test)]
mod tests;
