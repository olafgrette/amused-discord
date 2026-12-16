use super::{
    Attempt, ChannelAccess, Discord, Failure, Journal, Phase, Route, SUPPRESS_NOTIFICATIONS,
    SendResult, in_route, now_seconds, refused, unavailable, valid_id,
};
use crate::journal::ProactiveReservation;
use crate::journal::proactive::{ProactiveDispatch, QUIET_SECONDS, snowflake_millis};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProactiveArgs<'a> {
    channel_id: &'a str,
    opportunity_id: &'a str,
    text: &'a str,
}

impl Discord {
    pub(crate) async fn proactive_baseline(
        &self,
        route: &Route,
        deadline: Instant,
    ) -> SendResult<Option<String>> {
        let (access, _) = self.proactive_access(route, deadline).await?;
        timeout_at(deadline, self.quiet_history(route, &access, deadline))
            .await
            .map_err(|_| Failure::Unavailable.response())?
    }

    async fn proactive_access(
        &self,
        route: &Route,
        deadline: Instant,
    ) -> SendResult<(ChannelAccess, i64)> {
        let cooldown = self
            .config
            .proactive_cooldown_seconds(&route.channel_id)
            .ok_or_else(|| Failure::Forbidden.response())?;
        let access = self
            .channel_access(route, deadline)
            .await
            .map_err(|e| e.response())?;
        Ok((access, cooldown))
    }

    async fn quiet_history(
        &self,
        route: &Route,
        access: &ChannelAccess,
        deadline: Instant,
    ) -> SendResult<Option<String>> {
        access.require_write()?;
        let path = format!("/channels/{}/messages?limit=1", route.channel_id);
        let history = self.get(&path, deadline).await.map_err(|e| e.response())?;
        let gap = || refused("history_gap");
        let raw = match history.as_array().map(Vec::as_slice) {
            Some([]) => return Ok(None),
            Some([raw]) => raw,
            _ => return Err(gap()),
        };
        // All authors count, including webhooks and filtered messages. The
        // opportunity binds only the latest ID. It never projects the body.
        let id = raw["id"]
            .as_str()
            .filter(|id| valid_id(id))
            .ok_or_else(gap)?;
        let author = raw["author"]["id"]
            .as_str()
            .filter(|id| valid_id(id))
            .ok_or_else(gap)?;
        if !in_route(raw, route)
            || raw["author"].get("bot").is_some_and(|v| !v.is_boolean())
            || raw
                .get("webhook_id")
                .is_some_and(|v| !v.is_null() && !v.as_str().is_some_and(valid_id))
        {
            return Err(gap());
        }
        let created = Duration::from_millis(snowflake_millis(id).ok_or_else(gap)?);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| gap())?;
        let elapsed = now.checked_sub(created).ok_or_else(gap)?;
        if author == access.bot || elapsed < Duration::from_secs(QUIET_SECONDS as u64) {
            return Err(refused("stale"));
        }
        Ok(Some(id.to_owned()))
    }

    pub(in crate::discord) async fn post_proactive(
        &self,
        journal: &Journal,
        args: &Value,
        deadline: Instant,
    ) -> Value {
        let Ok(args) = ProactiveArgs::deserialize(args) else {
            return Failure::Invalid.response();
        };
        let Ok(uuid) = Uuid::parse_str(args.opportunity_id) else {
            return Failure::Invalid.response();
        };
        if args.text.trim().is_empty() || args.text.chars().count() > 2000 {
            return Failure::Invalid.response();
        }
        let route = match self.route(args.channel_id) {
            Ok(route) => route,
            Err(error) => return error.response(),
        };
        let (mut access, cooldown) = match self.proactive_access(route, deadline).await {
            Ok(access) => access,
            Err(failure) => return failure,
        };
        if Instant::now() >= deadline {
            return Failure::Unavailable.response();
        }
        let send_id = uuid.to_string();
        let baseline = match journal.reserve_proactive(route, &send_id, args.text, now_seconds()) {
            Ok(ProactiveReservation::Claimed { latest }) => latest,
            Ok(ProactiveReservation::Outcome(outcome)) => return outcome,
            Err(error) => return unavailable(error),
        };
        let mut attempt = Attempt {
            discord: self,
            journal,
            route,
            send_id,
            phase: Phase::Checking,
        };
        if !self.config.outgoing_allowed(args.text) {
            return attempt.finish(Failure::Filtered.response());
        }
        let nonce = URL_SAFE_NO_PAD.encode(uuid.as_bytes());
        let payload = json!({
            "content":args.text, "nonce":nonce, "enforce_nonce":true,
            "allowed_mentions":{"parse":[]}, "flags":SUPPRESS_NOTIFICATIONS
        });
        let url = format!("{}/channels/{}/messages", self.base, route.channel_id);
        let run = async {
            loop {
                if self.quiet_history(route, &access, deadline).await? != baseline {
                    return Err(refused("stale"));
                }
                if Instant::now() >= deadline {
                    return Err(Failure::Unavailable.response());
                }
                let request = self.client.post(&url).json(&payload);
                let expires_at = match journal
                    .dispatch_proactive_post(route, &attempt.send_id, cooldown, now_seconds)
                    .map_err(unavailable)?
                {
                    ProactiveDispatch::Ready { expires_at } => expires_at,
                    ProactiveDispatch::Stale => return Err(refused("stale")),
                    ProactiveDispatch::Expired => return Err(refused("expired")),
                };
                if let Some(raw) = attempt.post(request, deadline, Some(expires_at)).await? {
                    let body = self
                        .confirm_proactive(&raw, route, &access.bot, &nonce)
                        .ok_or_else(|| Failure::Unavailable.response())?;
                    return attempt.record(&raw, None, &body);
                }
                (access, _) = self.proactive_access(route, deadline).await?;
            }
        };
        let result = timeout_at(deadline, run).await;
        attempt.settle(result)
    }

    /// A room image cannot confirm a text-only opportunity.
    pub(super) fn confirm_proactive(
        &self,
        raw: &Value,
        route: &Route,
        bot: &str,
        nonce: &str,
    ) -> Option<Value> {
        Self::is_standalone_text_post(raw)
            .then(|| self.confirm_post(raw, route, bot, None, nonce))
            .flatten()
    }

    pub(crate) fn is_standalone_text_post(raw: &Value) -> bool {
        Self::standalone(raw, 0)
    }

    /// A room post carries nonblank text, one upload, or both. Callers that
    /// sent text only must still require the text-only shape.
    pub(crate) fn is_standalone_post(raw: &Value) -> bool {
        Self::standalone(raw, 0) || Self::standalone(raw, 1)
    }

    fn standalone(raw: &Value, files: usize) -> bool {
        const CROSSPOST_OR_SNAPSHOT: u64 = 1 | 2 | (1 << 14);
        let attachments = match raw.get("attachments") {
            None => Some(&[][..]),
            Some(value) => value.as_array().map(Vec::as_slice),
        };
        raw["type"] == 0
            && raw["content"]
                .as_str()
                .is_some_and(|text| files > 0 || !text.trim().is_empty())
            && attachments.is_some_and(|list| {
                list.len() == files
                    && list
                        .iter()
                        .all(|file| file["id"].as_str().is_some_and(valid_id))
            })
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
}
