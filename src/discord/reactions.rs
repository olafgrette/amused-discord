use super::*;
use crate::journal::reactions::ReactionContext;

impl Discord {
    // A Gateway reaction has no message body. Check the current target once
    // per batch, including on retry, before exposing even the reactor IDs.
    pub(super) async fn reaction_view(
        &self,
        journal: &Journal,
        route: &Route,
        queued: &Value,
        bot: &str,
        deadline: Instant,
    ) -> Result<DeliveryView> {
        let mut targets = Vec::new();
        for (id, changes) in queued["targets"].as_object().ok_or(Failure::Invalid)? {
            if !valid_id(id) {
                return Err(Failure::Invalid);
            }
            let raw = match self.get_message(route, id, deadline).await {
                Err(Failure::Missing) => {
                    return Ok(DeliveryView::DiscardReactionTarget(id.clone(), None));
                }
                result => result?,
            };
            let Some(mut target) = self.reaction_target(route, bot, id, &raw, changes) else {
                return Ok(DeliveryView::DiscardReactionTarget(id.clone(), None));
            };
            let edited = match journal
                .reaction_context(route, &raw, target["reply_to"].as_str(), now_seconds())
                .map_err(|_| Failure::Unavailable)?
            {
                ReactionContext::Current { edited } => edited,
                ReactionContext::Unverified => {
                    // A failed partial edit may leave only a clock, without a
                    // digest to prove REST's shorter timestamp. Keep withdrawals
                    // deliverable without attaching an unverified question.
                    target = json!({"message_id":id, "context_state":"unavailable",
                        "changes":target["changes"].take()});
                    None
                }
            };
            for change in target["changes"].as_array_mut().ok_or(Failure::Invalid)? {
                let row = change
                    .as_object_mut()
                    .and_then(|c| c.remove("row_id"))
                    .and_then(|v| v.as_i64())
                    .ok_or(Failure::Invalid)?;
                let observed = change["observed_at_unix"]
                    .as_i64()
                    .ok_or(Failure::Invalid)?;
                if change["action"] == "add"
                    && (edited.is_some_and(|t| t > observed)
                        || (change["is_owner"] == true
                            && !self.owner_still_reacts(route, id, change, deadline).await?))
                {
                    return Ok(DeliveryView::DiscardReactionTarget(id.clone(), Some(row)));
                }
            }
            targets.push(target);
        }
        let mut body = json!({"v":1, "event":"reactions", "guild_id":route.guild_id,
            "channel_id":route.channel_id,"targets":targets});
        self.config.stamp_policy(&route.channel_id, &mut body);
        // Preserve the full question whenever possible. Keep every actor and
        // decision together even if several long questions share the batch.
        if ascii_json_len(&body) > 60 * 1024 {
            for target in body["targets"].as_array_mut().unwrap() {
                let Some(text) = target["text"].as_str() else {
                    continue;
                };
                if let Some((end, _)) = text.char_indices().nth(160) {
                    target["text"] = text[..end].into();
                    target["text_truncated"] = true.into();
                }
            }
            if ascii_json_len(&body) > 60 * 1024 {
                return Err(Failure::Invalid);
            }
        }
        Ok(DeliveryView::Ready {
            body,
            image: None,
            observation: None,
        })
    }

    // Gateway gaps can lose a withdrawal. Counts cannot establish which
    // user remains. Ask for one ID immediately after the owner's predecessor.
    async fn owner_still_reacts(
        &self,
        route: &Route,
        message: &str,
        change: &Value,
        deadline: Instant,
    ) -> Result<bool> {
        let emoji = &change["emoji"];
        let Some(name) = emoji["name"].as_str() else {
            return Ok(false);
        };
        let key = match emoji["id"].as_str() {
            Some(id) => format!("{name}:{id}"),
            None => name.to_owned(),
        };
        let encoded: String = url::form_urlencoded::byte_serialize(key.as_bytes()).collect();
        let kind = u8::from(change["burst"] == true);
        let after = self
            .config
            .owner_user_id
            .parse::<u64>()
            .map_err(|_| Failure::Invalid)?
            - 1;
        let path = format!(
            "/channels/{}/messages/{message}/reactions/{encoded}?type={kind}&after={after}&limit=1",
            route.channel_id
        );
        let users = match self.get(&path, deadline).await {
            Err(Failure::Missing) => return Ok(false),
            result => result?,
        };
        let users = users.as_array().ok_or(Failure::Unavailable)?;
        Ok(
            matches!(users.as_slice(), [u] if u["id"]==self.config.owner_user_id
            && u.get("bot").is_none_or(|v|v==false)
            && u.get("system").is_none_or(|v|v==false)),
        )
    }

    fn reaction_target(
        &self,
        route: &Route,
        bot: &str,
        id: &str,
        raw: &Value,
        changes: &Value,
    ) -> Option<Value> {
        let row = project(raw, route, None, bot, &self.config)?;
        if row["message_id"] != id
            || row["event"] != "posted"
            || !Self::is_own_post(raw, route, bot, row["reply_to"].as_str())
            || (!raw["edited_timestamp"].is_null() && !row["edited_timestamp"].is_string())
        {
            return None;
        }
        let mut changes = changes.clone();
        for change in changes.as_array_mut()? {
            let actor = change["user_id"]
                .as_str()
                .filter(|u| valid_id(u) && *u != bot)?;
            change["is_owner"] = (actor == self.config.owner_user_id).into();
            change["emoji"] = crate::message::emoji(&change["emoji"], &self.config)?;
        }
        let mut target = json!({
            "message_id":id, "text":row["text"], "reply_to":row["reply_to"],
            "timestamp":row["timestamp"], "edited_timestamp":row["edited_timestamp"],
            "changes":changes,
        });
        if row["truncated_fields"]
            .as_array()
            .is_some_and(|a| a.iter().any(|k| k == "text"))
        {
            target["text_truncated"] = true.into();
        }
        Some(target)
    }
}
