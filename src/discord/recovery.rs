use super::*;
use crate::{intake::author_revision_in_guild, message::attachment};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostLookup<'a> {
    channel_id: &'a str,
    send_id: &'a str,
}

impl Discord {
    /// A directed post need not have a message to look it up under. A lookup
    /// can never reserve the UUID or dispatch a new post.
    pub(super) async fn recover_post(
        &self,
        journal: &Journal,
        args: &Value,
        deadline: Instant,
    ) -> Result<Value> {
        let lookup = PostLookup::deserialize(args).map_err(|_| Failure::Invalid)?;
        let route = self.route(lookup.channel_id)?;
        let send_id = Uuid::parse_str(lookup.send_id).map_err(|_| Failure::Invalid)?;
        self.outbound_access(route, deadline).await?;
        let receipt = journal
            .post_by_send_id(route, &send_id.to_string())
            .map_err(|_| Failure::Unavailable)?
            .ok_or(Failure::Unavailable)?;
        Ok(self.receipt_view(receipt))
    }

    /// The policy may have changed since the receipt was recorded. Preserve
    /// evidence of the write even when its text can no longer leave the service.
    pub(super) fn receipt_view(&self, mut receipt: Value) -> Value {
        if let Some(text) = receipt["text"].as_str() {
            match self.config.inbound_text(text) {
                Some(admitted) => receipt["text"] = admitted.into(),
                None => {
                    let fields = receipt.as_object_mut().expect("receipt with text");
                    fields.remove("text");
                    fields.remove("attachments");
                    receipt["context_state"] = "filtered".into();
                }
            }
        }
        if let Some(files) = receipt["attachments"].as_array() {
            receipt["attachments"] = files
                .iter()
                .filter_map(|file| attachment(file, &self.config))
                .collect();
        }
        receipt
    }

    async fn recovery_trigger(
        &self,
        journal: &Journal,
        route: &Route,
        parent: &str,
        bot: &str,
        deadline: Instant,
    ) -> Result<Value> {
        let state = journal
            .target_state(route, parent, now_seconds())
            .map_err(|_| Failure::Unavailable)?;
        let summary = |state: &str| json!({"state":state, "message_id":parent});
        if state != "active" {
            return Ok(summary(state));
        }
        let raw = match self.get_message(route, parent, deadline).await {
            Ok(raw) => raw,
            Err(Failure::Missing) => return Ok(summary("deleted")),
            Err(err) => return Err(err),
        };
        if raw["id"] != parent
            || raw["channel_id"] != route.channel_id
            || raw
                .get("guild_id")
                .is_some_and(|guild| guild != &route.guild_id)
        {
            return Ok(summary("unavailable"));
        }
        let Some(mut body) = crate::message::project_fields(&raw, route, None, bot, &self.config)
        else {
            return Ok(summary(
                if !raw["webhook_id"].is_null()
                    || raw["content"]
                        .as_str()
                        .is_some_and(|s| self.config.inbound_text(s).is_none())
                {
                    "filtered"
                } else {
                    "unavailable"
                },
            ));
        };
        if body["event"] != "create"
            || !matches!(body["type"].as_u64(), Some(0 | 19))
            || body["author_is_bot"].as_bool()
                != journal
                    .target_is_bot(route, parent)
                    .map_err(|_| Failure::Unavailable)?
            || (body["author_is_bot"] == true && body["is_agent_trigger"] != true)
            || body["author_id"].as_str()
                != journal
                    .admitted_author(route, parent)
                    .map_err(|_| Failure::Unavailable)?
                    .as_deref()
        {
            return Ok(summary("unavailable"));
        }
        body.as_object_mut()
            .expect("projected message")
            .remove("is_agent_trigger");
        let mut body = crate::message::finish_projection(body, None).ok_or(Failure::Unavailable)?;
        let revision =
            author_revision_in_guild(&raw, body["reply_to"].as_str(), Some(&route.guild_id));
        if let Some(quoted) = body["reply_to"].as_str()
            && let Some(state) = journal
                .parent_state(route, quoted)
                .map_err(|_| Failure::Unavailable)?
        {
            body["reply_context"] = json!({"state":state});
        }
        // Gateway intake can withdraw the trigger while the REST read is
        // outstanding. Return its current visibility before disclosing text.
        let state = journal
            .target_revision_state(route, parent, &revision, now_seconds())
            .map_err(|_| Failure::Unavailable)?;
        if state != "active" {
            return Ok(summary(state));
        }
        body["state"] = state.into();
        Ok(body)
    }

    pub(super) async fn recovery_page(
        &self,
        journal: &Journal,
        args: ReadArgs<'_>,
        parent: &str,
        deadline: Instant,
    ) -> Result<Value> {
        let route = self.route(args.channel_id)?;
        if !valid_id(parent) {
            return Err(Failure::Invalid);
        }
        let limit = page_limit(args.limit)?;
        let prefix = format!(
            "replies:{}:{}:{}:{parent}:",
            route.guild_id, route.channel_id, route.session_id
        );
        let after = match args.cursor {
            None => 0,
            Some(cursor) => cursor
                .strip_prefix(&prefix)
                .filter(|s| *s == "0" || valid_id(s))
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Failure::Invalid)?,
        };
        let bot = self.outbound_access(route, deadline).await?;
        let mut page = json!({"entries":[], "next_cursor":null});
        self.config.stamp_policy(&route.channel_id, &mut page);
        if args.cursor.is_none() {
            page["trigger"] = self
                .recovery_trigger(journal, route, parent, &bot, deadline)
                .await?;
        }
        let rows = journal
            .entries(route, parent, after, limit + 1)
            .map_err(|_| Failure::Unavailable)?;
        let has_more = rows.len() > limit;
        let mut size = ascii_json_len(&page);
        let mut position = after;
        let mut entries = Vec::new();
        for (index, (id, row)) in rows.into_iter().take(limit).enumerate() {
            let row = self.receipt_view(row);
            let next_size = size + ascii_json_len(&row) + usize::from(index != 0);
            // Reserve room for a continuation at this position even on the last row.
            let cursor = format!("{prefix}{id}");
            if next_size + cursor.len() + 2 > PAGE_BYTES {
                if args.cursor.is_some() && entries.is_empty() {
                    return Err(Failure::Unavailable);
                }
                page["next_cursor"] = format!("{prefix}{position}").into();
                break;
            }
            entries.push(row);
            position = id;
            size = next_size;
            if has_more && entries.len() == limit {
                page["next_cursor"] = cursor.into();
            }
        }
        page["entries"] = entries.into();
        Ok(page)
    }
}
