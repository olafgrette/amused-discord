use super::{Discord, Failure, REST_BYTES, Result, now_seconds, read_json};
use crate::config::{Route, valid_id};
use crate::intake::author_revision_in_guild;
use crate::journal::Journal;
use crate::message::project;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::{Instant, timeout_at};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Args<'a> {
    channel_id: &'a str,
    message_id: &'a str,
    text: Option<&'a str>,
}

impl Discord {
    pub(super) async fn change_post(
        &self,
        journal: &Journal,
        command: &str,
        args: &Value,
        deadline: Instant,
    ) -> Value {
        let mut possible_write = false;
        let change = async {
            let supplied_text = args.get("text").is_some();
            let args = Args::deserialize(args).map_err(|_| Failure::Invalid)?;
            match (command, args.text) {
                ("discord.edit", Some(text)) if text.chars().count() <= 2000 => {
                    if !self.config.outgoing_allowed(text) {
                        return Err(Failure::Filtered);
                    }
                }
                ("discord.delete", None) if !supplied_text => {}
                _ => return Err(Failure::Invalid),
            }
            let route = self.route(args.channel_id)?;
            if !valid_id(args.message_id) {
                return Err(Failure::Invalid);
            }
            let post = Post {
                discord: self,
                journal,
                route,
                id: args.message_id,
                url: format!(
                    "{}/channels/{}/messages/{}",
                    self.base, route.channel_id, args.message_id
                ),
            };
            // Hold through reconciliation and journaling so a later edit cannot
            // replace the evidence for an earlier, unacknowledged edit.
            let _guard = self.mutation_lock.lock().await;
            post.change(args.text, deadline, &mut possible_write).await
        };
        match timeout_at(deadline, change)
            .await
            .unwrap_or(Err(Failure::Unavailable))
        {
            Ok(receipt) => receipt,
            Err(_) if possible_write => json!({"state":"unknown"}),
            Err(failure) => failure.response(),
        }
    }
}

struct Post<'a> {
    discord: &'a Discord,
    journal: &'a Journal,
    route: &'a Route,
    id: &'a str,
    url: String,
}

struct View {
    body: Value,
    revision: String,
    attachment_ids: Vec<String>,
    matches_text: bool,
}

impl Post<'_> {
    fn view(&self, mut raw: Value, bot: &str, text: Option<&str>) -> Result<View> {
        if raw["id"] != self.id
            || raw["channel_id"] != self.route.channel_id
            || raw
                .get("guild_id")
                .is_some_and(|guild| guild != &self.route.guild_id)
            || raw["author"]["id"] != bot
            || !raw["webhook_id"].is_null()
        {
            return Err(Failure::Forbidden);
        }
        let content = raw["content"].as_str().ok_or(Failure::Unavailable)?;
        let matches_text = Some(content) == text;
        // A new privacy policy may suppress the old caption. Verify its scope
        // through the normal projection and allow correction or removal.
        let withheld = self
            .discord
            .config
            .inbound_text(content)
            .is_none()
            .then(|| std::mem::replace(&mut raw["content"], Value::from("")));
        let mut body = project(&raw, self.route, None, bot, &self.discord.config)
            .ok_or(Failure::Unavailable)?;
        let parent = body["reply_to"].as_str();
        if raw["type"] == 19 && parent.is_none() {
            return Err(Failure::Forbidden);
        }
        let filtered = withheld.is_some();
        if let Some(content) = withheld {
            raw["content"] = content;
        }
        let revision = if filtered {
            format!(
                "filtered:{}",
                author_revision_in_guild(&raw, None, Some(&self.route.guild_id))
            )
        } else {
            author_revision_in_guild(&raw, parent, Some(&self.route.guild_id))
        };
        // The v10 PATCH retains files by ID. Never reconstruct this list from
        // optional filenames, descriptions or shortened envelope metadata.
        let attachments = raw["attachments"].as_array().ok_or(Failure::Unavailable)?;
        let mut attachment_ids = Vec::with_capacity(attachments.len());
        for file in attachments {
            let id = file["id"]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or(Failure::Unavailable)?;
            if attachment_ids.iter().any(|seen| seen == id) {
                return Err(Failure::Unavailable);
            }
            attachment_ids.push(id.to_owned());
        }
        if filtered {
            let edited_at = body.get("edited_timestamp").cloned();
            body = json!({
                "v":1, "guild_id":self.route.guild_id, "channel_id":self.route.channel_id,
                "message_id":self.id, "author_id":bot, "is_owner_message": bot == self.discord.config.owner_user_id,
                "context_state":"filtered"
            });
            if let Some(value) = edited_at {
                body["edited_timestamp"] = value;
            }
        }
        body["event"] = "update".into();
        Ok(View {
            body,
            revision,
            attachment_ids,
            matches_text,
        })
    }

    fn record_deleted(&self, bot: &str) -> Result<()> {
        let body = json!({
            "v":1, "event":"delete", "guild_id":self.route.guild_id, "channel_id":self.route.channel_id,
            "message_id":self.id, "author_id":bot, "is_owner_message": bot == self.discord.config.owner_user_id,
        });
        self.journal
            .record_change(self.route, "delete", &body, now_seconds())
            .map_err(|_| Failure::Unavailable)
    }

    fn deletion(&self, text: Option<&str>) -> Result<Value> {
        if text.is_some() {
            return Err(Failure::Missing);
        }
        Ok(json!({"state":"deleted", "channel_id":self.route.channel_id, "message_id":self.id}))
    }

    fn record_view(&self, view: &View) -> Result<Value> {
        self.journal
            .record_change(self.route, &view.revision, &view.body, now_seconds())
            .map_err(|_| Failure::Unavailable)?;
        // The envelope may retain a bounded projection of an oversized row,
        // but it cannot stand in for an exact edit receipt.
        if view.body["truncated_fields"]
            .as_array()
            .is_some_and(|fields| {
                fields
                    .iter()
                    .any(|field| field == "attachments" || field == "text")
            })
        {
            return Err(Failure::Unavailable);
        }
        let mut receipt =
            json!({"state":"edited", "channel_id":self.route.channel_id, "message_id":self.id});
        for key in ["text", "attachments", "context_state"] {
            if let Some(value) = view.body.get(key) {
                receipt[key] = value.clone();
            }
        }
        Ok(receipt)
    }

    async fn current(
        &self,
        text: Option<&str>,
        deadline: Instant,
    ) -> Result<(String, Option<View>)> {
        loop {
            let bot = self.discord.outbound_access(self.route, deadline).await?;
            let state = self
                .journal
                .post_state(self.route, self.id)
                .map_err(|_| Failure::Unavailable)?
                .ok_or(Failure::Missing)?;
            if self
                .journal
                .post_author(self.route, self.id)
                .map_err(|_| Failure::Unavailable)?
                .as_deref()
                != Some(&bot)
            {
                return Err(Failure::Forbidden);
            }
            if state == "deleted" {
                return Ok((bot, None));
            }
            if state != "posted" || Instant::now() >= deadline {
                return Err(Failure::Unavailable);
            }
            if !self.discord.global_limit_clear() {
                continue; // The access recheck waits for the shared limit.
            }
            let response = self
                .discord
                .client
                .get(&self.url)
                .send()
                .await
                .map_err(|_| Failure::Unavailable)?;
            match response.status() {
                StatusCode::OK => {
                    let raw = read_json(response, REST_BYTES).await?;
                    let view = self.view(raw, &bot, text)?;
                    return Ok((bot, Some(view)));
                }
                StatusCode::NOT_FOUND => {
                    // Only an Unknown Message at this scoped endpoint proves
                    // absence. Unknown Channel or a proxy 404 proves nothing.
                    if read_json(response, 4096).await?["code"] != 10008 {
                        return Err(Failure::Unavailable);
                    }
                    self.record_deleted(&bot)?;
                    return Ok((bot, None));
                }
                StatusCode::TOO_MANY_REQUESTS => {
                    self.discord
                        .wait_for_authenticated_retry(response, deadline)
                        .await?
                }
                status => return Err(Failure::from_status(status)),
            }
        }
    }

    async fn change(
        &self,
        text: Option<&str>,
        deadline: Instant,
        possible_write: &mut bool,
    ) -> Result<Value> {
        let mut retained = Vec::new();
        loop {
            let (bot, current) = self.current(text, deadline).await?;
            let Some(current) = current else {
                return self.deletion(text);
            };
            // On lost or malformed acknowledgement, record what the known ID
            // actually contains. Only a matching edit confirms our request.
            if *possible_write {
                let receipt = self.record_view(&current)?;
                if current.matches_text
                    && current.attachment_ids == retained
                    && (text.is_some_and(|s| !s.trim().is_empty())
                        || !current.attachment_ids.is_empty())
                {
                    return Ok(receipt);
                }
                return Err(Failure::Unavailable);
            }
            let request = match text {
                Some(content) => {
                    if content.trim().is_empty() && current.attachment_ids.is_empty() {
                        return Err(Failure::Invalid);
                    }
                    retained = current.attachment_ids;
                    let files: Vec<_> = retained.iter().map(|id| json!({"id":id})).collect();
                    self.discord.client.patch(&self.url).json(&json!({
                        "content":content, "attachments":files, "allowed_mentions":{"parse":[], "replied_user":false},
                    }))
                }
                None => self.discord.client.delete(&self.url),
            };
            if Instant::now() >= deadline {
                return Err(Failure::Unavailable);
            }
            if !self.discord.global_limit_clear() {
                continue;
            }
            *possible_write = true;
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) if error.is_connect() => {
                    *possible_write = false;
                    return Err(Failure::Unavailable);
                }
                Err(_) => continue,
            };
            match response.status() {
                StatusCode::NO_CONTENT if text.is_none() => {
                    self.record_deleted(&bot)?;
                    return self.deletion(text);
                }
                StatusCode::OK if text.is_some() => {
                    if let Ok(raw) = read_json(response, REST_BYTES).await
                        && let Ok(view) = self.view(raw, &bot, text)
                        && view.attachment_ids == retained
                        && (view.body["text"] != "" || !view.attachment_ids.is_empty())
                    {
                        return self.record_view(&view);
                    }
                }
                StatusCode::TOO_MANY_REQUESTS => {
                    *possible_write = false;
                    self.discord
                        .wait_for_authenticated_retry(response, deadline)
                        .await?;
                }
                StatusCode::NOT_FOUND => {
                    *possible_write = false;
                    if read_json(response, 4096).await?["code"] == 10008 {
                        self.record_deleted(&bot)?;
                        return self.deletion(text);
                    }
                    return Err(Failure::Unavailable);
                }
                status if status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT => {
                    *possible_write = false;
                    return Err(Failure::from_status(status));
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests;
