use super::{Discord, Failure, Journal, Route, cdn};
use crate::config::valid_id;
use crate::media::MAX_SOURCE_BYTES;
use crate::uploads::{MAX_ATTACHMENTS, verified_component_uploads};
use crate::vm_source::{AttachmentUploadError, VmSource};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};

const BATCH_BYTES: usize = 20 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FetchArgs<'a> {
    channel_id: &'a str,
    message_id: &'a str,
    attachment_id: Option<&'a str>,
}

struct Fetch<'a> {
    discord: &'a Discord,
    journal: Option<&'a Journal>,
    route: &'a Route,
    message: &'a str,
    deadline: Instant,
}

struct Upload {
    raw: Value,
    // The Discord API can omit the size of media embedded in a component.
    component: bool,
}

impl Upload {
    fn size(&self) -> Result<Option<u64>> {
        if self.component && self.raw.get("size").is_none() {
            Ok(None)
        } else {
            self.raw["size"].as_u64().map(Some).ok_or("download_failed")
        }
    }
}

struct Staged {
    bytes: Vec<u8>,
    hash: String,
    path: String,
}

type Result<T> = std::result::Result<T, &'static str>;

fn refused(reason: &'static str) -> Value {
    json!({"state":"refused","reason":reason})
}

impl Discord {
    pub(super) async fn fetch_attachments(
        &self,
        journal: Option<&Journal>,
        vm: Option<&dyn VmSource>,
        args: &Value,
        deadline: Instant,
    ) -> Value {
        // An explicitly null ID must not turn a malformed single fetch into a batch.
        if args.get("attachment_id").is_some_and(Value::is_null) {
            return Failure::Invalid.response();
        }
        let Ok(args) = FetchArgs::deserialize(args) else {
            return Failure::Invalid.response();
        };
        if !valid_id(args.message_id) || args.attachment_id.is_some_and(|id| !valid_id(id)) {
            return Failure::Invalid.response();
        }
        let run = async {
            let fetch = Fetch {
                discord: self,
                journal,
                route: self
                    .message_route(journal, args.channel_id, args.message_id)
                    .map_err(|err| err.reason())?,
                message: args.message_id,
                deadline,
            };
            let vm = vm.ok_or("unavailable")?;
            let _slot = timeout_at(deadline, self.attachment_slots.acquire())
                .await
                .map_err(|_| "unavailable")?
                .map_err(|_| "unavailable")?;
            let files = timeout_at(deadline, fetch.files(None))
                .await
                .map_err(|_| "unavailable")??;
            let mut remaining = BATCH_BYTES;
            if let Some(id) = args.attachment_id {
                return Ok(fetch.one(vm, id, Some(files), &mut remaining).await);
            }

            // Use the same unambiguous identities as a single fetch, in message order.
            let ids: Vec<_> = files
                .iter()
                .filter_map(|file| file.raw["id"].as_str())
                .filter(|id| valid_id(id) && select(&files, id).is_ok())
                .map(str::to_owned)
                .collect();
            let mut first = Some(files);
            let mut results = Vec::with_capacity(ids.len());
            for id in ids {
                results.push(fetch.one(vm, &id, first.take(), &mut remaining).await);
            }
            Ok(json!({"state":"complete","results":results}))
        };
        run.await.unwrap_or_else(|reason| {
            let mut outcome = refused(reason);
            if let Some(id) = args.attachment_id {
                outcome["attachment_id"] = id.into();
            }
            outcome
        })
    }
}

impl Fetch<'_> {
    // Only the outer message can supply an attachment. Apply the standalone
    // history policy even when a caller already has its ID from an earlier event.
    async fn files(&self, expired_url: Option<&str>) -> Result<Vec<Upload>> {
        let current = async {
            let bot = self.discord.bot_with_content_access(self.deadline).await?;
            let channel = self.discord.channel(self.route, self.deadline).await?;
            self.discord
                .history_permission(&channel, &bot, self.deadline)
                .await?;
            let mut raw = self
                .discord
                .get_message(self.route, self.message, self.deadline)
                .await?;
            if raw["id"] != self.message
                || raw["channel_id"] != self.route.channel_id
                || raw
                    .get("guild_id")
                    .is_some_and(|v| v != &self.route.guild_id)
            {
                return Err(Failure::Forbidden);
            }
            let files = raw["attachments"].as_array().ok_or(Failure::Unavailable)?;
            if files.len() > MAX_ATTACHMENTS {
                return Err(Failure::Unavailable);
            }
            self.discord
                .check_message_access(self.journal, self.route, &raw, &bot)?;
            let components = verified_component_uploads(&raw, &self.route.guild_id, expired_url);
            let outer = std::mem::take(raw["attachments"].as_array_mut().unwrap());
            let mut uploads: Vec<_> = outer
                .into_iter()
                .map(|raw| Upload {
                    raw,
                    component: false,
                })
                .collect();
            for mut component in components {
                if let Some(top) = uploads.iter_mut().find(|f| f.raw["id"] == component["id"]) {
                    // A component can refresh a signature only after corroborating this
                    // unique outer record. Keep every other field from the outer upload.
                    if expired_url.is_some_and(|url| top.raw["url"] == url) {
                        top.raw["url"] = component["url"].take();
                    }
                } else {
                    if uploads.len() == MAX_ATTACHMENTS {
                        return Err(Failure::Unavailable);
                    }
                    uploads.push(Upload {
                        raw: component,
                        component: true,
                    });
                }
            }
            Ok(uploads)
        };
        current.await.map_err(|err| err.reason())
    }

    async fn one(
        &self,
        vm: &dyn VmSource,
        id: &str,
        initial: Option<Vec<Upload>>,
        remaining: &mut usize,
    ) -> Value {
        let stage = async {
            let files = match initial {
                Some(files) => files,
                None => self.files(None).await?,
            };
            self.stage(select(&files, id)?, id, remaining).await
        };
        let mut outcome = match timeout_at(self.deadline, stage).await {
            Ok(Ok(staged)) if Instant::now() < self.deadline => {
                // Once upload starts only a matching VM receipt can expose the path.
                match timeout_at(
                    self.deadline,
                    vm.write_attachment(&staged.path, &staged.bytes, self.deadline),
                )
                .await
                {
                    Ok(Ok(())) => json!({"state":"fetched","vm_path":staged.path,
                                         "bytes":staged.bytes.len(),"sha256":staged.hash}),
                    Ok(Err(AttachmentUploadError::Refused)) => refused("unavailable"),
                    Ok(Err(AttachmentUploadError::Unconfirmed)) | Err(_) => {
                        json!({"state":"unknown"})
                    }
                }
            }
            Ok(Err(reason)) => refused(reason),
            _ => refused("unavailable"),
        };
        outcome["attachment_id"] = id.into();
        outcome
    }

    async fn stage(&self, file: &Upload, id: &str, remaining: &mut usize) -> Result<Staged> {
        let size = file.size()?;
        if size.is_some_and(|n| n > MAX_SOURCE_BYTES as u64) {
            return Err("too_large");
        }
        let size = size.map(|n| n as usize);
        if size.is_some_and(|n| n > *remaining) {
            return Err("batch_limit");
        }
        let channel = &self.route.channel_id;
        let deadline = self.deadline;
        let body = match cdn::download(self.discord, channel, &file.raw, size, remaining, deadline)
            .await
        {
            Err(cdn::FetchError::Expired) => {
                let files = self.files(file.raw["url"].as_str()).await?;
                let fresh = self.rechecked(&files, file, id)?;
                cdn::download(self.discord, channel, &fresh.raw, size, remaining, deadline).await
            }
            result => result,
        };
        let staged = match body {
            Ok(bytes) => {
                let hash = format!("{:x}", Sha256::digest(&bytes));
                let path = format!(
                    "workspace/amused-discord/inbox/{channel}/{}/{id}/{hash}",
                    self.message
                );
                Ok(Staged { bytes, hash, path })
            }
            Err(cdn::FetchError::InvalidSource) => return Err("download_failed"),
            Err(cdn::FetchError::TooLarge) => Err("too_large"),
            Err(cdn::FetchError::BatchLimit) => Err("batch_limit"),
            Err(_) => Err("download_failed"),
        };

        // Recheck admission before uploading or reporting a CDN failure.
        let files = self.files(None).await?;
        self.rechecked(&files, file, id)?;
        staged
    }

    // Signed URLs can rotate independently of the immutable attachment identity.
    fn rechecked<'a>(
        &self,
        files: &'a [Upload],
        original: &Upload,
        id: &str,
    ) -> Result<&'a Upload> {
        let current = select(files, id)?;
        if current.size() != original.size()
            || ["filename", "content_type"]
                .iter()
                .any(|&key| current.raw[key] != original.raw[key])
        {
            return Err("unavailable");
        }
        cdn::attachment_url(
            &self.discord.cdn_origin,
            &self.route.channel_id,
            id,
            original.raw["filename"].as_str().ok_or("unavailable")?,
            current.raw["url"].as_str().ok_or("unavailable")?,
        )
        .ok_or("unavailable")?;
        Ok(current)
    }
}

// Discord gives each outer attachment one identity. Fail closed on a repeated ID,
// including byte-identical duplicate records, on the initial read and both rechecks.
fn select<'a>(files: &'a [Upload], id: &str) -> Result<&'a Upload> {
    let mut matching = files.iter().filter(|file| file.raw["id"] == id);
    let file = matching.next().ok_or("unavailable")?;
    if matching.next().is_some() {
        return Err("unavailable");
    }
    Ok(file)
}

#[cfg(test)]
mod tests;
