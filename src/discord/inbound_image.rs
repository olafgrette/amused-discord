use super::Discord;
use crate::config::Route;
use crate::intake::ImageCandidate;
use crate::media::{PreparedImage, prepare};
use reqwest::header::{CONTENT_LENGTH, LOCATION};
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

type ImageResult = Result<PreparedImage, &'static str>;

pub(super) enum Decision {
    Deliver(ImageResult),
    Recheck,
    Wait,
}

enum Download {
    Expired,
    Finished(ImageResult),
}

pub(super) struct Pending {
    attachment_id: String,
    size: usize,
    download: Download,
}

pub(super) fn metadata(id: &str, result: &ImageResult) -> Value {
    match result {
        Ok(image) => json!({
            "attachment_id":id, "state":if image.preview { "preview" } else { "inline" },
            "content_type":image.mime, "width":image.width, "height":image.height
        }),
        Err(reason) => json!({"attachment_id":id,"state":"unavailable","reason":reason}),
    }
}

/// The caller rechecks access, admission and the journaled author revision on every pass.
pub(super) async fn stage(
    discord: &Discord,
    route: &Route,
    candidate: &ImageCandidate<'_>,
    pending: &mut Option<Pending>,
) -> Decision {
    let size = match candidate.size {
        Ok(size) => size,
        Err(reason) => return Decision::Deliver(Err(reason)),
    };
    let previous = pending.take();
    let refreshed = previous.is_some();
    if let Some(previous) = previous {
        if previous.attachment_id != candidate.id || previous.size != size {
            return Decision::Wait;
        }
        if let Download::Finished(result) = previous.download {
            return Decision::Deliver(result);
        }
    }
    let mut download = download(discord, route, candidate, size).await;
    if refreshed && matches!(download, Download::Expired) {
        download = Download::Finished(Err("download_failed"));
    }
    *pending = Some(Pending {
        attachment_id: candidate.id.to_owned(),
        size,
        download,
    });
    Decision::Recheck
}

// Validate the original path before a URL parser can normalize dot segments or backslashes.
fn attachment_url(
    origin: &str,
    channel: &str,
    id: &str,
    filename: Option<&str>,
    raw: &str,
) -> Option<Url> {
    if raw.bytes().any(|b| b.is_ascii_control() || b == b' ') || raw.contains('#') {
        return None;
    }
    let path = raw.split_once('?').map_or(raw, |(path, _)| path);
    let segment = path.strip_prefix(&format!("{origin}/attachments/{channel}/{id}/"))?;
    let mut bytes = segment.bytes();
    let mut name = Vec::with_capacity(segment.len());
    while let Some(mut byte) = bytes.next() {
        if byte == b'%' {
            let high = char::from(bytes.next()?).to_digit(16)?;
            let low = char::from(bytes.next()?).to_digit(16)?;
            byte = (high * 16 + low) as u8;
        }
        if byte.is_ascii_control() || matches!(byte, b'/' | b'\\') {
            return None;
        }
        name.push(byte);
    }
    let name = std::str::from_utf8(&name).ok()?;
    if matches!(name, "" | "." | "..") || filename.is_some_and(|expected| expected != name) {
        return None;
    }
    Url::parse(raw).ok()
}

enum FetchError {
    Expired,
    Transient,
    Failed,
}

async fn download(
    discord: &Discord,
    route: &Route,
    candidate: &ImageCandidate<'_>,
    size: usize,
) -> Download {
    let validate = |raw: &str| {
        attachment_url(
            &discord.cdn_origin,
            &route.channel_id,
            candidate.id,
            candidate.attachment["filename"].as_str(),
            raw,
        )
    };
    let Some(url) = candidate.attachment["url"].as_str().and_then(validate) else {
        return Download::Finished(Err("download_failed"));
    };
    for attempt in 0..2 {
        let deadline = Instant::now() + Duration::from_secs(4);
        let fetch = fetch(discord, url.clone(), size, &validate, deadline);
        match timeout_at(deadline, fetch).await {
            Ok(Ok(bytes)) => {
                return Download::Finished(
                    prepare(bytes, true).await.map_err(|error| error.reason()),
                );
            }
            Ok(Err(FetchError::Expired)) => return Download::Expired,
            Ok(Err(FetchError::Failed)) => break,
            Ok(Err(FetchError::Transient)) | Err(_) if attempt == 0 => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            _ => break,
        }
    }
    Download::Finished(Err("download_failed"))
}

async fn fetch(
    discord: &Discord,
    mut url: Url,
    size: usize,
    validate: &impl Fn(&str) -> Option<Url>,
    deadline: Instant,
) -> Result<Vec<u8>, FetchError> {
    for _ in 0..3 {
        let mut response = discord
            .cdn
            .get(url.clone())
            .send()
            .await
            .map_err(|_| FetchError::Transient)?;
        match response.status() {
            StatusCode::OK => (),
            StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT => {
                let location = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or(FetchError::Failed)?;
                let next = url.join(location).map_err(|_| FetchError::Failed)?;
                url = validate(next.as_str()).ok_or(FetchError::Failed)?;
                continue;
            }
            StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::NOT_FOUND
            | StatusCode::GONE => return Err(FetchError::Expired),
            StatusCode::TOO_MANY_REQUESTS => {
                super::rate_limit_wait(response, deadline)
                    .await
                    .map_err(|_| FetchError::Failed)?;
                return Err(FetchError::Transient);
            }
            status if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT => {
                return Err(FetchError::Transient);
            }
            _ => return Err(FetchError::Failed),
        }
        if let Some(length) = response.headers().get(CONTENT_LENGTH)
            && length.to_str().ok().and_then(|s| s.parse::<usize>().ok()) != Some(size)
        {
            return Err(FetchError::Failed);
        }
        let mut bytes = Vec::with_capacity(size);
        while let Some(chunk) = response.chunk().await.map_err(|_| FetchError::Transient)? {
            if chunk.len() > size - bytes.len() {
                return Err(FetchError::Failed);
            }
            bytes.extend_from_slice(&chunk);
        }
        return (bytes.len() == size)
            .then_some(bytes)
            .ok_or(FetchError::Failed);
    }
    Err(FetchError::Failed)
}

#[cfg(test)]
mod tests;
