use super::Discord;
use crate::{media::MAX_SOURCE_BYTES, uploads::attachment_source};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, LOCATION};
use reqwest::{StatusCode, Url};
use serde_json::Value;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

pub(super) fn attachment_url(
    origin: &str,
    channel: &str,
    id: &str,
    filename: Option<&str>,
    raw: &str,
) -> Option<Url> {
    let (url, name) = attachment_source(origin, channel, id, raw)?;
    filename
        .is_none_or(|expected| expected == name)
        .then_some(url)
}

pub(super) enum FetchError {
    InvalidSource,
    Expired,
    Transient,
    RetryAfterWait,
    Failed,
    BatchLimit,
    TooLarge,
}

pub(super) fn still_image_type(content_type: &str) -> bool {
    let mime = content_type.split(';').next().unwrap_or_default().trim();
    [
        "image/png",
        "image/jpeg",
        "image/jpg",
        "image/pjpeg",
        "image/x-png",
    ]
    .iter()
    .any(|expected| mime.eq_ignore_ascii_case(expected))
}

pub(super) struct Body {
    pub bytes: Vec<u8>,
    pub claims_still_image: bool,
}

pub(super) async fn download(
    discord: &Discord,
    channel: &str,
    attachment: &Value,
    size: impl Into<Option<usize>>,
    remaining: &mut usize,
    command_deadline: Option<Instant>,
) -> Result<Body, FetchError> {
    let size = size.into();
    let id = attachment["id"].as_str().ok_or(FetchError::InvalidSource)?;
    let validate = |raw: &str| {
        attachment_url(
            &discord.cdn_origin,
            channel,
            id,
            attachment["filename"].as_str(),
            raw,
        )
    };
    let url = attachment["url"]
        .as_str()
        .and_then(validate)
        .ok_or(FetchError::InvalidSource)?;
    for attempt in 0..2 {
        if size.map_or(*remaining == 0, |n| n > *remaining) {
            return Err(FetchError::BatchLimit);
        }
        // Live image delivery caps each attempt. An explicit fetch gets the
        // command's remaining time, including any wait Discord requests.
        let deadline = command_deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(4));
        if Instant::now() >= deadline {
            return Err(FetchError::Failed);
        }
        let retry_deadline = (attempt == 0).then_some(deadline);
        let fetch = fetch(
            discord,
            url.clone(),
            size,
            &validate,
            retry_deadline,
            remaining,
        );
        match timeout_at(deadline, fetch).await {
            Ok(Err(FetchError::RetryAfterWait)) => continue,
            Ok(Err(FetchError::Transient)) | Err(_) if attempt == 0 => {
                let retry_at = Instant::now() + Duration::from_millis(100);
                if command_deadline.is_some_and(|end| end <= retry_at) {
                    return Err(FetchError::Failed);
                }
                tokio::time::sleep_until(retry_at).await;
            }
            Ok(result) => return result,
            Err(_) => break,
        }
    }
    Err(FetchError::Failed)
}

async fn fetch(
    discord: &Discord,
    mut url: Url,
    size: Option<usize>,
    validate: &impl Fn(&str) -> Option<Url>,
    retry_deadline: Option<Instant>,
    remaining: &mut usize,
) -> Result<Body, FetchError> {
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
                super::rate_limit_wait(response, retry_deadline.ok_or(FetchError::Failed)?)
                    .await
                    .map_err(|_| FetchError::Failed)?;
                return Err(FetchError::RetryAfterWait);
            }
            status if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT => {
                return Err(FetchError::Transient);
            }
            _ => return Err(FetchError::Failed),
        }
        let length = response
            .headers()
            .get(CONTENT_LENGTH)
            .map(|value| {
                value
                    .to_str()
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or(FetchError::Failed)
            })
            .transpose()?;
        if size
            .zip(length)
            .is_some_and(|(expected, actual)| expected != actual)
        {
            return Err(FetchError::Failed);
        }
        let expected = size.or(length);
        if expected.is_some_and(|n| n > MAX_SOURCE_BYTES) {
            return Err(FetchError::TooLarge);
        }
        if expected.is_some_and(|n| n > *remaining) {
            return Err(FetchError::BatchLimit);
        }
        let claims_still_image = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(still_image_type);
        let mut bytes = Vec::with_capacity(expected.unwrap_or(0));
        while let Some(chunk) = response.chunk().await.map_err(|_| FetchError::Transient)? {
            // Charge source bytes even when this attempt fails or its future is cancelled.
            let budget = *remaining;
            *remaining = budget.saturating_sub(chunk.len());
            let total = bytes.len().saturating_add(chunk.len());
            if expected.is_some_and(|n| total > n) {
                return Err(FetchError::Failed);
            }
            if total > MAX_SOURCE_BYTES {
                return Err(FetchError::TooLarge);
            }
            if chunk.len() > budget {
                return Err(FetchError::BatchLimit);
            }
            bytes.extend_from_slice(&chunk);
        }
        return expected
            .is_none_or(|n| bytes.len() == n)
            .then_some(Body {
                bytes,
                claims_still_image,
            })
            .ok_or(FetchError::Failed);
    }
    Err(FetchError::Failed)
}
