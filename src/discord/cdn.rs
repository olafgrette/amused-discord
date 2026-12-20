use super::Discord;
use crate::{media::MAX_SOURCE_BYTES, uploads::attachment_source};
use reqwest::header::{CONTENT_LENGTH, LOCATION};
use reqwest::{StatusCode, Url};
use serde_json::Value;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

pub(super) fn attachment_url(
    origin: &str,
    channel: &str,
    id: &str,
    filename: &str,
    raw: &str,
) -> Option<Url> {
    let (url, name) = attachment_source(origin, channel, id, raw)?;
    (filename == name).then_some(url)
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

pub(super) async fn download(
    discord: &Discord,
    channel: &str,
    attachment: &Value,
    size: Option<usize>,
    remaining: &mut usize,
    deadline: Instant,
) -> Result<Vec<u8>, FetchError> {
    let id = attachment["id"].as_str().ok_or(FetchError::InvalidSource)?;
    let filename = attachment["filename"]
        .as_str()
        .ok_or(FetchError::InvalidSource)?;
    let validate = |raw: &str| attachment_url(&discord.cdn_origin, channel, id, filename, raw);
    let url = attachment["url"]
        .as_str()
        .and_then(validate)
        .ok_or(FetchError::InvalidSource)?;
    for attempt in 0..2 {
        if size.map_or(*remaining == 0, |n| n > *remaining) {
            return Err(FetchError::BatchLimit);
        }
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
                if deadline <= retry_at {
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
            .then_some(bytes)
            .ok_or(FetchError::Failed);
    }
    Err(FetchError::Failed)
}

#[cfg(test)]
#[test]
fn url_requires_the_scoped_origin_ids_and_one_filename() {
    let origin = "https://cdn.discordapp.com";
    let parse = |url: &str| attachment_url(origin, "81", "85", "a +é.png", url);
    let good = format!("{origin}/attachments/81/85/a%20+%C3%A9.png?hm=fixture");
    assert!(parse(&good).is_some());
    for bad in [
        good.replace("https:", "http:"),
        good.replace(".com/", ".com:404/"),
        good.replace(".com/", ".com.example.invalid/"),
        good.replace(".com/", ".com@example.invalid/"),
        good.replace("cdn.", "user@cdn."),
        good.replace("/81/", "/82/"),
        good.replace("/85/", "/86/"),
        good.replace("/85/", "/86/../85/"),
        good.replace("a%20+", "a%2f+"),
        good.replace("a%20+", "a%5c+"),
        good.replace("a%20+", "../a%20+"),
        good.replace("a%20+", "b%20+"),
        good.replace(".png?", ".png#ignored?"),
    ] {
        assert!(parse(&bad).is_none());
    }
    assert!(
        attachment_url(
            origin,
            "81",
            "85",
            ".. ",
            &format!("{origin}/attachments/81/85/.. ")
        )
        .is_none()
    );
}
