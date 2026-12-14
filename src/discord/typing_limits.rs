use super::{
    Discord, Failure, Result, Route, body_retry_after, read_json, retry_after, wait_for_retry,
};
use reqwest::{Response, StatusCode, header::CONTENT_LENGTH};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

const MISSING_RETRY_AFTER: Duration = Duration::from_secs(7);

// The Discord client outlives a local broker connection. Typing after a
// reconnect still has to respect the bot's last Discord response.
#[derive(Default)]
pub(super) struct TypingLimits {
    global: Bucket,
    global_delay_resolved: watch::Sender<()>,
    channels: HashMap<String, Bucket>,
}

#[derive(Default)]
struct Bucket {
    known: Option<Cooldown>,
    reading_delay: usize,
}

impl Bucket {
    fn remaining(&self, now: Instant) -> Option<Duration> {
        if self.reading_delay > 0 {
            return None;
        }
        Some(
            self.known
                .as_ref()
                .map_or(Duration::ZERO, |c| c.remaining(now)),
        )
    }
}

struct Cooldown {
    since: Instant,
    delay: Duration,
}

impl Cooldown {
    fn remaining(&self, now: Instant) -> Duration {
        self.delay
            .saturating_sub(now.saturating_duration_since(self.since))
    }
}

impl TypingLimits {
    fn allowed(&self, channel: &str, now: Instant) -> bool {
        std::iter::once(&self.global)
            .chain(self.channels.get(channel))
            .all(|bucket| bucket.remaining(now) == Some(Duration::ZERO))
    }

    fn bucket(&mut self, typing_channel: Option<&str>, global: bool) -> Option<&mut Bucket> {
        if global {
            Some(&mut self.global)
        } else {
            // Only configured channels reach POST /typing.
            typing_channel.map(|channel| self.channels.entry(channel.to_owned()).or_default())
        }
    }

    fn record(
        &mut self,
        typing_channel: Option<&str>,
        global: bool,
        since: Instant,
        delay: Duration,
    ) {
        let Some(bucket) = self.bucket(typing_channel, global) else {
            return;
        };
        let now = Instant::now();
        let new = Cooldown { since, delay };
        if bucket
            .known
            .as_ref()
            .is_some_and(|old| old.remaining(now) >= new.remaining(now))
        {
            return;
        }
        bucket.known = Some(new);
    }
}

// Discord may announce the scope in the headers and the duration only in the
// body. Block that bucket during the read. On cancellation install a fallback;
// a valid short duration must remain usable within the original deadline.
struct ReadingDelay<'a> {
    limits: &'a Mutex<TypingLimits>,
    channel: Option<&'a str>,
    header_global: bool,
    since: Instant,
    resolved: Option<(bool, Duration)>,
}

impl Drop for ReadingDelay<'_> {
    fn drop(&mut self) {
        let mut limits = self.limits.lock().unwrap();
        if let Some(bucket) = limits.bucket(self.channel, self.header_global) {
            bucket.reading_delay -= 1;
        }
        let (global, delay) = self
            .resolved
            .unwrap_or((self.header_global, MISSING_RETRY_AFTER));
        limits.record(self.channel, global, self.since, delay);
        if self.header_global && limits.global.reading_delay == 0 {
            limits.global_delay_resolved.send_replace(());
        }
    }
}

impl Discord {
    pub(super) fn global_limit_clear(&self) -> bool {
        self.typing_limits
            .lock()
            .unwrap()
            .global
            .remaining(Instant::now())
            == Some(Duration::ZERO)
    }

    pub(super) async fn wait_for_authenticated_retry(
        &self,
        response: Response,
        deadline: Instant,
    ) -> Result<()> {
        let delay = self.observe_rate_limit(None, response, deadline).await?;
        wait_for_retry(delay, deadline).await
    }

    pub(super) async fn wait_for_global_limit(&self, deadline: Instant) -> Result<()> {
        loop {
            // Subscribe under the same lock as the read so a body completing
            // between this check and the await cannot strand other requests.
            let remaining = {
                let limits = self.typing_limits.lock().unwrap();
                limits
                    .global
                    .remaining(Instant::now())
                    .ok_or_else(|| limits.global_delay_resolved.subscribe())
            };
            match remaining {
                Ok(Duration::ZERO) => return Ok(()),
                Ok(delay) => wait_for_retry(delay, deadline).await?,
                Err(mut resolved) => {
                    timeout_at(deadline, resolved.changed())
                        .await
                        .map_err(|_| Failure::Unavailable)?
                        .map_err(|_| Failure::Unavailable)?;
                }
            }
        }
    }

    pub(super) fn typing_allowed(&self, route: &Route) -> bool {
        self.typing_limits
            .lock()
            .unwrap()
            .allowed(&route.channel_id, Instant::now())
    }

    pub(super) async fn post_typing(&self, route: &Route, deadline: Instant) -> Result<()> {
        if Instant::now() >= deadline || !self.typing_allowed(route) {
            return Err(Failure::Unavailable);
        }
        let request = self
            .client
            .post(format!(
                "{}/channels/{}/typing",
                self.base, route.channel_id
            ))
            .header(CONTENT_LENGTH, 0);
        let response = timeout_at(deadline, request.send())
            .await
            .map_err(|_| Failure::Unavailable)?
            .map_err(|_| Failure::Unavailable)?;
        match response.status() {
            StatusCode::NO_CONTENT => Ok(()),
            StatusCode::TOO_MANY_REQUESTS => {
                self.observe_rate_limit(Some(&route.channel_id), response, deadline)
                    .await?;
                Err(Failure::Unavailable)
            }
            status => Err(Failure::from_status(status)),
        }
    }

    // A GET can announce a bot-wide limit during any stage of typing
    // preflight. Only a rate limit on POST /typing belongs to its channel.
    pub(super) fn observe_rate_limit<'a>(
        &'a self,
        typing_channel: Option<&'a str>,
        response: Response,
        deadline: Instant,
    ) -> impl Future<Output = Result<Duration>> + 'a {
        let since = Instant::now();
        let headers = response.headers();
        let scope = headers.get("x-ratelimit-scope");
        let global = scope.is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"global"))
            || headers
                .get("x-ratelimit-global")
                .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"));
        let header_delay = retry_after(headers);
        let complete_delay = header_delay.filter(|_| global || scope.is_some());
        // Publish header evidence synchronously. Create Message must expose the
        // limit to other requests even while its SQLite rejection write blocks.
        let mut pending = if let Some(delay) = header_delay {
            self.typing_limits
                .lock()
                .unwrap()
                .record(typing_channel, global, since, delay);
            None
        } else {
            if let Some(bucket) = self
                .typing_limits
                .lock()
                .unwrap()
                .bucket(typing_channel, global)
            {
                bucket.reading_delay += 1;
            }
            Some(ReadingDelay {
                limits: &self.typing_limits,
                channel: typing_channel,
                header_global: global,
                since,
                resolved: None,
            })
        };
        async move {
            if let Some(delay) = complete_delay {
                return Ok(delay.saturating_sub(since.elapsed()));
            }
            let body_deadline = header_delay
                .and_then(|delay| since.checked_add(delay))
                .map_or(deadline, |retry_at| deadline.min(retry_at));
            if let Ok(Ok(body)) = timeout_at(body_deadline, read_json(response, 4096)).await {
                let global = global || body["global"] == true;
                let delay = header_delay.or_else(|| body_retry_after(&body));
                let effective = delay.unwrap_or(MISSING_RETRY_AFTER);
                if let Some(pending) = &mut pending {
                    pending.resolved = Some((global, effective));
                } else {
                    self.typing_limits.lock().unwrap().record(
                        typing_channel,
                        global,
                        since,
                        effective,
                    );
                }
                return delay
                    .map(|d| d.saturating_sub(since.elapsed()))
                    .ok_or(Failure::Unavailable);
            }
            header_delay
                .map(|d| d.saturating_sub(since.elapsed()))
                .ok_or(Failure::Unavailable)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_cooldowns_never_shorten_an_existing_limit() {
        let mut limits = TypingLimits::default();
        let now = Instant::now();
        limits.record(None, true, now, Duration::from_secs(15));
        limits.record(Some("82"), true, now, Duration::from_secs(1));
        limits.record(Some("81"), false, now, Duration::from_secs(30));
        assert!(!limits.allowed("82", now + Duration::from_secs(14)));
        assert!(limits.allowed("82", now + Duration::from_secs(15)));
        assert!(!limits.allowed("81", now + Duration::from_secs(29)));
        assert!(limits.allowed("81", now + Duration::from_secs(30)));
    }
}
