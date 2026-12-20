//! Discord Gateway v10. Session state and raw dispatches stay in memory.
use crate::config::valid_id;
use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Error as WsError, Message, protocol::WebSocketConfig},
};
use url::Url;

const GATEWAY: &str = "wss://gateway.discord.gg/";
const INTENTS: u32 = (1 << 0) | (1 << 9) | (1 << 10) | (1 << 15);
const FRAME_LIMIT: usize = 8 * 1024 * 1024;
const PENDING_LIMIT: usize = 8;
const REGIONAL_RESUME_LIMIT: u8 = 3;
const IO_TIMEOUT: Duration = Duration::from_secs(15);
const IDENTIFY_INTERVAL: Duration = Duration::from_secs(5);
// Space persistent failures far enough apart to protect the daily IDENTIFY budget.
const MAX_BACKOFF: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub struct GatewayControl {
    stop: watch::Receiver<bool>,
    latest_live_ms: Arc<AtomicU64>,
    pub(crate) reaction_routes: BTreeMap<String, String>,
}

impl GatewayControl {
    pub fn new(stop: watch::Receiver<bool>, previous_live_ms: u64) -> Self {
        Self {
            stop,
            latest_live_ms: Arc::new(AtomicU64::new(previous_live_ms)),
            reaction_routes: BTreeMap::new(),
        }
    }

    /// Unix milliseconds of the prior checkpoint or the latest observed live activity.
    pub fn latest_live_ms(&self) -> u64 {
        self.latest_live_ms.load(Ordering::Relaxed)
    }
}

pub struct Dispatch {
    pub bot_id: String,
    pub kind: String,
    pub data: Value,
}

/// A Discord close code that requires an operator to change the bot configuration.
#[derive(Debug)]
pub struct GatewayConfigError {
    pub code: u16,
}

impl fmt::Display for GatewayConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Discord Gateway configuration rejected (close code {})",
            self.code
        )
    }
}

impl std::error::Error for GatewayConfigError {}

#[derive(Deserialize)]
struct Payload {
    op: u16,
    #[serde(default)]
    d: Value,
    s: Option<u64>,
    t: Option<String>,
}

struct Session {
    id: String,
    bot_id: String,
    endpoint: Url,
    seq: u64,
}

#[derive(Default)]
struct State {
    session: Option<Session>,
    reaction_routes: BTreeMap<String, String>,
    pending: VecDeque<Dispatch>,
    last_identify: Option<Instant>,
    failed_regional_resumes: u8,
    possible_gap_since_ms: Option<u64>,
}

// Every variant can be logged. Never retain a peer's error message or close reason.
#[derive(Debug, PartialEq)]
enum Disconnect {
    Retry(&'static str),
    Requested,
    IntakeFull,
    InvalidSession(bool),
    Close(u16),
    Fatal(&'static str),
}

impl Disconnect {
    fn terminal_error(&self) -> Option<anyhow::Error> {
        match *self {
            Self::Close(code @ (4004 | 4010..=4014)) => Some(GatewayConfigError { code }.into()),
            Self::Fatal(reason) => Some(anyhow!("Discord Gateway stopped: {reason}")),
            _ => None,
        }
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type ConnectionResult<T> = std::result::Result<T, Disconnect>;

enum Gateway {
    Discord,
    #[cfg(test)]
    Loopback(Url),
}

impl Gateway {
    fn endpoint(&self, raw: &str) -> ConnectionResult<Url> {
        const UNTRUSTED: Disconnect = Disconnect::Fatal("untrusted gateway endpoint");
        let mut url = Url::parse(raw).map_err(|_| UNTRUSTED)?;
        let trusted = match self {
            Self::Discord => {
                let host = url.host_str().unwrap_or_default();
                let gateway_host = host == "gateway.discord.gg"
                    || host
                        .strip_suffix(".discord.gg")
                        .and_then(|label| label.strip_prefix("gateway-"))
                        .is_some_and(|region| {
                            !region.is_empty()
                                && region
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                        });
                url.scheme() == "wss" && url.port_or_known_default() == Some(443) && gateway_host
            }
            #[cfg(test)]
            Self::Loopback(base) => {
                url.scheme() == "ws"
                    && url.origin() == base.origin()
                    && match url.host() {
                        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                        _ => false,
                    }
            }
        };
        if !trusted
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.fragment().is_some()
        {
            return Err(UNTRUSTED);
        }
        url.set_query(Some("v=10&encoding=json"));
        Ok(url)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

async fn receive(ws: &mut Socket) -> ConnectionResult<Payload> {
    loop {
        let text = match ws.next().await {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            Some(Ok(Message::Close(Some(frame)))) => {
                return Err(Disconnect::Close(frame.code.into()));
            }
            Some(Err(WsError::Capacity(_))) => {
                return Err(Disconnect::Fatal("gateway message exceeds size limit"));
            }
            Some(Ok(Message::Binary(_) | Message::Frame(_))) => {
                return Err(Disconnect::Fatal("expected a JSON text frame"));
            }
            _ => return Err(Disconnect::Retry("gateway disconnected")),
        };
        let payload: Payload = serde_json::from_str(&text)
            .map_err(|_| Disconnect::Fatal("invalid gateway JSON payload"))?;
        return match payload.op {
            7 => Err(Disconnect::Requested),
            9 => match payload.d.as_bool() {
                Some(may_resume) => Err(Disconnect::InvalidSession(may_resume)),
                None => Err(Disconnect::Fatal("invalid gateway session status")),
            },
            _ => Ok(payload),
        };
    }
}

async fn send(ws: &mut Socket, payload: Value) -> ConnectionResult<()> {
    timeout(IO_TIMEOUT, ws.send(Message::Text(payload.to_string())))
        .await
        .map_err(|_| Disconnect::Retry("gateway write timed out"))?
        .map_err(|_| Disconnect::Retry("gateway write failed"))
}

impl State {
    fn start(previous_checkpoint_ms: u64, startup_ms: u64) -> Self {
        let lower_bound = if previous_checkpoint_ms == 0 {
            eprintln!("Discord Gateway starting at live traffic startup_unix_ms={startup_ms}");
            startup_ms
        } else {
            eprintln!(
                "Discord Gateway restarting with a possible gap previous_checkpoint_lower_bound_unix_ms={previous_checkpoint_ms} startup_unix_ms={startup_ms}"
            );
            previous_checkpoint_ms
        };
        Self {
            possible_gap_since_ms: Some(lower_bound),
            ..Default::default()
        }
    }

    fn endpoint<'a>(&'a self, initial: &'a Url) -> &'a Url {
        self.session
            .as_ref()
            .map_or(initial, |session| &session.endpoint)
    }

    fn finish_attempt(
        &mut self,
        initial: &Url,
        end: &Disconnect,
        latest_live_ms: u64,
    ) -> Option<anyhow::Error> {
        let accepted = self.possible_gap_since_ms.is_none();
        let regional = self.endpoint(initial).origin() != initial.origin();
        let terminal = end.terminal_error();
        let invalid = matches!(
            end,
            Disconnect::InvalidSession(false) | Disconnect::Close(4007 | 4009)
        );
        // READY/RESUMED confirms the route. A local buffer limit is a deliberate
        // pause with a valid cursor, even when it interrupts a long replay.
        if regional && !accepted && terminal.is_none() && !invalid && *end != Disconnect::IntakeFull
        {
            self.failed_regional_resumes += 1;
        } else {
            self.failed_regional_resumes = 0;
        }

        let bound = *self.possible_gap_since_ms.get_or_insert(latest_live_ms);
        if invalid || self.failed_regional_resumes >= REGIONAL_RESUME_LIMIT {
            eprintln!(
                "Discord Gateway starting a fresh session possible_gap_lower_bound_unix_ms={bound} failed_regional_resumes={} cause={end:?}",
                self.failed_regional_resumes
            );
            self.session = None;
            self.failed_regional_resumes = 0;
        } else if terminal.is_some() {
            eprintln!(
                "Discord Gateway intake stopped possible_gap_lower_bound_unix_ms={bound} cause={end:?}"
            );
        }
        terminal
    }

    async fn drain(&mut self, tx: &mpsc::Sender<Dispatch>) {
        while let Some(dispatch) = self.pending.pop_front() {
            if tx.send(dispatch).await.is_err() {
                break;
            }
        }
    }

    fn sequence(&self) -> Option<u64> {
        self.session.as_ref().map(|session| session.seq)
    }

    fn authenticate(&mut self, token: &str) -> Value {
        match &self.session {
            Some(session) => json!({
                "op": 6,
                "d": { "token": token, "session_id": session.id, "seq": session.seq }
            }),
            None => {
                self.last_identify = Some(Instant::now());
                json!({
                    "op": 2,
                    "d": {
                        "token": token,
                        "intents": INTENTS,
                        "compress": false,
                        "properties": {
                            "os": std::env::consts::OS,
                            "browser": "amused-discord",
                            "device": "amused-discord"
                        }
                    }
                })
            }
        }
    }

    fn dispatch(&mut self, gateway: &Gateway, payload: Payload) -> ConnectionResult<()> {
        let kind = payload
            .t
            .ok_or(Disconnect::Fatal("missing gateway event type"))?;
        let seq = payload
            .s
            .ok_or(Disconnect::Fatal("missing gateway sequence"))?;
        if kind == "READY" {
            let d = &payload.d;
            let invalid = || Disconnect::Fatal("invalid gateway READY");
            let id = d["session_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)?;
            let bot_id = d["user"]["id"]
                .as_str()
                .filter(|s| valid_id(s))
                .ok_or_else(invalid)?;
            let endpoint =
                gateway.endpoint(d["resume_gateway_url"].as_str().ok_or_else(invalid)?)?;
            self.session = Some(Session {
                id: id.to_owned(),
                bot_id: bot_id.to_owned(),
                endpoint,
                seq,
            });
            if let Some(start) = self.possible_gap_since_ms.take() {
                eprintln!(
                    "Discord Gateway live intake started possible_gap_lower_bound_unix_ms={start} ready_unix_ms={}",
                    now_ms()
                );
            }
            return Ok(());
        }

        let session = self
            .session
            .as_mut()
            .ok_or(Disconnect::Retry("gateway dispatched before READY"))?;
        if kind == "RESUMED" {
            self.possible_gap_since_ms = None;
        }
        if seq <= session.seq {
            return Ok(());
        }
        // The guild intent covers other rooms too. Do not buffer their events.
        let reaction = matches!(
            kind.as_str(),
            "MESSAGE_REACTION_ADD"
                | "MESSAGE_REACTION_REMOVE"
                | "MESSAGE_REACTION_REMOVE_ALL"
                | "MESSAGE_REACTION_REMOVE_EMOJI"
        ) && payload.d["channel_id"]
            .as_str()
            .and_then(|c| self.reaction_routes.get(c))
            .is_some_and(|g| payload.d["guild_id"] == *g);
        if reaction
            || matches!(
                kind.as_str(),
                "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE" | "MESSAGE_DELETE_BULK"
            )
        {
            self.pending.push_back(Dispatch {
                bot_id: session.bot_id.clone(),
                kind,
                data: payload.d,
            });
        }
        // The cursor covers only events handed to intake or retained across the socket close.
        session.seq = seq;
        Ok(())
    }
}

async fn connection(
    gateway: &Gateway,
    initial: &Url,
    token: &str,
    tx: &mpsc::Sender<Dispatch>,
    state: &mut State,
    control: &GatewayControl,
) -> ConnectionResult<()> {
    let endpoint = state.endpoint(initial);
    let config = WebSocketConfig {
        max_message_size: Some(FRAME_LIMIT),
        max_frame_size: Some(FRAME_LIMIT),
        ..Default::default()
    };
    let (mut ws, _) = timeout(
        IO_TIMEOUT,
        connect_async_with_config(endpoint.as_str(), Some(config), false),
    )
    .await
    .map_err(|_| Disconnect::Retry("gateway connection timed out"))?
    .map_err(|_| Disconnect::Retry("gateway connection failed"))?;
    let hello = timeout(IO_TIMEOUT, receive(&mut ws))
        .await
        .map_err(|_| Disconnect::Retry("gateway HELLO timed out"))??;
    let ms = hello.d["heartbeat_interval"]
        .as_u64()
        .filter(|ms| hello.op == 10 && (1..=u64::from(u32::MAX)).contains(ms))
        .ok_or(Disconnect::Retry("invalid gateway HELLO"))?;
    let start = Instant::now() + Duration::from_millis(rand::thread_rng().gen_range(0..ms));
    let interval = Duration::from_millis(ms);
    let mut heartbeat = interval_at(start, interval);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let deadline = sleep(interval);
    tokio::pin!(deadline);
    let mut awaiting_ack = false;

    send(&mut ws, state.authenticate(token)).await?;
    loop {
        tokio::select! {
            biased;
            _ = &mut deadline, if awaiting_ack => {
                return Err(Disconnect::Retry("gateway heartbeat ACK timed out"));
            }
            _ = heartbeat.tick() => {}
            slot = tx.reserve(), if !state.pending.is_empty() => {
                let Ok(slot) = slot else { return Ok(()) };
                slot.send(state.pending.pop_front().expect("pending dispatch"));
                continue;
            }
            event = receive(&mut ws) => {
                let event = event?;
                let requested_heartbeat = event.op == 1;
                match event.op {
                    0 => state.dispatch(gateway, event)?,
                    1 => {}
                    11 if awaiting_ack => awaiting_ack = false,
                    _ => continue,
                }
                if state.possible_gap_since_ms.is_none() {
                    control.latest_live_ms.store(now_ms(), Ordering::Relaxed);
                }
                if state.pending.len() == PENDING_LIMIT {
                    return Err(Disconnect::IntakeFull);
                }
                if !requested_heartbeat {
                    continue;
                }
            }
        }
        // Extra server-requested heartbeats must not extend an outstanding ACK deadline.
        if !awaiting_ack {
            deadline.as_mut().reset(Instant::now() + interval);
            awaiting_ack = true;
        }
        send(&mut ws, json!({"op":1,"d":state.sequence()})).await?;
    }
}

pub async fn run(token: &str, tx: mpsc::Sender<Dispatch>, control: GatewayControl) -> Result<()> {
    supervise(Gateway::Discord, GATEWAY, token, tx, control).await
}

#[cfg(test)]
pub(crate) async fn run_loopback(
    token: &str,
    tx: mpsc::Sender<Dispatch>,
    endpoint: &str,
    control: GatewayControl,
) -> Result<()> {
    let url = Url::parse(endpoint).map_err(|_| anyhow!("invalid loopback gateway URL"))?;
    supervise(Gateway::Loopback(url), endpoint, token, tx, control).await
}

async fn supervise(
    gateway: Gateway,
    initial: &str,
    token: &str,
    tx: mpsc::Sender<Dispatch>,
    control: GatewayControl,
) -> Result<()> {
    let initial = gateway
        .endpoint(initial)
        .map_err(|_| anyhow!("invalid initial gateway origin"))?;
    let mut state = State::start(control.latest_live_ms(), now_ms());
    state.reaction_routes.clone_from(&control.reaction_routes);
    let mut stop = control.stop.clone();
    // A dropped sender also requests shutdown. Check the current value on the first poll.
    let stopped = stop.wait_for(|requested| *requested);
    tokio::pin!(stopped);
    let mut connect_at = Instant::now();
    let mut backoff = Duration::from_secs(1);
    loop {
        if state.session.is_none()
            && let Some(last) = state.last_identify
        {
            connect_at = connect_at.max(last + IDENTIFY_INTERVAL);
        }
        tokio::select! {
            biased;
            _ = &mut stopped => break,
            _ = tx.closed() => return Ok(()),
            _ = sleep_until(connect_at) => {}
        }

        let started = Instant::now();
        let end = tokio::select! {
            biased;
            _ = &mut stopped => break,
            end = connection(&gateway, &initial, token, &tx, &mut state, &control) => match end {
                Ok(()) => return Ok(()),
                Err(reason) => reason,
            },
            _ = tx.closed() => return Ok(()),
        };
        if state.possible_gap_since_ms.is_none() && started.elapsed() >= MAX_BACKOFF {
            backoff = Duration::from_secs(1);
        }
        let terminal_error = state.finish_attempt(&initial, &end, control.latest_live_ms());
        if terminal_error.is_none() {
            let delay = match end {
                Disconnect::Requested if backoff == Duration::from_secs(1) => Duration::ZERO,
                Disconnect::InvalidSession(_) => backoff.max(Duration::from_millis(
                    rand::thread_rng().gen_range(1000..=5000),
                )),
                _ => backoff,
            };
            connect_at = Instant::now() + delay;
            eprintln!(
                "Discord Gateway reconnecting cause={end:?} pending={} backoff_ms={}",
                state.pending.len(),
                delay.as_millis()
            );
        }
        // Drain outside the socket loop so waiting for intake cannot block heartbeats.
        // The resume cursor already includes these buffered dispatches.
        state.drain(&tx).await;
        if let Some(error) = terminal_error {
            return Err(error);
        }
        if tx.is_closed() {
            return Ok(());
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
    state.drain(&tx).await;
    Ok(())
}

#[cfg(test)]
mod tests;
