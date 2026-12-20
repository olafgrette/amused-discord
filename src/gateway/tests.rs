use super::*;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

const TOKEN: &str = "fixture-token";
const SESSION: &str = "fixture-session";
type Peer = WebSocketStream<TcpStream>;

#[test]
fn reaction_intent_drops_unrouted_payloads_before_buffering_but_advances_resume_cursor() {
    let mut state = State::default();
    state.reaction_routes.insert("81".into(), "80".into());
    let ready = serde_json::from_value(json!({"op":0,"s":1,"t":"READY","d":{
        "user":{"id":"123"},"session_id":SESSION,"resume_gateway_url":GATEWAY
    }}))
    .unwrap();
    state.dispatch(&Gateway::Discord, ready).unwrap();
    let mut seq = 1;
    for kind in [
        "MESSAGE_REACTION_ADD",
        "MESSAGE_REACTION_REMOVE",
        "MESSAGE_REACTION_REMOVE_EMOJI",
        "MESSAGE_REACTION_REMOVE_ALL",
    ] {
        for (guild, channel) in [("80", "81"), ("80", "82"), ("81", "81")] {
            seq += 1;
            let raw = json!({"op":0,"s":seq,"t":kind,"d":{"guild_id":guild,"channel_id":channel}});
            for _ in 0..2 {
                state
                    .dispatch(
                        &Gateway::Discord,
                        serde_json::from_value(raw.clone()).unwrap(),
                    )
                    .unwrap();
            }
        }
        assert_eq!(state.pending.len(), 1);
        assert_eq!(state.pending.pop_front().unwrap().kind, kind);
        assert_eq!(state.sequence(), Some(seq));
    }
}

struct Fixture {
    listener: TcpListener,
    endpoint: String,
    rx: mpsc::Receiver<Dispatch>,
    shutdown: watch::Sender<bool>,
    control: GatewayControl,
    task: JoinHandle<Result<()>>,
}

impl Fixture {
    async fn start(capacity: usize) -> Self {
        Self::with_checkpoint(capacity, 0).await
    }

    async fn with_checkpoint(capacity: usize, previous: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel(capacity);
        let initial = endpoint.clone();
        let (shutdown, stop) = watch::channel(false);
        let control = GatewayControl::new(stop, previous);
        let worker_control = control.clone();
        let task =
            tokio::spawn(async move { run_loopback(TOKEN, tx, &initial, worker_control).await });
        Self {
            listener,
            endpoint,
            rx,
            shutdown,
            control,
            task,
        }
    }

    async fn accept(&self, interval_ms: u64) -> (Peer, Value) {
        let (socket, _) = timeout(Duration::from_secs(9), self.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut peer = accept_hdr_async(socket, |request: &Request, response: Response| {
            assert_eq!(
                request.uri().path_and_query().unwrap().as_str(),
                "/?v=10&encoding=json"
            );
            Ok(response)
        })
        .await
        .unwrap();
        write(
            &mut peer,
            json!({"op":10,"d":{"heartbeat_interval":interval_ms}}),
        )
        .await;
        let auth = read(&mut peer).await;
        (peer, auth)
    }

    async fn ready(&self, peer: &mut Peer) {
        write(
            peer,
            json!({"op":0,"t":"READY","s":1,"d":{
                "user":{"id":"123"},"session_id":SESSION,"resume_gateway_url":self.endpoint
            }}),
        )
        .await;
    }

    async fn next(&mut self) -> Dispatch {
        timeout(Duration::from_secs(3), self.rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn stop(self) {
        drop(self.rx);
        timeout(Duration::from_secs(2), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

async fn write(peer: &mut Peer, value: Value) {
    peer.send(Message::Text(value.to_string())).await.unwrap();
}

async fn read(peer: &mut Peer) -> Value {
    let msg = timeout(Duration::from_secs(3), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}

async fn dispatch(peer: &mut Peer, seq: u64, kind: &str) {
    write(peer, json!({"op":0,"s":seq,"t":kind,"d":{"marker":seq}})).await;
}

// An ordered heartbeat request confirms that preceding payloads reached the client.
async fn expect_cursor(peer: &mut Peer, cursor: Value) {
    write(peer, json!({"op":1})).await;
    loop {
        let heartbeat = read(peer).await;
        assert_eq!(heartbeat["op"], 1);
        if heartbeat["d"] == cursor {
            break;
        }
        write(peer, json!({"op":11})).await;
    }
}

async fn close(peer: &mut Peer, code: u16) {
    peer.close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: "private-close-reason".into(),
    }))
    .await
    .unwrap();
}

#[test]
fn only_gateway_origins_receive_credentials() {
    for host in ["gateway.discord.gg", "gateway-us-east1-b.discord.gg"] {
        let input = format!("wss://{host}:443/?compress=zlib-stream&v=9");
        assert_eq!(
            Gateway::Discord.endpoint(&input).unwrap().as_str(),
            format!("wss://{host}/?v=10&encoding=json")
        );
    }
    for endpoint in [
        "ws://gateway.discord.gg",
        "wss://gateway.discord.gg.invalid",
        "wss://gateway.example",
        "wss://gateway.discord.gg@elsewhere.example/",
        "wss://user@gateway.discord.gg",
        "wss://gateway.discord.gg:444",
        "wss://gateway.discord.gg/private",
        "wss://gateway-us.other.discord.gg",
        "wss://gateway-.discord.gg",
        "wss://discord.gg",
        "ws://127.0.0.1:8080/",
        "wss://gateway.discord.gg/#private",
    ] {
        assert!(Gateway::Discord.endpoint(endpoint).is_err(), "{endpoint}");
    }
    let local = Gateway::Loopback(Url::parse("ws://127.0.0.1:8000/").unwrap());
    assert!(local.endpoint("ws://127.0.0.1:8001/").is_err());
    assert!(local.endpoint(GATEWAY).is_err());
    let remote = Gateway::Loopback(Url::parse("ws://192.0.2.1/").unwrap());
    assert!(remote.endpoint("ws://192.0.2.1/").is_err());
}

#[tokio::test]
async fn heartbeat_and_filtered_dispatch_continue_with_full_intake() {
    let mut fixture = Fixture::start(1).await;
    let (mut peer, auth) = fixture.accept(60_000).await;
    assert_eq!(auth["op"], 2);
    assert_eq!(auth["d"]["token"], TOKEN);
    assert_eq!(auth["d"]["intents"], 34_305);
    assert_eq!(auth["d"]["compress"], false);
    assert!(auth["d"]["properties"]["os"].is_string());
    fixture.ready(&mut peer).await;
    for (seq, kind) in [
        (2, "MESSAGE_CREATE"),
        (3, "MESSAGE_UPDATE"),
        (4, "MESSAGE_DELETE"),
        (5, "MESSAGE_DELETE_BULK"),
        (6, "MESSAGE_REACTION_ADD"),
    ] {
        dispatch(&mut peer, seq, kind).await;
    }
    // Nothing has drained the single intake slot. The gateway must still answer immediately.
    expect_cursor(&mut peer, json!(6)).await;
    close(&mut peer, 4014).await;
    for (seq, kind) in [
        (2, "MESSAGE_CREATE"),
        (3, "MESSAGE_UPDATE"),
        (4, "MESSAGE_DELETE"),
        (5, "MESSAGE_DELETE_BULK"),
    ] {
        let item = fixture.next().await;
        assert_eq!(item.bot_id, "123");
        assert_eq!(item.kind, kind);
        assert_eq!(item.data, json!({"marker":seq}));
    }
    let error = timeout(Duration::from_secs(2), fixture.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(error.contains("4014"));
    for secret in [TOKEN, SESSION, "private-close-reason", &fixture.endpoint] {
        assert!(!error.contains(secret));
    }
    assert!(fixture.rx.recv().await.is_none());
}

#[tokio::test]
async fn overflow_drains_every_buffered_dispatch_before_resuming() {
    let mut fixture = Fixture::start(1).await;
    let (mut peer, _) = fixture.accept(60_000).await;
    fixture.ready(&mut peer).await;
    let last = 2 + PENDING_LIMIT as u64;
    for seq in 2..=last {
        dispatch(&mut peer, seq, "MESSAGE_CREATE").await;
    }
    // The socket drops without invalidating the session even while intake remains full.
    timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = peer.next().await {
            assert!(matches!(msg, Message::Text(_)));
        }
    })
    .await
    .unwrap();
    for seq in 2..=last {
        assert_eq!(fixture.next().await.data, json!({"marker":seq}));
    }
    let (mut peer, resume) = fixture.accept(60_000).await;
    assert_eq!(
        resume,
        json!({"op":6,"d":{"token":TOKEN,"seq":last,"session_id":SESSION}})
    );
    dispatch(&mut peer, last, "MESSAGE_CREATE").await;
    dispatch(&mut peer, last + 1, "MESSAGE_UPDATE").await;
    dispatch(&mut peer, last + 2, "RESUMED").await;
    let replay = fixture.next().await;
    assert_eq!(replay.data, json!({"marker":last+1}));
    assert_eq!(replay.bot_id, "123");
    fixture.stop().await;
}

#[tokio::test]
async fn scheduled_heartbeats_require_ack_and_resume_after_timeout() {
    let fixture = Fixture::start(1).await;
    let (mut peer, _) = fixture.accept(150).await;
    assert_eq!(read(&mut peer).await, json!({"op":1,"d":null}));
    write(&mut peer, json!({"op":11})).await;
    fixture.ready(&mut peer).await;
    assert_eq!(read(&mut peer).await, json!({"op":1,"d":1}));
    // Withhold this ACK. The next connection must resume the same session.
    let (_, resume) = fixture.accept(60_000).await;
    assert_eq!(
        resume,
        json!({"op":6,"d":{"token":TOKEN,"seq":1,"session_id":SESSION}})
    );
    fixture.stop().await;
}

#[tokio::test]
async fn invalid_session_true_resumes_and_false_identifies_again() {
    let fixture = Fixture::start(1).await;
    let (mut peer, _) = fixture.accept(60_000).await;
    fixture.ready(&mut peer).await;
    write(&mut peer, json!({"op":9,"d":true})).await;
    let (mut peer, resume) = fixture.accept(60_000).await;
    assert_eq!(
        resume,
        json!({"op":6,"d":{"token":TOKEN,"seq":1,"session_id":SESSION}})
    );
    write(&mut peer, json!({"op":9,"d":false})).await;
    let (_, auth) = fixture.accept(60_000).await;
    assert_eq!(auth["op"], 2);
    assert_eq!(auth["d"]["token"], TOKEN);
    assert!(auth["d"].get("session_id").is_none());
    fixture.stop().await;
}

#[tokio::test]
async fn reconnect_opcode_resumes_and_invalid_sequence_close_reidentifies() {
    let fixture = Fixture::start(1).await;
    let (mut peer, _) = fixture.accept(60_000).await;
    fixture.ready(&mut peer).await;
    write(&mut peer, json!({"op":7})).await;
    let (mut peer, resume) = fixture.accept(60_000).await;
    assert_eq!(resume["op"], 6);
    assert_eq!(resume["d"]["seq"], 1);
    close(&mut peer, 4007).await;
    let (_, auth) = fixture.accept(60_000).await;
    assert_eq!(auth["op"], 2);
    fixture.stop().await;
}

#[tokio::test]
async fn configuration_close_codes_propagate_as_typed_errors() {
    for code in [4004, 4010, 4011, 4012, 4013, 4014] {
        let fixture = Fixture::start(1).await;
        let (mut peer, _) = fixture.accept(60_000).await;
        close(&mut peer, code).await;
        let err = timeout(Duration::from_secs(2), fixture.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.downcast_ref::<GatewayConfigError>().unwrap().code, code);
        assert_eq!(
            format!("{err:#}"),
            format!("Discord Gateway configuration rejected (close code {code})")
        );
    }
}

#[tokio::test]
async fn shutdown_closes_socket_and_drains_pending_dispatches_in_order() {
    let mut fixture = Fixture::with_checkpoint(1, 1234).await;
    let (mut peer, _) = fixture.accept(60_000).await;
    expect_cursor(&mut peer, Value::Null).await;
    assert_eq!(fixture.control.latest_live_ms(), 1234);
    fixture.ready(&mut peer).await;
    expect_cursor(&mut peer, json!(1)).await;
    let ready_ms = fixture.control.latest_live_ms();
    assert!(ready_ms > 1234);
    sleep(Duration::from_millis(2)).await;
    for seq in 2..=5 {
        dispatch(&mut peer, seq, "MESSAGE_CREATE").await;
    }
    expect_cursor(&mut peer, json!(5)).await;
    assert!(fixture.control.latest_live_ms() > ready_ms);
    assert_eq!(fixture.rx.len(), 1);
    fixture.shutdown.send(true).unwrap();

    // The socket closes while three accepted events still await intake capacity.
    timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = peer.next().await {
            assert!(matches!(msg, Message::Text(_)));
        }
    })
    .await
    .unwrap();
    assert!(!fixture.task.is_finished());
    for seq in 2..=5 {
        assert_eq!(fixture.next().await.data, json!({"marker":seq}));
    }
    timeout(Duration::from_secs(2), fixture.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(fixture.rx.recv().await.is_none());
}

#[tokio::test]
async fn closing_stop_channel_interrupts_reconnect_backoff() {
    let fixture = Fixture::start(1).await;
    let (mut peer, _) = fixture.accept(60_000).await;
    close(&mut peer, 4009).await;
    // Re-identification is held at least five seconds after the previous IDENTIFY.
    timeout(Duration::from_secs(2), async {
        while let Some(Ok(_)) = peer.next().await {}
    })
    .await
    .unwrap();
    drop(fixture.shutdown);
    timeout(Duration::from_secs(1), fixture.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[test]
fn restart_gap_uses_prior_checkpoint_as_lower_bound_through_ready() {
    let start = 20_000;
    let checkpoint = 12_345;
    assert_eq!(State::start(0, start).possible_gap_since_ms, Some(start));
    let mut restarted = State::start(checkpoint, start);
    assert_eq!(restarted.possible_gap_since_ms, Some(checkpoint));
    let ready = serde_json::from_value(json!({"op":0,"t":"READY","s":1,"d":{
        "user":{"id":"123"},"session_id":SESSION,"resume_gateway_url":GATEWAY
    }}))
    .unwrap();
    restarted.dispatch(&Gateway::Discord, ready).unwrap();
    assert!(restarted.possible_gap_since_ms.is_none());
}

#[test]
fn regional_transport_failure_limit_falls_back_without_losing_queued_events() {
    let initial = Gateway::Discord.endpoint(GATEWAY).unwrap();
    let regional = Gateway::Discord
        .endpoint("wss://gateway-us-east1-b.discord.gg/")
        .unwrap();
    let ready = serde_json::from_value(json!({"op":0,"t":"READY","s":1,"d":{
        "user":{"id":"123"},"session_id":SESSION,"resume_gateway_url":regional.as_str()
    }}))
    .unwrap();
    let mut state = State::start(42, 80);
    state.dispatch(&Gateway::Discord, ready).unwrap();
    let io = Disconnect::Retry("gateway connection failed");
    assert!(state.finish_attempt(&initial, &io, 100).is_none());
    // The initial connection reached READY. Only failed regional attempts count.
    assert_eq!(state.failed_regional_resumes, 0);
    for _ in 1..REGIONAL_RESUME_LIMIT {
        assert!(state.finish_attempt(&initial, &io, 100).is_none());
        assert_eq!(state.endpoint(&initial), &regional);
        assert_eq!(state.authenticate(TOKEN)["op"], 6);
    }
    let replay =
        serde_json::from_value(json!({"op":0,"t":"MESSAGE_CREATE","s":2,"d":{"marker":2}}))
            .unwrap();
    state.dispatch(&Gateway::Discord, replay).unwrap();
    assert!(state.finish_attempt(&initial, &io, 100).is_none());
    assert_eq!(state.endpoint(&initial), &initial);
    assert_eq!(state.authenticate(TOKEN)["op"], 2);
    assert_eq!(state.possible_gap_since_ms, Some(100));
    assert_eq!(state.pending.pop_front().unwrap().data, json!({"marker":2}));
}

#[test]
fn accepted_resume_resets_regional_failures_and_fatal_close_never_falls_back() {
    let initial = Gateway::Discord.endpoint(GATEWAY).unwrap();
    let regional = Gateway::Discord
        .endpoint("wss://gateway-us-east1-b.discord.gg/")
        .unwrap();
    let mut state = State {
        session: Some(Session {
            id: SESSION.to_owned(),
            bot_id: "123".to_owned(),
            endpoint: regional.clone(),
            seq: 1,
        }),
        failed_regional_resumes: REGIONAL_RESUME_LIMIT - 1,
        ..State::start(100, 200)
    };
    let resumed = serde_json::from_value(json!({"op":0,"t":"RESUMED","s":2})).unwrap();
    state.dispatch(&Gateway::Discord, resumed).unwrap();
    let io = Disconnect::Retry("gateway disconnected");
    assert!(state.finish_attempt(&initial, &io, 300).is_none());
    assert_eq!(state.failed_regional_resumes, 0);
    assert_eq!(state.possible_gap_since_ms, Some(300));
    for _ in 1..REGIONAL_RESUME_LIMIT {
        assert!(state.finish_attempt(&initial, &io, 300).is_none());
    }
    let err = state
        .finish_attempt(&initial, &Disconnect::Close(4014), 300)
        .unwrap();
    assert_eq!(err.downcast_ref::<GatewayConfigError>().unwrap().code, 4014);
    assert_eq!(state.endpoint(&initial), &regional);
}
