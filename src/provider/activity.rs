//! Watch each mapped side chat for the lifetime of its provider connection.

mod state;

use crate::{
    config::{Config, Route},
    discord::Discord,
};
use amused_sdk::{ChatError, ChatSubscription, Client, Connection, Role};
use futures_util::future::join_all;
use state::Activity;
use std::{convert::Infallible, future::pending, path::Path, time::Duration};
use tokio::time::{Instant, sleep, sleep_until};

// amused-sdk 0.1.0 counts opening, active and retiring subscriptions per connection.
const STREAMS_PER_CONNECTION: usize = 32;
const INITIAL_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);
const DEBOUNCE: Duration = Duration::from_millis(200);
const REFRESH: Duration = Duration::from_secs(7);
const PULSE_BUDGET: Duration = Duration::from_secs(3);

fn granted(client: &Client) -> bool {
    client.is_granted("chat.subscribe") && client.is_granted("chat.unsubscribe")
}

pub(super) async fn watch(
    socket: &Path,
    config: &Config,
    discord: &Discord,
    provider: &Client,
) -> Infallible {
    if !granted(provider) {
        eprintln!("Automatic Discord typing unavailable: missing chat subscription grants");
        // Grants are fixed by hello. The provider continues serving until reconnect.
        return pending().await;
    }
    let routes: Vec<_> = config.routes.values().collect();
    let (first, rest) = routes.split_at(STREAMS_PER_CONNECTION.min(routes.len()));
    tokio::join!(
        watch_routes(provider, discord, first),
        join_all(
            rest.chunks(STREAMS_PER_CONNECTION)
                .map(|group| watch_extra(socket, discord, group))
        )
    );
    pending().await
}

async fn watch_extra(socket: &Path, discord: &Discord, routes: &[&Route]) {
    let mut retry = INITIAL_RETRY;
    loop {
        let started = Instant::now();
        // The broker grants chat operations to the operator UID for either role.
        // A client connection never publishes or replaces the provider's catalog.
        let result = match Connection::connect(socket, Role::Client).await {
            Ok(conn) => {
                let client = conn.client();
                let enabled = granted(&client);
                if !enabled {
                    eprintln!(
                        "Automatic Discord typing unavailable: missing overflow connection grants"
                    );
                }
                tokio::select! {
                    biased;
                    result = conn.wait_closed() => result,
                    () = watch_routes(&client, discord, routes), if enabled => Ok(()),
                }
            }
            Err(error) => Err(error),
        };
        if started.elapsed() >= MAX_RETRY {
            retry = INITIAL_RETRY;
        }
        if let Err(error) = result {
            eprintln!("Discord activity connection unavailable: {error}; retrying in {retry:?}");
        }
        sleep(retry).await;
        retry = (retry * 2).min(MAX_RETRY);
    }
}

async fn watch_routes(client: &Client, discord: &Discord, routes: &[&Route]) {
    join_all(
        routes
            .iter()
            .map(|route| watch_route(client, discord, route)),
    )
    .await;
}

async fn watch_route(client: &Client, discord: &Discord, route: &Route) {
    let session = route.session_id.to_string();
    let mut retry = INITIAL_RETRY;
    loop {
        let started = Instant::now();
        let result = observe(client, discord, route, &session).await;
        if started.elapsed() >= MAX_RETRY {
            retry = INITIAL_RETRY;
        }
        if let Err(error) = result {
            eprintln!(
                "Discord activity stream for channel {} unavailable: {error}; retrying in {retry:?}",
                route.channel_id
            );
        }
        sleep(retry).await;
        retry = (retry * 2).min(MAX_RETRY);
    }
}

async fn observe(
    client: &Client,
    discord: &Discord,
    route: &Route,
    session: &str,
) -> Result<(), ChatError> {
    let mut stream = client.subscribe_chat(session).await?;
    // A ready stream starts with no activity. Only its own snapshots and updates
    // can establish that this channel is still working after a gap.
    let mut state = Activity::default();
    let mut next_pulse = Instant::now();
    loop {
        wait_for(&mut stream, &mut state, session, true).await?;
        tokio::select! {
            // Consume queued idle/terminal events before polling a pending HTTP pulse.
            biased;
            result = wait_for(&mut stream, &mut state, session, false) => result?,
            () = pulse_while_busy(discord, client, route, &mut next_pulse) => {},
        }
    }
}

async fn wait_for(
    stream: &mut ChatSubscription,
    state: &mut Activity,
    session: &str,
    busy: bool,
) -> Result<(), ChatError> {
    while state.busy() != busy {
        state.update(session, &stream.next_event().await?);
    }
    Ok(())
}

async fn pulse_while_busy(discord: &Discord, client: &Client, route: &Route, next: &mut Instant) {
    sleep_until((*next).max(Instant::now() + DEBOUNCE)).await;
    loop {
        let start = Instant::now();
        // A cancelled call may already have dispatched. Reserve its interval
        // across idle/busy transitions on this stream before polling the call.
        *next = start + REFRESH;
        discord
            .activity_typing(route, client, start + PULSE_BUDGET)
            .await;
        sleep_until(*next).await;
    }
}
