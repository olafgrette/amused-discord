mod provider;

use amused_discord::{
    config::{Config, SKILL_FILE},
    discord::Discord,
};
use anyhow::{Context, Result, bail};
use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{Instant, sleep},
};

const USAGE: &str = "amused-discord [--config PATH] [--socket PATH]";

struct Options {
    config: PathBuf,
    socket: PathBuf,
}

fn options(args: impl IntoIterator<Item = OsString>) -> Result<Option<Options>> {
    let mut options = Options {
        config: "/etc/amused-discord/config.toml".into(),
        socket: "/run/amused/control.sock".into(),
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let destination = match arg.to_str() {
            Some("--config") => &mut options.config,
            Some("--socket") => &mut options.socket,
            Some("--help" | "-h") => return Ok(None),
            _ => bail!("unknown option ({USAGE})"),
        };
        let value = args.next().context("option requires a path")?;
        if value.is_empty() {
            bail!("option requires a nonempty path");
        }
        *destination = value.into();
    }
    Ok(Some(options))
}

async fn run(socket: &Path, discord: Arc<Discord>, skill_path: &str) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        let result = provider::serve(socket, discord.clone(), skill_path).await;
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = Duration::from_secs(1);
        }
        match result {
            Ok(()) => eprintln!(
                "AMuseD disconnected. Reconnecting in {}s.",
                backoff.as_secs()
            ),
            Err(err) => eprintln!("{err:#}. Reconnecting in {}s.", backoff.as_secs()),
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let options = match options(env::args_os().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{USAGE}");
            return Ok(ExitCode::SUCCESS);
        }
        Err(err) => {
            eprintln!("{err}");
            return Ok(ExitCode::from(64));
        }
    };
    let credentials = env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    let config = match Config::load(&options.config, credentials.as_deref()) {
        Ok(config) => Arc::new(config),
        Err(err) => {
            eprintln!("Configuration error: {err:#}");
            return Ok(ExitCode::from(78));
        }
    };
    let skill_path = format!("{}/{SKILL_FILE}", config.muse_skills_dir);
    let discord = Arc::new(Discord::new(config)?);
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        () = run(&options.socket, discord, &skill_path) => {}
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    Ok(ExitCode::SUCCESS)
}
