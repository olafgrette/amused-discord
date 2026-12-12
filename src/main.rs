use amused_discord::{config::Config, provider};
use anyhow::{Context, Result, bail};
use std::{env, ffi::OsString, path::PathBuf, process::ExitCode, sync::Arc};

const USAGE: &str = "amused-discord [--config PATH] [--socket PATH] [--state-dir PATH]";

struct Options {
    config: PathBuf,
    socket: PathBuf,
    state_dir: PathBuf,
}

fn options(args: impl IntoIterator<Item = OsString>) -> Result<Option<Options>> {
    let mut options = Options {
        config: "/etc/amused-discord/config.toml".into(),
        socket: "/run/amused/control.sock".into(),
        state_dir: "/var/lib/amused-discord".into(),
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let destination = match arg.to_str() {
            Some("--config") => &mut options.config,
            Some("--socket") => &mut options.socket,
            Some("--state-dir") => &mut options.state_dir,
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
    match provider::run(config, &options.socket, &options.state_dir).await {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) if error.is::<amused_discord::gateway::GatewayConfigError>() => {
            eprintln!("{error}");
            Ok(ExitCode::from(78))
        }
        Err(error) => Err(error),
    }
}
