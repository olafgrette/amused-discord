use amused_discord::discord::Discord;
use amused_sdk::{
    BoxFuture, Client, CommandSpec, Connection, InvokeRequest, ParamSpec, Provider,
    ProviderDescription, RpcError, TransferError, TransferOpenParams,
};
use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const SKILL: &[u8] = include_bytes!("../skills/amused-discord/SKILL.md");
const COMMAND_TIMEOUT_MS: u64 = 30_000;

struct ProviderSession {
    discord: Arc<Discord>,
    skill_installed: Arc<AtomicBool>,
}

fn catalog() -> ProviderDescription {
    let channel = ParamSpec::new("string", "Destination Discord channel or thread ID.");
    let cursor = ParamSpec::new("string", "Continuation returned by this command.");
    let limit = ParamSpec::new(
        "integer",
        "Maximum entries to inspect, 1 to 50. The default is 20. Follow the cursor even on an empty page.",
    );
    let mut channels =
        CommandSpec::new("List accessible channels and threads configured for this provider.");
    channels.optional = BTreeMap::from([
        ("cursor".into(), cursor.clone()),
        ("limit".into(), limit.clone()),
    ]);
    let mut read =
        CommandSpec::new("Read a page of filtered channel history, oldest first within the page.");
    read.required.insert("channel_id".into(), channel.clone());
    read.optional = BTreeMap::from([("cursor".into(), cursor), ("limit".into(), limit)]);
    let mut react = CommandSpec::new("Add one normal reaction as the bot to a visible message.");
    react.required = BTreeMap::from([
        ("channel_id".into(), channel),
        (
            "message_id".into(),
            ParamSpec::new("string", "Discord message ID in this channel."),
        ),
        (
            "emoji".into(),
            ParamSpec::new(
                "string",
                "One Unicode emoji or custom emoji in name:id form.",
            ),
        ),
    ]);
    for spec in [&mut channels, &mut read, &mut react] {
        spec.timeout_ms = Some(COMMAND_TIMEOUT_MS);
    }
    ProviderDescription {
        commands: BTreeMap::from([
            ("discord.list_channels".into(), channels),
            ("discord.read".into(), read),
            ("discord.react".into(), react),
        ]),
    }
}

impl Provider for ProviderSession {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            if self.skill_installed.load(Ordering::Acquire) {
                Ok(catalog())
            } else {
                Ok(ProviderDescription::default())
            }
        })
    }

    fn invoke(&self, request: InvokeRequest, _: Client) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            if !self.skill_installed.load(Ordering::Acquire) {
                return Ok(json!({"state":"refused","reason":"unavailable"}));
            }
            if !matches!(
                request.command.as_str(),
                "discord.read" | "discord.list_channels" | "discord.react"
            ) {
                return Err(RpcError::new(-32601, "unknown Discord command"));
            }
            let timeout = Duration::from_millis(
                request
                    .timeout_ms
                    .unwrap_or(COMMAND_TIMEOUT_MS)
                    .min(COMMAND_TIMEOUT_MS),
            );
            // Leave time for the SDK to deliver the typed result before the broker expires it.
            let work_budget = timeout - (timeout / 10).min(Duration::from_millis(100));
            Ok(self
                .discord
                .invoke(&request.command, &request.args, work_budget)
                .await)
        })
    }
}

/// Each broker connection owns a fresh readiness flag. A prior VM upload cannot make
/// a newly connected provider callable before that connection's upload is confirmed.
pub async fn serve(socket: &Path, discord: Arc<Discord>, skill_path: &str) -> Result<()> {
    let ready = Arc::new(AtomicBool::new(false));
    let conn = Connection::connect_provider(
        socket,
        ProviderSession {
            discord,
            skill_installed: ready.clone(),
        },
    )
    .await
    .context("AMuseD connection or handshake failed")?;
    let client = conn.client();
    if !client.hello().namespaces.contains("discord") {
        bail!("AMuseD denied the discord namespace");
    }
    if !client.granted_operations().contains("vm.upload") {
        bail!("AMuseD denied vm.upload for skill installation");
    }
    let params = TransferOpenParams::VmUploadOverwrite {
        vm_path: skill_path.to_owned(),
        expected_bytes: Some(SKILL.len() as u64),
    };
    let receipt = client
        .upload_from(params, &mut &SKILL[..], Duration::from_secs(30))
        .await
        .map_err(|err| match err {
            TransferError::Rejected(rpc) => {
                anyhow!("AMuseD rejected the skill upload (RPC {})", rpc.code)
            }
            TransferError::OutcomeUnknown(_) => anyhow!("AMuseD skill upload acknowledgement lost"),
            _ => anyhow!("AMuseD did not confirm the skill upload"),
        })?;
    if receipt.bytes != SKILL.len() as u64
        || receipt.result.get("vm_path").and_then(Value::as_str) != Some(skill_path)
    {
        bail!("AMuseD returned an inconsistent skill receipt");
    }
    ready.store(true, Ordering::Release);
    client
        .commands_changed()
        .await
        .context("AMuseD catalog notification failed")?;
    eprintln!("Discord skill installed. Command catalog submitted.");
    conn.wait_closed()
        .await
        .context("AMuseD connection ended with an error")
}
