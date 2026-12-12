# amused-discord

AMuseD provider for Discord. It delivers live text events to a dedicated Muse side chat per configured channel or thread. Muse can also invoke three commands.

| Command | Arguments | Result |
| --- | --- | --- |
| `discord.list_channels` | Optional `limit` and `cursor` | Accessible configured channels and a continuation cursor. |
| `discord.read` | `channel_id`, optional `limit` and `cursor` | Filtered message history, oldest first within the page. Pass the cursor unchanged to continue. |
| `discord.react` | `channel_id`, `message_id`, `emoji` | Adds one reaction as the bot. A confirmed Discord response returns `state: reacted`. |

Text replies to Discord, their send journal, edit/delete commands and bidirectional image transfer are pending. This milestone skips incoming messages that need image pixels. They will not replay when image support is installed. Both image directions are required for v1. [Provider design](DESIGN.md)

For both list and read, `limit` bounds the entries inspected. A page can be empty when all entries were withheld. Continue until `next_cursor` is null.

## Run locally

Build with Rust 1.88 or newer on Linux and the SQLite and OpenSSL development libraries. Use a Discord bot restricted to the intended guild channels. Enable the Message Content intent. Grant View Channel and Read Message History on each route, plus Add Reactions where the bot should introduce new emoji. A thread needs its own route.

Copy the [example configuration](config.example.toml) to `/etc/amused-discord/config.toml`. Set the actual guild, channel, owner and chat IDs and the bot token. Keep the file root-owned, mode 0640, readable by the service group. To read the token from a systemd credential, omit `bot_token` and supply the credential `discord-bot-token`. Restart after changing config.

Use the AMuseD operator account with `vm.upload` and `chat.send_text`. Grant that UID the `discord` namespace in `/etc/amused/providers.json`. Set `muse_skills_dir` to Muse’s custom skill directory relative to this gadget’s VM file root. Stop the previous watcher before enabling live delivery. Run one instance per bot.

```sh
cargo build --locked
target/debug/amused-discord --config /etc/amused-discord/config.toml --state-dir ./discord-state
```

The Gateway starts at live traffic. It resumes a disconnected session when possible. After a process restart it logs the possible gap since the previous checkpoint. On each broker connection the provider installs its skill and publishes its catalog. Before delivery it checks Discord access, re-reads messages that carry text and checks that Muse still acknowledges the catalog. Check `amused status` for the three acknowledged commands. SIGTERM or Ctrl-C stops the socket reader and allows up to six seconds for buffered events to reach the journal.

If a human corrects a message before its first delivery, Muse receives one create with the corrected text. The journal records the delivered revision whether REST or the Gateway saw it first. A confirmed deletion or filtered parent suppresses its quoted text in queued replies. Later edits and deletions are passive. Delete events for previously unseen IDs are skipped because Discord omits the original author and webhook status.

The SQLite journal lives in the private `--state-dir` (default `/var/lib/amused-discord`). Preserve it across restarts and token rotations for the same bot. Use a separate directory for a different bot. The queue holds up to 128 envelopes per channel. Pending work expires after 15 minutes. A confirmed send removes the queued body. A lost acknowledgement or restart during a send records an unknown outcome and advances the queue. The provider retries confirmed unsent work. Settled delivery metadata is retained for seven days. Inspect the service journal for gaps, expiry and unknown deliveries.

For systemd, install the release binary at `/usr/local/bin/amused-discord` and use the [service unit](systemd/amused-discord.service). Override `User=` with the configured AMuseD operator. If needed, add the config file's group to `SupplementaryGroups=` in the drop-in. For credential-based deployments, set `LoadCredential=discord-bot-token:/etc/amused-discord/bot-token` there.

## Check locally

```sh
cargo test --locked
cargo build --locked
../amused/.venv/bin/python tests/broker_acceptance.py
```

The Python check runs the Rust service with loopback WebSocket and HTTP peers and a private AMuseD broker on a temporary Unix socket. It exercises the skill and catalog gates, channel routing, lost acknowledgements, broker reconnect and process restart. The production binary uses Discord’s TLS endpoints.
