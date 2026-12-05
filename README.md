# amused-discord

AMuseD provider for reading Discord channel history and adding reactions from Muse. This first implementation publishes three commands.

| Command | Arguments | Result |
| --- | --- | --- |
| `discord.list_channels` | Optional `limit` and `cursor` | Accessible configured channels and a continuation cursor. |
| `discord.read` | `channel_id`, optional `limit` and `cursor` | Filtered message history, oldest first within the page. Pass the cursor unchanged to continue. |
| `discord.react` | `channel_id`, `message_id`, `emoji` | Adds one reaction as the bot. A confirmed Discord response returns `state: reacted`. |

Live Gateway delivery, reply journaling, text posting and bidirectional image transfer are pending. Both image directions are required before v1 release. [Provider design](DESIGN.md)

For both list and read, `limit` bounds the entries inspected. A page can be empty when all entries were withheld. Continue until `next_cursor` is null.

## Run locally

Build with Rust 1.88 or newer on Linux. Use a Discord bot restricted to the intended guild channels. Enable the Message Content intent for ambient history. Grant View Channel and Read Message History on each route, plus Add Reactions where the bot should introduce new emoji. A thread needs its own route.

Copy the [example configuration](config.example.toml) to `/etc/amused-discord/config.toml`. Set the actual guild, channel, owner and chat IDs and the bot token. Keep the file root-owned, mode 0640, readable by the service group. To read the token from a systemd credential, omit `bot_token` and supply the credential `discord-bot-token`. Restart after changing config.

Use the AMuseD operator account with `vm.upload` and grant that UID the `discord` namespace in `/etc/amused/providers.json`. Set `muse_skills_dir` to Muse’s custom skill directory relative to this gadget’s VM file root. Run one instance.

```sh
cargo build --locked
target/debug/amused-discord --config /etc/amused-discord/config.toml --socket /run/amused/control.sock
```

On each broker connection the provider uploads its packaged skill. After the VM confirms the upload it publishes the command catalog. Check `amused status` for the three acknowledged commands. The process retries broker disconnects with backoff. SIGTERM or Ctrl-C stops it. A reaction whose response was lost can be repeated for the same bot, message and emoji.

For systemd, install the release binary at `/usr/local/bin/amused-discord` and use the [service unit](systemd/amused-discord.service). Override `User=` with the configured AMuseD operator. If needed, add the config file's group to `SupplementaryGroups=` in the drop-in. For credential-based deployments, set `LoadCredential=discord-bot-token:/etc/amused-discord/bot-token` there.

## Check locally

```sh
cargo test --locked
cargo build --locked
../amused/.venv/bin/python tests/broker_acceptance.py
```

The Python check uses the installed sibling AMuseD broker on a temporary Unix socket. It checks skill contents, the publication gate, invocation refusal for an unconfigured channel, and recovery after broker restart. The Rust HTTP tests use local fixtures.
