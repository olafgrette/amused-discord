# amused-discord

AMuseD provider for Discord. It delivers live messages and images to a dedicated Muse side chat per configured channel or thread. Muse can answer with text or an image, react, and correct its own recorded posts.

| Command | Arguments | Result |
| --- | --- | --- |
| `discord.list_channels` | Optional `limit` and `cursor` | Accessible configured channels and a continuation cursor. |
| `discord.read` | `channel_id`, optional `reply_to`, `limit` and `cursor` | Filtered history, oldest first within the page. With `reply_to`, returns the trigger on page one and pages of send attempts and confirmed posts. Pass the cursor unchanged to continue. |
| `discord.send` | `channel_id`, `reply_to`, `send_id`, optional `text` and `source.vm_path` | Posts one referenced reply with text, a PNG or JPEG, or both. An existing UUID with the same arguments returns its recorded outcome. |
| `discord.edit` | `channel_id`, `message_id`, `text` | Updates a recorded bot post and preserves its attachments. |
| `discord.delete` | `channel_id`, `message_id` | Removes a recorded bot post. A repeat confirms its deletion. |
| `discord.react` | `channel_id`, `message_id`, `emoji` | Adds one reaction as the bot. A confirmed Discord response returns `state: reacted`. |

An incoming create or edit carries up to one still image alongside its channel context. The source limit is 10 MiB and 16 megapixels. Muse receives up to 2 MiB inline, using a smaller preview when needed. Temporary broker or transfer failures get up to two image retries. If those retries fail or Muse gives a permanent refusal, the provider rechecks the message and delivers the caption and attachment descriptors with the image marked unavailable. A lost acknowledgement records an unknown outcome and suppresses redelivery. The provider removes private image metadata before sending pixels in either direction. History and bot receipts retain descriptors. [Provider design](DESIGN.md)

For an outgoing image, save the file in the Muse VM under `workspace/amused-discord/outbox/<channel_id>/<reply_to>/`. Supply its relative path in the `source` object. After a lost response, use `discord.read` with the reply parent to recover the recorded attempt and attachment SHA-256.

For both list and read, `limit` bounds the entries inspected. A page can be empty when all entries were withheld. Continue until `next_cursor` is null.

## Run locally

Build with Rust 1.88 or newer on Linux and the SQLite and OpenSSL development libraries. At startup the provider checks the image runtime using `/usr/bin/python3` (3.10+), Pillow (9.1+) with JPEG, zlib and LittleCMS2, `libturbojpeg.so.0` (2.1+), and `libpng16.so.16` with simplified reads. Use a Discord bot restricted to the intended guild channels. Enable the Message Content intent. Grant View Channel, Read Message History, Attach Files, and Send Messages (Send Messages in Threads for a thread) on each route. Grant Add Reactions where the bot needs it. A thread needs its own route.

Copy the [example configuration](config.example.toml) to `/etc/amused-discord/config.toml`. Set the actual guild, channel, owner and chat IDs and the bot token. Keep the file root-owned, mode 0640, readable by the service group. To read the token from a systemd credential, omit `bot_token` and supply the credential `discord-bot-token`. Restart after changing config.

Use the AMuseD operator account with `vm.upload`, `vm.download`, `chat.image`, and `chat.send_text`. Grant that UID the `discord` namespace in `/etc/amused/providers.json`. Set `muse_skills_dir` to Muse’s custom skill directory relative to this gadget’s VM file root. Use a VM whose files and tools are appropriate for everyone who can post in the channel. Stop the previous watcher before enabling live delivery. Run one instance per bot.

```sh
cargo build --locked
target/debug/amused-discord --config /etc/amused-discord/config.toml --state-dir ./discord-state
```

The Gateway starts at live traffic. It resumes a disconnected session when possible. After a process restart it logs the possible gap since the previous checkpoint. On each broker connection the provider installs its skill and publishes its catalog. Before delivery it checks Discord access, re-reads messages that carry text and checks that Muse still acknowledges the catalog. Check `amused status` for all six acknowledged commands. SIGTERM or Ctrl-C stops the socket reader and allows up to six seconds for buffered events to reach the journal.

If a human corrects a message before its first delivery, Muse receives one create with the corrected text. The journal records the delivered revision whether REST or the Gateway saw it first. A confirmed deletion or filtered parent suppresses its quoted text in queued replies. Later edits and deletions are passive. Delete events for previously unseen IDs are skipped because Discord omits the original author and webhook status.

The SQLite journal lives in the private `--state-dir` (default `/var/lib/amused-discord`). Preserve it across restarts and token rotations for the same bot. Use a separate directory for a different bot. The queue holds up to 128 envelopes per channel. Pending work expires after 15 minutes. A confirmed send removes the queued body. A lost acknowledgement or restart during a send records an unknown outcome and advances the queue. The provider retries confirmed unsent work. Settled delivery metadata is retained for seven days. Inspect the service journal for gaps, expiry and unknown deliveries.

For an outgoing reply, keep the same `send_id` if the call times out. The provider reserves the ID before posting and records Discord's receipt. Use `discord.read(channel_id, reply_to)` to look up the attempt. A send still marked `unknown` may have reached Discord. A matching own-post event can resolve it after restart. Two independent send IDs can both post if they pass the freshness check concurrently.

For systemd, install the release binary at `/usr/local/bin/amused-discord` and use the [service unit](systemd/amused-discord.service). Override `User=` with the configured AMuseD operator. If needed, add the config file's group to `SupplementaryGroups=` in the drop-in. For credential-based deployments, set `LoadCredential=discord-bot-token:/etc/amused-discord/bot-token` there.

## Check locally

```sh
cargo test --locked
cargo build --locked
../amused/.venv/bin/python tests/broker_acceptance.py
```

The Python check runs the Rust service with loopback Discord and Muse peers and a private AMuseD broker. It exercises channel routing, replies, edits and deletion, inline pixels and previews, and image-only and captioned uploads. It checks the uploaded bytes against the journal digest, drops acknowledgements and verifies that the provider sends each reply once. Before rollout, verify visual marker recognition and a generated-image round trip on an authorized Discord test channel and Muse gadget. [Live acceptance cases](DESIGN.md#acceptance)
