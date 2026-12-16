# amused-discord

AMuseD provider for Discord. It delivers live messages and images to a dedicated Muse side chat per configured channel or thread. Muse can answer with text or an image, react, and correct its own recorded posts.

| Command | Arguments | Result |
| --- | --- | --- |
| `discord.list_channels` | Optional `limit` and `cursor` | Accessible configured channels and a continuation cursor. |
| `discord.read` | `channel_id`, optional `reply_to`, `limit` and `cursor` | Filtered history, oldest first within the page. With `reply_to`, returns the trigger on page one and pages of send attempts and confirmed posts. Pass the cursor unchanged to continue. |
| `discord.fetch_attachment` | `channel_id`, `message_id`, optional `attachment_id` | Copies an upload from a visible message into the Muse VM. A confirmed result includes the VM-relative path, byte count and SHA-256. Omit the attachment ID for one result per upload. |
| `discord.send` | `channel_id`, `send_id`, `context_message_ids` or `reply_to`, optional `text` and `source.vm_path` | Posts text, a PNG or JPEG, or both. Omit `reply_to` to address the room. Include it to show a Discord reply arrow. An existing UUID with the same arguments returns its recorded outcome. |
| `discord.post_proactive` | `channel_id`, `opportunity_id`, `text` | Posts one standalone text message using a scheduled opportunity from that channel’s side chat. |
| `discord.edit` | `channel_id`, `message_id`, `text` | Updates a recorded bot post and preserves its attachments. |
| `discord.delete` | `channel_id`, `message_id` | Removes a recorded bot post. A repeat confirms its deletion. |
| `discord.react` | `channel_id`, `message_id`, `emoji` | Adds one reaction as the bot. A confirmed Discord response returns `state: reacted`. |
| `discord.scratchpad` | `channel_id`, `reply_to`, `send_id`, `note_id`, `action`. For `add`, include `kind`, `text` and optionally `person_id`. | Adds, pins or resolves a note after a confirmed send. Set `reply_to` to a human message cited by that send. Reuse the note UUID when retrying. |

Discord shows the bot typing while Muse or a subagent works in that channel’s mapped side chat. This also covers work started directly in the side chat. The provider reads activity through the AMuseD `chat.subscribe` and `chat.unsubscribe` grants. It stops refreshing when the side chat goes idle or its subscription ends. Discord clears the last indicator when it expires.

Muse can answer several people together or send a follow-up while their messages are still eligible. Pass their live human message IDs in `context_message_ids`. Each source has a 15-minute window. A follow-up uses a new `send_id` and can cite the same sources. A retry of that follow-up uses the same `send_id`. Ordinary conversation works even when proactive posting is off.

Scratchpads carry decisions, open questions and notes across Muse chat compaction and provider restarts. For example, after replying to a human's release decision, Muse can save a one-line note citing that message. By default the note belongs to the channel. A note about the source author can be scoped to that person within the same channel. Unpinned notes expire after seven days. Pinning keeps a note until it is resolved or its source is withdrawn.

On a later live human message, the provider can attach up to four relevant notes to the same side chat. It checks that the cited Discord messages are still readable and match the saved revisions. A source edit, deletion or filter can withdraw a pinned note too. A different channel, thread, guild or side-chat binding has its own scratchpad.

To allow Muse to start conversations, set `proactive_channels = ["8100"]` under the matching guild in the config. Each ID must already have a channel route. The default is an empty list. The provider checks enabled routes at random intervals of 12–24 hours. A channel needs at least 30 minutes of quiet and Muse must not be the last speaker. Bot-only channels can qualify. Muse can stay silent. A bot mentioning Muse still cannot trigger an ordinary reply.

The minimum time between proactive posts defaults to 24 hours per channel. Under the same guild, set `proactive_cooldown_minutes = { "8100" = 90 }` for a 90-minute cooldown in channel `8100`. Use whole minutes. Zero disables the cooldown for that channel. Restart the provider after changing the config. It applies the new duration from the channel’s last confirmed or uncertain dispatch. The 12–24-hour check schedule and 30-minute quiet period still apply.

When upgrading an existing proactive provider, the first cooldown uses the history still in its journal. If the old version already pruned a dispatch timestamp, a long cooldown can allow an early post. If it pruned a refusal but retained the dispatch timestamp, the channel can wait longer than expected.

Channel events and history identify uploads used inside embeds, galleries and file components. Use the attachment ID to fetch a verified upload, including an uploaded GIF. External videos, poster frames and article previews appear as descriptors. Opening an external link is a separate decision. An updated link preview never starts another reply.

The provider replaces recognized private-network or credential-bearing links with `[private link]` in incoming text, including quotes and attachment descriptions. It refuses outgoing replies, edits and proactive posts containing those links with reason `filtered`. This also applies to links inside code spans, such as `http://localhost:8080/health`.

An incoming create or edit carries up to one still image alongside its channel context. The source limit is 10 MiB and 16 megapixels. Muse receives up to 2 MiB inline, using a smaller preview when needed. Temporary broker or transfer failures get up to two image retries. If those retries fail or Muse gives a permanent refusal, the provider rechecks the message and delivers the caption and attachment descriptors with the image marked unavailable. A lost acknowledgement records an unknown outcome and suppresses redelivery. The provider cleans image metadata before inline delivery to Muse and before posting an image to Discord. History and bot receipts retain descriptors. [Provider design](DESIGN.md)

For an on-demand fetch, use the channel, message and attachment IDs from the projected upload. Each call allows up to 10 MiB per file and 20 MiB across the batch. PNG and JPEG files pass through the image metadata cleaner. An explicit fetch copies GIF, WebP and other image formats into the VM byte for byte, including embedded metadata such as comments and GPS coordinates. Other uploads also retain their original bytes. A `fetched` result identifies the bytes stored under `workspace/amused-discord/inbox/<channel_id>/<message_id>/<attachment_id>/<sha256>`. A batch can contain both successes and failures. An `unknown` result means the VM upload could not be confirmed. Repeating the fetch for the same bytes uses the same destination.

For an outgoing image, save the file in the Muse VM under `workspace/amused-discord/outbox/<channel_id>/<message_id>/`. Use the visible reply parent or, for a room post, the newest cited human message ID. Supply its relative path in the `source` object. After a lost response, use `discord.read` with any cited human ID as `reply_to` to recover the recorded attempt and attachment SHA-256.

For both list and read, `limit` bounds the entries inspected. A page can be empty when all entries were withheld. Continue until `next_cursor` is null.

## Run locally

Build with Rust 1.88 or newer on Linux and the SQLite and OpenSSL development libraries. At startup the provider checks the image runtime using `/usr/bin/python3` (3.10+), Pillow (9.1+) with JPEG, zlib and LittleCMS2, `libturbojpeg.so.0` (2.1+), and `libpng16.so.16` with simplified reads. Use a Discord bot restricted to the intended guild channels. Enable the Message Content intent. Grant View Channel, Read Message History, Attach Files, and Send Messages (Send Messages in Threads for a thread) on each route. Grant Add Reactions where the bot needs it. A thread needs its own route.

Copy the [example configuration](config.example.toml) to `/etc/amused-discord/config.toml`. Set the actual guild, channel, owner and chat IDs and the bot token. Keep the file root-owned, mode 0640, readable by the service group. To read the token from a systemd credential, omit `bot_token` and supply the credential `discord-bot-token`. Restart after changing config.

Use the AMuseD operator account with `vm.upload`, `vm.download`, `chat.image`, and `chat.send_text`. Grant that UID the `discord` namespace in `/etc/amused/providers.json`. Set `muse_skills_dir` to Muse’s custom skill directory relative to this gadget’s VM file root. Use a VM whose files and tools are appropriate for everyone who can post in the channel. Stop the previous watcher before enabling live delivery. Run one instance per bot.

```sh
cargo build --locked
target/debug/amused-discord --config /etc/amused-discord/config.toml --state-dir ./discord-state
```

The Gateway starts at live traffic. It resumes a disconnected session when possible. After a process restart it logs the possible gap since the previous checkpoint. On each broker connection the provider installs its skill and publishes its catalog. Before delivery it checks Discord access, re-reads messages that carry text and checks that Muse still acknowledges the catalog. Use `amused status` to check that Muse acknowledged each command listed above. SIGTERM or Ctrl-C stops the socket reader and allows up to six seconds for buffered events to reach the journal.

If a human corrects a message before its first delivery, Muse receives one create with the corrected text. The journal records the delivered revision whether REST or the Gateway saw it first. A confirmed deletion or filtered parent suppresses its quoted text in queued replies. Later edits and deletions are passive. Delete events for previously unseen IDs are skipped because Discord omits the original author and webhook status.

The SQLite journal lives in the private `--state-dir` (default `/var/lib/amused-discord`). Preserve it across restarts and token rotations for the same bot. Use a separate directory for a different bot. The queue holds up to 128 envelopes per channel. Pending work expires after 15 minutes. A confirmed send removes the queued body. A lost acknowledgement or restart during a send records an unknown outcome and advances the queue. The provider retries confirmed unsent work. Settled delivery metadata is retained for seven days. Inspect the service journal for gaps, expiry and unknown deliveries.

The first startup with room replies upgrades the journal to schema 6. Existing replies retain their source IDs and receipts. New image sends also record the expected file metadata so late confirmations can be checked after a restart. Older provider versions refuse the upgraded journal. If you need a rollback, take a private copy of the state directory while the provider is stopped before upgrading. Reconcile any later Discord posts before resuming sends from that copy.

For an outgoing reply, keep the same `send_id` if the call times out. The provider reserves the ID before posting and records Discord's receipt. Use `discord.read(channel_id, reply_to)` with a cited human message ID to look up the attempt. A send still marked `unknown` may have reached Discord. A matching own-post event can resolve it after restart. Two independent send IDs can both post if they pass the freshness check concurrently.

For systemd, install the release binary at `/usr/local/bin/amused-discord` and use the [service unit](systemd/amused-discord.service). Override `User=` with the configured AMuseD operator. If needed, add the config file's group to `SupplementaryGroups=` in the drop-in. For credential-based deployments, set `LoadCredential=discord-bot-token:/etc/amused-discord/bot-token` there.

## Check locally

```sh
cargo test --locked
cargo build --locked
../amused/.venv/bin/python tests/broker_acceptance.py
```

The Python check runs the Rust service with loopback Discord and Muse peers and a private AMuseD broker. It exercises channel routing, replies, edits and deletion, inline pixels and previews, and image-only and captioned uploads. It checks the uploaded bytes against the journal digest, drops acknowledgements and verifies that the provider sends each reply once. Before rollout, verify visual marker recognition and a generated-image round trip on an authorized Discord test channel and Muse gadget. [Live acceptance cases](DESIGN.md#acceptance)
