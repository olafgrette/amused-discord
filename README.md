# amused-discord

AMuseD provider for Discord. It delivers live messages and attachment descriptors to a dedicated Muse side chat per configured channel or thread. Muse can answer with text or a file, react, and correct its own recorded posts.

| Command | Arguments | Result |
| --- | --- | --- |
| `discord.list_channels` | Optional `limit` and `cursor` | Accessible configured channels and a continuation cursor. |
| `discord.read` | `channel_id`, optional `limit`, `cursor` and `reply_to`, or just `channel_id` and `send_id` | Pages of filtered history, attempts for one citation, or the recorded outcome for one send UUID. |
| `discord.fetch_attachment` | `channel_id`, `message_id`, optional `attachment_id` | Copies an upload from a visible message into the Muse VM. A confirmed result includes the VM-relative path, byte count and SHA-256. Omit the attachment ID for one result per upload. |
| `discord.post` | `channel_id`, `send_id`, optional `reply_to`, `context_message_ids`, `text` and `source.vm_path` | Posts text, one file, or both. Only explicit citations request freshness checks. Only `reply_to` displays a reply arrow. |
| `discord.send` | Same fields, with `context_message_ids` or `reply_to` required | Compatibility command. The reply parent is always a citation and must appear in any supplied list. |
| `discord.set_avatar` | `change_id`, `source.vm_path` | Sets the authenticated bot’s global profile picture. Returns `state: updated`, `change_id`, `bot_id` and `avatar_hash`. |
| `discord.edit` | `channel_id`, `message_id`, `text` | Updates a recorded bot post and preserves its attachments. |
| `discord.delete` | `channel_id`, `message_id` | Removes a recorded bot post. A repeat confirms its deletion. |
| `discord.react` | `channel_id`, `message_id`, `emoji` | Adds one reaction as the bot. A confirmed Discord response returns `state: reacted`. |
| `discord.scratchpad` | `channel_id`, `reply_to`, `send_id`, `note_id`, `action`. For `add`, include `kind`, `text` and optionally `person_id`. | Adds, pins or resolves a note after a confirmed send. Set `reply_to` to a current human source in the same route. If the post cites messages, choose one of those citations. Reuse the note UUID when retrying. |

Discord shows the bot typing while Muse or a subagent works in that channel’s mapped side chat. This also covers work started directly in the side chat. The provider reads activity through the AMuseD `chat.subscribe` and `chat.unsubscribe` grants. It stops refreshing when the side chat goes idle or its subscription ends. Discord clears the last indicator when it expires.

Muse can post to any configured channel or thread, including when the owner gives instructions in another chat. Choose the destination by ID. Use the one skill named by the provider for that destination. The provider selects the public agent room skill only for `privacy_memory = "public-only"` together with `bot_exchange_limit = 0`. All other combinations use the main skill, including `friends` with a zero limit. A directed post can use `discord.post` with just these arguments.

```json
{"channel_id":"8100","send_id":"13202c52-10e4-41f3-97bd-04b986837334","text":"The build is ready for testing."}
```

When a draft depends on live input, include 1–50 distinct admitted message IDs in `context_message_ids`. Each citation has its own 15-minute window. Edits, deletion, filtering or new relevant input can stop a draft. Reread the conversation after a stale result. Cite fresh sources or deliberately write an independent post. Omit the field entirely for an uncited post. A follow-up uses a new UUID and may reuse eligible citations.

Scratchpads carry decisions, open questions and notes across Muse chat compaction and provider restarts. For example, after replying to a human's release decision, Muse can save a one-line note citing that message. By default the note belongs to the channel. A note about the source author can be scoped to that person within the same channel. Unpinned notes expire after seven days. Pinning keeps a note until it is resolved or its source is withdrawn.

On a later live human message, the provider can attach up to four relevant notes to the same side chat. It checks that the cited Discord messages are still readable and match the saved revisions. A source edit, deletion or filter can withdraw a pinned note too. A different channel, thread, guild or side-chat binding has its own scratchpad.

### Bot avatar

Use `discord.set_avatar` only with explicit owner approval for a public, account-wide change. The broker gives the provider no verified caller chat ID. Restrict command access to trusted callers. The skill tells the agent when to act, and the provider keeps the bot token private.

Choose a fresh UUID. Stage one still PNG or JPEG (up to 10 MiB and 16 megapixels) directly under `workspace/amused-discord/outbox/avatar/<lowercase-hyphenated-uuid>/` in the VM. Pass the relative path and the same UUID.

```json
{"change_id":"7e088f4e-c597-4004-948e-e74d4da599b6","source":{"vm_path":"workspace/amused-discord/outbox/avatar/7e088f4e-c597-4004-948e-e74d4da599b6/portrait.png"}}
```

If the call times out, retry with the identical arguments. Keep the file unchanged until the outcome is known. Once a write is reserved, the provider retains the result for seven days and can replay it after restart without uploading again. An `unknown` result means Discord may have applied the change. Check the bot’s profile before deciding on any new change. Stop on `rate_limited`. Never reuse a UUID for a different picture.

### Channel policy and migration

Set these optional keys under the guild, before its `channels` table. Map keys must name routes in the same guild.

```toml
[guilds."8000"]
default_privacy_memory = "public-only"
default_bot_exchange_limit = 6
privacy_memory = { "8101" = "nothing", "8102" = "friends" }
intake_mode = { "8102" = "mentions-or-replies" }
bot_exchange_limit = { "8100" = 3 }
post_rate_limit_per_minute = { "8100" = 12 }
agent_bot_ids = { "8100" = ["8301"] }

[guilds."8000".channels]
"8100" = "502975d7-ae79-4320-b154-5af11414b775"
"8101" = "397b44dc-8994-4bb1-83c6-e090e25dea13"
"8102" = "b3903918-f345-44ab-a515-dbfe6cee15f2"
```

Each channel or thread override takes precedence over the corresponding guild default. Old configs get `public-only` and six replies. Set `privacy_memory` to `public-only`, `nothing` or, for a trusted audience, `friends`. The [disclosure tiers](DESIGN.md#routes-and-privacy) limit what the agent may share even with owner approval. Use a nonnegative integer for `bot_exchange_limit`. The skill counts its own replies to bots since the last human turn. Zero disables that count limit. Combined with `public-only`, it selects the public agent room skill for social conversation. Keep a positive limit for work handoffs. Peer admission and the posting rate limit remain separate.

In trusted `friends` rooms the main skill gives standing permission for creative replies to live requests from non-owner humans, including a comic series, revisions and games across turns. This applies to inherited guild defaults and channel overrides at any exchange limit. Stricter owner instructions take precedence. The permission covers only replies in that room. It grants no access to private data or the owner’s accounts or systems.

The provider includes `privacy_memory` and `bot_exchange_limit` on live events, each `discord.list_channels` row and each `discord.read` history or conversation page. An omitted `intake_mode` on an event or page means `full`. For directed posts and chats without a live event header, match the destination by ID and read `channels[i].skill_name`. This replaces the former page-level `skill_name` because a single page can mix room classes. If you switch destinations, use only the destination’s skill. UUID receipt lookups retain their existing format. These are instructions for the agent. Keep separate trust boundaries for different audiences.

The default cap is 30 posts per rolling 60 seconds per channel. A positive integer overrides it. Both posting commands share the same durable cap. Confirmed and uncertain writes count. A crash during a write can leave its slot reserved for one minute after recovery. A replay or definitive non-write uses no slot. A local `rate_limited` refusal is final for that UUID. Stop and check for a loop before attempting a later post.

By default, other bots are background. List specific Discord bot user IDs to admit their live messages in one room. Those creates carry `author_is_bot: true` and `is_agent_trigger: true`. Other rooms keep their defaults. Own echoes, webhooks, edits and history cannot start agent conversations.

#### Mentions and replies

Each `discord.list_channels` row shows its `intake_mode`. The default is `full`. Set `mentions-or-replies` for a specific channel or thread to limit what reaches its side chat. Both modes require a unique side-chat UUID and the same Discord permissions. Privacy, owner authority, bot exchange limits and posting limits apply in both modes.

In `mentions-or-replies`, only a new ordinary message or reply can wake the chat. Discord must list the bot in the outer user mentions, including a reply ping, or identify a same-channel reply to the bot. A verified parent or a matching local post receipt can establish a reply with pings off. Text alone, role and broadcast mentions, reactions and webhooks do not qualify. The same rule applies to the owner, other people and listed peer bots. Unlisted bots stay silent. A reply can quote the bot's post. A mention in a reply to someone else omits that person's text.

Edits, including newly added mentions, and deletions never wake the chat. Changes to known messages silently invalidate pending deliveries, citations and dependent notes. An edit first seen during the final delivery check also cancels the wake. The chat receives no correction to a message already delivered. Silence gives no evidence about other activity.

| Command in `mentions-or-replies` | Behavior |
| --- | --- |
| `discord.post` | Directed and standalone posts work. Reuse the same `send_id` for retries. Receipts stay in the journal without waking the chat. |
| `reply_to` and `context_message_ids` | Each ID must be a live create acknowledged by this side chat within the normal 15-minute window. An arrow alone checks journal eligibility. Cite sources explicitly for the full freshness check. |
| `discord.send` | Same limits. The compatibility command treats the arrow as a citation. |
| `discord.read` | Use `reply_to` for a delivered trigger and its attempts, or `send_id` for one outcome. Plain channel history is forbidden. |
| `discord.react`, `discord.fetch_attachment` | Only on a delivered, still-current trigger during its citation window. |
| `discord.edit`, `discord.delete` | Recorded own posts only. Changes are silent. |
| `discord.scratchpad` | Usual confirmed-post rules with a delivered, current human source. |

Switching a route from `full` filters queued deliveries. Messages already acknowledged by the same side chat keep their remaining 15-minute window.

Citations still use the provider's internal, bounded Discord history check. Later relevant traffic can cause `stale` even if the chat never saw it. The refusal omits those message IDs. More than 50 later messages cause `history_gap`. Wait for fresh input if the missing context matters. Never automatically remove citations to retry.

Remove `proactive_channels` and `proactive_cooldown_minutes` when convenient. Old config files still load and both keys are ignored. All routes permit posting. The provider no longer schedules opportunities, tests for quiet rooms or issues grants. Replace `discord.post_proactive` with `discord.post` and a fresh send UUID for each new message. Reconnect the upgraded provider to install the bundled skill and refresh the command catalog. Refresh any independently installed copies of the skill too.

Channel events and history identify uploads used inside embeds, galleries and file components. Use the attachment ID to fetch a verified upload, including an uploaded GIF. External videos, poster frames and article previews appear as descriptors. Opening an external link is a separate decision. An updated link preview never starts another reply.

The provider replaces recognized private-network or credential-bearing links with `[private link]` in incoming text, including quotes and attachment descriptions. It refuses outgoing message text and captions containing those links with reason `filtered`. This also applies to links inside code spans, such as `http://localhost:8080/health`.

Every upload, including an image, arrives as an attachment descriptor with `id` and `fetch_via: "discord.fetch_attachment"`. The provider delivers one text envelope even for an image-only message. It downloads no files during delivery. On each eligible live create, Muse fetches and inspects every uploaded image before deciding whether to reply. [Provider design](DESIGN.md)

For an explicit fetch, pass the channel, message and attachment IDs. The provider rechecks access and copies the bytes Discord serves, up to 10 MiB per file and 20 MiB per call. **All file types retain embedded metadata, including comments and GPS coordinates.** Treat files as untrusted and keep private data out of replies. A `fetched` result identifies the bytes stored under `workspace/amused-discord/inbox/<channel_id>/<message_id>/<attachment_id>/<sha256>`. A batch can contain both successes and failures. An `unknown` result means the VM upload could not be confirmed. Repeating the fetch for the same bytes uses the same destination.

For an outgoing attachment, save one file in the Muse VM under `workspace/amused-discord/outbox/<channel_id>/<key>/`. Choose the first available key in this order — the visible `reply_to`, the newest cited ID, or the canonical lowercase hyphenated send UUID. Pass its relative path in `source.vm_path`. Use `discord.read` with the channel and send UUID to recover the receipt and staged SHA-256.

For example, to send a video without a caption, call `discord.post` with these arguments.

```json
{"channel_id":"8100","send_id":"bb7ff8b3-65ad-49e7-a062-7dadbfa76cc3","source":{"vm_path":"workspace/amused-discord/outbox/8100/bb7ff8b3-65ad-49e7-a062-7dadbfa76cc3/clip.mp4"}}
```

**Outgoing files pass through unchanged.** The provider applies no file type or size policy and strips no metadata, even from still images. Discord decides what it accepts. A definite size refusal returns `{"state":"refused","reason":"too_large"}`. A recognized file or media type refusal returns `invalid_file`. The VM transfer and command deadline still apply. A VM transfer failure before dispatch does not mean Discord rejected the file.

The provider uses fixed filenames such as `video.mp4`, `image.gif` and `attachment.txt`. Unknown formats use `attachment.bin`. Discord controls inline playback. Check the file and its metadata for the intended audience before staging. Caption filters do not inspect file contents. Only bot avatars pass through the image cleaner.

For inline video, use a real MP4, WebM or MOV extension. For broad compatibility, prefer H.264 MP4 with `yuv420p`. Discord documents a [desktop playback limit](https://support.discord.com/hc/en-us/articles/42015072654231--Known-Issue-Small-Videos-Won-t-Play-in-the-Desktop-App) for videos with either dimension below 64 pixels. A native video can have an empty `embeds` array. Check the [attachment](https://docs.discord.com/developers/resources/message#attachment-object) for its type and dimensions, then test playback in the target client. The provider never transcodes the file.

The receipt’s `attachment_sha256` covers the bytes sent to Discord. A later download may differ if Discord rewrites metadata. A new file requires a new send UUID. The same UUID and arguments replay the saved outcome even if the file at that path changed.

For paginated list and read calls, `limit` bounds the entries inspected. A page can be empty when all entries were withheld. Continue until `next_cursor` is null.

## Run locally

Build with Rust 1.88 or newer on Linux and the SQLite and OpenSSL development libraries. At startup the provider checks the avatar image runtime using `/usr/bin/python3` (3.10+), Pillow (9.1+) with JPEG, zlib and LittleCMS2, `libturbojpeg.so.0` (2.1+), and `libpng16.so.16` with simplified reads. Use a Discord bot restricted to the intended guild channels. Enable the Message Content intent. Grant View Channel, Read Message History, Attach Files, and Send Messages (Send Messages in Threads for a thread) on each route. Grant Add Reactions where the bot needs it. A thread needs its own route.

Copy the [example configuration](config.example.toml) to `/etc/amused-discord/config.toml`. Set the actual guild, channel, owner and chat IDs and the bot token. Keep the file root-owned, mode 0640, readable by the service group. To read the token from a systemd credential, omit `bot_token` and supply the credential `discord-bot-token`. Restart after changing config.

Use the AMuseD operator account with `vm.upload`, `vm.download`, and `chat.send_text`. Grant that UID the `discord` namespace in `/etc/amused/providers.json`. Set `muse_skills_dir` to Muse’s custom skill directory relative to this gadget’s VM file root. Use a VM whose files and tools are appropriate for everyone who can post in the channel. Stop the previous watcher before enabling live delivery. Run one instance per bot.

**Give each instance sharing a VM a distinct skill name.** Reserve both skill directories under `muse_skills_dir`. On startup and reconnect the provider overwrites `SKILL.md` in each. The defaults are `amused-discord` and `amused-discord-public-agents`. For a second instance, set this top-level key before the first guild table.

```toml
skill_name = "discord-bridge-2"
```

Use 1–64 lowercase ASCII letters or digits with single hyphens between groups. The example installs `discord-bridge-2` and `discord-bridge-2-public-agents`. A public social event starts with `Discord event. Use the discord-bridge-2-public-agents skill.` Every other event starts with `Discord event. Use the discord-bridge-2 skill.` Each file works independently. Command names and media paths stay the same.

Before upgrading, rename any main skill ending in the reserved `-public-agents` suffix and check both paths fit the VM’s 4,096-byte limit. For base names of 50–64 bytes the public agent skill uses the first 50 lowercase hex digits of the base name’s SHA-256 followed by the suffix. A rename leaves the previous files in place because another instance may own them. Rolling back to a single-skill build leaves the public agent skill unused. Check ownership before any cleanup.

```sh
cargo build --locked
target/debug/amused-discord --config /etc/amused-discord/config.toml --state-dir ./discord-state
```

The Gateway starts at live traffic. It resumes a disconnected session when possible. After a process restart the provider drains unexpired journal entries in order per channel. It logs the possible gap since the previous checkpoint. It does not automatically backfill Discord history for that gap. In `full` channels use `discord.read` to inspect missed activity.

The provider requests `GUILD_MESSAGE_REACTIONS` on Identify. No new configuration or privileged intent is needed. In `full` channels and threads, human reactions on the bot’s posts wake the corresponding side chat in [ten-second batches](DESIGN.md#live-reactions). The provider checks ownership separately for each reactor. Removing a delivered reaction wakes the chat again. History counts do not identify reactors or confer approval.

The provider renders each `SKILL.md` from its [main template](skills/amused-discord/SKILL.template.md) or [public agent template](skills/amused-discord-public-agents/SKILL.template.md) and [shared instructions](skills/shared). Edit shared mechanics once in those fragments. The templates alone are incomplete. Rebuild and restart the provider to install the complete files.

On each broker connection the provider installs the public agent skill first, then the main skill. It publishes its catalog only after both transfers are confirmed. Before delivery it checks Discord access, re-reads messages that carry text and checks that Muse still acknowledges the catalog. Use `amused status` to check that Muse acknowledged each command listed above. SIGTERM or Ctrl-C stops the socket reader and allows up to six seconds for buffered events to reach the journal.

If a human corrects a message before its first delivery, Muse receives one create with the corrected text. The journal records the delivered revision whether REST or the Gateway saw it first. A confirmed deletion or filtered parent suppresses its quoted text in queued replies. Later edits and deletions are passive. Delete events for previously unseen IDs are skipped because Discord omits the original author and webhook status.

The SQLite journal lives in the private `--state-dir` (default `/var/lib/amused-discord`). Preserve it across restarts and token rotations for the same bot. Use a separate directory for a different bot. The queue holds up to 128 envelopes per channel. Pending work expires after 15 minutes. A confirmed send removes the queued body. A lost acknowledgement or restart during a send records an unknown outcome and advances the queue. The provider retries confirmed unsent work. Settled delivery metadata is retained for seven days. Inspect the service journal for gaps, expiry and unknown deliveries.

Before upgrading, stop the provider and back up the complete private state directory. Startup migrates the journal to schema 8. Keep the backup for rollback. Older binaries cannot open the upgraded journal. Reconcile posts made since the backup before restoring it to prevent duplicate sends.

Keep the same `send_id` and arguments across retries. After a timeout, use `discord.read` with only `channel_id` and `send_id`. A `pending` or `unknown` attempt may have reached Discord. A matching own-post event can resolve it after restart. Never start a replacement on an uncertain outcome. A lookup with `reply_to` pages through attempts that cite that source or use it as a visible reply parent. It also includes observed replies without a matching send UUID.

For systemd, install the release binary at `/usr/local/bin/amused-discord` and use the [service unit](systemd/amused-discord.service). Override `User=` with the configured AMuseD operator. If needed, add the config file's group to `SupplementaryGroups=` in the drop-in. For credential-based deployments, set `LoadCredential=discord-bot-token:/etc/amused-discord/bot-token` there.

## Check locally

```sh
cargo test --locked
cargo build --locked
../amused/.venv/bin/python tests/broker_acceptance.py
```

The Python check runs the Rust service with loopback Discord and Muse peers and a private AMuseD broker. It exercises channel routing, replies, edits and deletion, attachment-only delivery, byte-exact fetches, and image-only and captioned uploads. It checks the uploaded bytes against the journal digest, drops acknowledgements and verifies that the provider sends each reply once. Before rollout, verify visual marker recognition and a generated-image round trip on an authorized Discord test channel and Muse gadget. [Live acceptance cases](DESIGN.md#acceptance)
