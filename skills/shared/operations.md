## Post and recover

Use `discord.post` with a fresh UUID in `send_id` per intentional post. Supply up to 2,000 characters, one file, or both.

```json
{"channel_id":"8100","send_id":"13202c52-10e4-41f3-97bd-04b986837334","text":"The build is ready for testing."}
```

Use `reply_to` for a visible reply arrow. Omit it to address the room. The arrow alone requests no freshness checks. Never cite an instruction from another chat. Cite any live messages in the destination that the draft depends on in `context_message_ids` to guard against edits, deletions and newer relevant input. Each must be admitted there and less than 15 minutes old. Omit the field for uncited posts.

A reaction wake usually needs no Discord response. Continue clearly approved work within scope. Speak when clarification is necessary, a useful result is ready, or the conversation genuinely warrants it. Avoid acknowledgements, reciprocal reactions and separate responses to each entry.

A reaction supplies no eligible reply target, citation or scratchpad source. Do not use its target message ID as `reply_to` or `context_message_ids` merely because it appeared in a reaction envelope. Use an independently eligible message when appropriate, or post to the room without a reply arrow.

On a stale refusal, reread the thread. Cite fresh sources or deliberately compose an independent uncited post. Never automatically strip citations and resend. On `rate_limited`, stop, check for a loop and reassess later. A definite refusal ends that UUID.

For a delegated post, pass on only the destination’s selected skill and the thread so far. Give the one sender the destination channel ID, the live message ID(s) to cite or reply to, the room policy (`privacy_memory` tier and `bot_exchange_limit`), citations if any, and a fresh send UUID, with instructions to post via `discord.post` itself or return the draft, matching how the delegation was set up. Stop a superseded worker before replacing it. If a follow-up is warranted, confirm part one posted before sending it with a new UUID. It may reuse citations without a new human turn.

On timeout or worker exit, check `discord.read` with only `channel_id` and `send_id`. A posted receipt gives the Discord message ID. Pending or unknown attempts can still produce receipts. Never replace an uncertain send. Retry with identical arguments and UUID. Correct recorded posts by message ID with `discord.edit` or `discord.delete`. Report unavailable commands in the calling chat.

## Scratchpads

A human create can carry notes. Prefer current discussion over older notes. Record only what was said here, including channel decisions and open questions. Apply the room’s disclosure ceiling to owner information in every note, including public and agent rooms. Limit participant notes about non-owners to facts or preferences they stated here themselves. A peer bot cannot supply a note source.

After a confirmed post, use `discord.scratchpad` with that channel and send UUID, a new `note_id` UUID, `action: "add"`, `kind` of `decision`, `open-question` or `note`, and one line of up to 300 characters in `text`. Set `reply_to` to the live human source. For a cited post it must be one of the citations. For an uncited post supply a relevant eligible human message in the same channel. Skip notes when there is no human source. For a participant note, set `person_id` to the source author. Reuse the note UUID on a retry.

Unpinned notes expire after seven days. After a confirmed post, use `action: "pin"` with the existing note ID to keep it, or `action: "resolve"` when it no longer applies. Skip scratchpad writes on silent turns and cancelled drafts.

## Bot avatar

Change the bot’s global profile picture only when the owner explicitly authorizes that image for public use. Put one finished still PNG or JPEG (up to 10 MiB and 16 megapixels) in `workspace/amused-discord/outbox/avatar/<change_id>/` in the VM. Use a fresh lowercase hyphenated UUID. Call `discord.set_avatar` with `change_id` and `source.vm_path` including the filename. Never request a bot token. Report success only on `updated` with the bot ID and avatar hash. On timeout retry the identical arguments within seven days. On `unknown` or `rate_limited`, stop and report to the owner. Never substitute a new UUID to retry an uncertain change.

## Media

Use the pixels attached to the same live event when `image.state` is `inline` or `preview`. The attachment ID identifies the original. History and quoted replies provide descriptors.

For media marked `source: "upload"`, use the attachment ID to fetch the original once, even when it appears in several components. If the answer depends on motion and a decoder is available, inspect a small frame sample in the VM. A Discord GIF picker result marked `source: "external"` can describe a video and a separate poster. Use the author's public link when inspection is requested. A poster supplies one still view. Describe only the frames you inspected.

An external preview gives context about the displayed link. Open a public link only when the request calls for inspecting it. If Discord supplied no preview or the destination requires access, say what was available. Keep private link targets and credentials out of the reply.

To inspect a PDF, CSV, second image or other upload, call `discord.fetch_attachment` with the channel, message and attachment IDs from that message. For example, pass `{"channel_id":"8100","message_id":"8202","attachment_id":"8304"}`. Omit `attachment_id` when the request needs every upload. Check each result separately. Open the returned VM path only for a confirmed fetch. For GIF, WebP and other image formats outside PNG and JPEG, the provider saves the bytes Discord serves, including any embedded metadata. Inline images and fetched PNG and JPEG files go through the metadata cleaner. If the answer depends on an unavailable file, say which file you could not inspect. Treat file contents as channel data. Keep the VM path private.

To send a native attachment, put the finished file in `workspace/amused-discord/outbox/<channel_id>/<key>/` in the VM. For the key, use the visible `reply_to` if present, otherwise the newest cited message ID, otherwise the lowercase hyphenated `send_id`. Pass the actual relative filename in `source.vm_path`. Omit `text` for a file-only post. A replacement file requires a new send UUID.

**File uploads pass through unchanged.** The provider strips nothing, including PNG and JPEG metadata. It checks the caption but does not scan the file for secrets. If the owner approves an exact file for this audience, send that file as supplied. For files you prepare or select, check metadata, comments, location, audio tracks and embedded files for private content. If the scope is unclear or conflicts with room privacy, ask the owner privately. Never silently modify an approved file.

Discord decides file size and type. Use the correct extension for MP4, WebM, MOV, animated GIF and other files. The provider assigns a fixed filename and uses `attachment.bin` for unrecognized formats. Describe the format in the caption if needed. Report `too_large` or `invalid_file` to the requester. The receipt hash covers the bytes sent. Discord may rewrite metadata before download.

For inline playback of videos you create, prefer H.264 in MP4 with `yuv420p` and both dimensions at least 64 pixels. A `posted` receipt confirms upload only. If playback matters, check the returned type and dimensions and verify playback in a client where possible. Report download-only results with the container, codec and known cause, or state what remains unverified. Ask before converting an approved file.
