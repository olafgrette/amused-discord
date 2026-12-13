"""Run the provider against the real AMuseD broker and loopback Discord and Muse peers."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
from hashlib import sha256
import json
import os
from pathlib import Path
from random import Random
import signal
import shutil
import struct
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit, parse_qs
from uuid import UUID
from base64 import urlsafe_b64encode
import zlib

from amused.broker import serve_local
from amused.host import Host
from amused.operator_api import OperatorAPI
from amused.transfers import Transfers
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {"discord.list_channels", "discord.read", "discord.react", "discord.send", "discord.edit", "discord.delete"}
SESSIONS = {
    "8100": "502975d7-ae79-4320-b154-5af11414b775",
    "8101": "397b44dc-8994-4bb1-83c6-e090e25dea13",
}


def test_png(width=2, height=1, pixels=b"\xff\x00\x00\x00\xff\x00"):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    stride = width * 3
    rows = b"".join(b"\x00" + pixels[pos:pos + stride] for pos in range(0, len(pixels), stride))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header)
            + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b""))


def test_binary():
    result = subprocess.run(
        ["cargo", "test", "--lib", "--locked", "--offline", "--no-run", "--message-format=json"],
        cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True,
    )
    return next(row["executable"] for row in map(json.loads, result.stdout.splitlines())
                if row.get("executable") and row["target"]["name"] == "amused_discord")


class DiscordPeer:
    def __init__(self):
        self.connected = asyncio.Queue()
        self.heartbeats = asyncio.Queue()
        self.seq = 1
        self.revoked = set()
        self.denied = asyncio.Event()
        self.no_attach = set()
        self.attach_checked = asyncio.Event()
        self.messages = {}
        self.before_fetch = {}
        self.posts = []
        self.cdn = {}
        self.uploads = []
        self.lose_post_response = False

    async def websocket(self, ws):
        await ws.send(json.dumps({"op": 10, "d": {"heartbeat_interval": 500}}))
        hello = json.loads(await ws.recv())
        assert hello["op"] == 2 and hello["d"]["token"] == "offline.fixture"
        self.seq = 1
        origin = f"ws://127.0.0.1:{ws.local_address[1]}"
        await ws.send(json.dumps({"op": 0, "s": 1, "t": "READY", "d": {
            "session_id": "fixture", "resume_gateway_url": origin, "user": {"id": "42"},
        }}))
        await self.connected.put(ws)
        try:
            async for raw in ws:
                payload = json.loads(raw)
                if payload["op"] == 1:
                    await self.heartbeats.put(payload["d"])
                    await ws.send('{"op":11,"d":null}')
        except ConnectionClosed:
            pass

    async def dispatch(self, ws, kind, msg):
        key = (msg["channel_id"], msg["id"])
        if kind == "MESSAGE_CREATE":
            self.messages.setdefault(key, msg)
        elif kind == "MESSAGE_UPDATE":
            self.messages[key] = self.messages.get(key, {}) | msg
        elif kind == "MESSAGE_DELETE":
            self.messages.pop(key, None)
        await self.gateway_event(ws, kind, msg)

    async def gateway_event(self, ws, kind, msg):
        self.seq += 1
        await ws.send(json.dumps({"op": 0, "s": self.seq, "t": kind, "d": msg}))

    async def create(self, ws, msg):
        await self.dispatch(ws, "MESSAGE_CREATE", msg)

    async def rest(self, reader, writer):
        headers = (await reader.readuntil(b"\r\n\r\n")).decode()
        method, target, _ = headers.split("\r\n", 1)[0].split()
        path = urlsplit(target).path
        query = parse_qs(urlsplit(target).query)
        fields = {name.lower(): value for name, value in
                  (line.split(": ", 1) for line in headers.split("\r\n")[1:] if ": " in line)}
        length = int(fields.get("content-length", 0))
        request = await reader.readexactly(length)
        attachment = None
        if fields.get("content-type", "").startswith("multipart/form-data"):
            mime = BytesParser(policy=policy.default).parsebytes(
                ("Content-Type: " + fields["content-type"] + "\r\n\r\n").encode() + request)
            parts = {part.get_param("name", header="content-disposition"): part for part in mime.iter_parts()}
            assert set(parts) == {"payload_json", "files[0]"}
            payload = json.loads(parts["payload_json"].get_payload(decode=True))
            attachment = parts["files[0]"]
        else:
            payload = json.loads(request) if request else {}
        status, body = 200, {}
        if path.startswith("/attachments/"):
            assert "authorization" not in fields
            if path in self.cdn:
                body = self.cdn[path]
            else:
                status = 404
        elif "authorization: bot offline.fixture" not in headers.lower():
            status = 401
        elif path == "/applications/@me":
            body = {"bot": {"id": "42"}, "flags": 1 << 19}
        elif path.split("/")[:2] == ["", "channels"] and path.split("/")[2] in SESSIONS:
            channel = path.split("/")[2]
            if path == f"/channels/{channel}":
                body = {"id": channel, "guild_id": "8000", "type": 0}
            elif path == f"/channels/{channel}/permissions/member/42":
                permissions = 1 << 10 | 1 << 11 | 1 << 15 | 1 << 16
                if channel in self.no_attach:
                    permissions &= ~(1 << 15)
                    self.attach_checked.set()
                if channel in self.revoked:
                    self.denied.set()
                    permissions = 0
                body = {"permissions": str(permissions)}
            elif path == f"/channels/{channel}/messages" and method == "GET":
                after = int(query["after"][0])
                count = int(query["limit"][0])
                rows = [msg for (ch, msg_id), msg in self.messages.items() if ch == channel and int(msg_id) > after]
                body = sorted(rows, key=lambda msg: int(msg["id"]))[:count][::-1]
            elif path == f"/channels/{channel}/messages" and method == "POST":
                ref = payload["message_reference"]
                assert ref["fail_if_not_exists"] and payload["enforce_nonce"]
                assert payload["allowed_mentions"]["parse"] == [] and not payload["allowed_mentions"].get("replied_user", False)
                parent = self.messages[(channel, ref["message_id"])]
                msg_id = str(1 + max(int(key[1]) for key in self.messages))
                body = dict(parent, id=msg_id, author={"id": "42", "bot": True}, content=payload.get("content", ""), type=19,
                            nonce=payload["nonce"], message_reference={"channel_id": channel, "message_id": parent["id"]},
                            referenced_message=parent, edited_timestamp=None, mentions=[], attachments=[], embeds=[],
                            timestamp=datetime.now(timezone.utc).isoformat())
                if attachment is not None:
                    data = attachment.get_payload(decode=True)
                    self.uploads.append(data)
                    body["attachments"] = [{"id": "8602", "filename": attachment.get_filename(),
                                            "content_type": attachment.get_content_type(),
                                            "size": len(data), "width": 2, "height": 1}]
                self.messages[channel, msg_id] = body
                self.posts.append(body.copy())
                if self.lose_post_response:
                    self.lose_post_response = False
                    writer.close()
                    await writer.wait_closed()
                    return
            elif path.startswith(f"/channels/{channel}/messages/"):
                key = (channel, path.split("/")[-1])
                if hook := self.before_fetch.pop(key, None):
                    hook()
                body = self.messages.get(key, {})
                if not body:
                    status, body = 404, {"code": 10008, "message": "Unknown Message"}
                elif method == "PATCH":
                    assert payload["allowed_mentions"]["parse"] == []
                    body = dict(body, content=payload["content"], edited_timestamp=datetime.now(timezone.utc).isoformat())
                    self.messages[key] = body
                elif method == "DELETE":
                    del self.messages[key]
                    status = 204
            else:
                status = 404
        else:
            status = 404
        data = body if isinstance(body, bytes) else (b"" if status == 204 else json.dumps(body).encode())
        writer.write(f"HTTP/1.1 {status} test\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode() + data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_install_route_deliver_and_recover(self):
        binary = await asyncio.to_thread(test_binary)
        peer = DiscordPeer()
        rest = await asyncio.start_server(peer.rest, "127.0.0.1", 0)
        async with rest, serve(peer.websocket, "127.0.0.1", 0) as gateway, asyncio.timeout(120):
            # All three lifetimes must run the same binary, even if another
            # Cargo invocation relinks the test target during the broker test.
            with tempfile.TemporaryDirectory(dir=Path(binary).parent) as build, tempfile.TemporaryDirectory() as tmp:
                binary = shutil.copy2(binary, build)
                root = Path(tmp)
                (root / "config.toml").write_text(
                    'bot_token = "offline.fixture"\nowner_user_id = "8300"\n'
                    'muse_skills_dir = "workspace/custom-skills"\nprivate_phrases = ["private-fixture", "create"]\n'
                    '[guilds."8000".channels]\n' +
                    "".join(f'"{c}" = "{s}"\n' for c, s in SESSIONS.items())
                )
                env = dict(os.environ, DISCORD_TEST_ROOT=tmp,
                           DISCORD_TEST_HTTP_PORT=str(rest.sockets[0].getsockname()[1]),
                           DISCORD_TEST_WS=f"ws://127.0.0.1:{gateway.sockets[0].getsockname()[1]}")
                await self.exercise(binary, env, root, peer)

    async def exercise(self, binary, env, root, peer):
        host = Host(root)
        api = OperatorAPI(host)
        uploads = asyncio.Queue()
        chats = asyncio.Queue()
        gate_checked = asyncio.Event()
        held_ack = asyncio.Event()
        withdrawn = asyncio.Event()
        withdrawal_seen = asyncio.Event()
        acknowledged = False
        vm_files = {}
        vm_reads = []
        received_images = []
        rejected_images = []
        image_admissions = 0
        admit = Transfers._admit

        def busy_on_first_image(manager, record):
            nonlocal image_admissions
            if record.params["op"] == "chat.image":
                image_admissions += 1
                if image_admissions == 1:
                    with patch("amused.transfers.MAX_STAGED_TOTAL", 0):
                        return admit(manager, record)
            return admit(manager, record)

        def withdraw_catalog():
            nonlocal acknowledged
            acknowledged = False
            withdrawn.set()

        async def vm_upload(transfer, record, path, overwrite):
            data, count = await transfer._stage(record)
            self.assertEqual((path, overwrite), ("workspace/custom-skills/amused-discord/SKILL.md", True))
            self.assertEqual(data, (ROOT / "skills/amused-discord/SKILL.md").read_bytes())
            release = asyncio.Event()
            await uploads.put(release)
            await release.wait()
            return {"vm_path": path}, count

        async def vm_download(transfer, record, path):
            vm_reads.append(path)
            data = vm_files[path]
            total = await transfer._produce(record, data, 0)
            transfer._check_total(record, total)
            return {}, total

        def status():
            state = host.status()
            local = state["catalog"]["local"]
            ready = acknowledged and COMMANDS.issubset(local)
            if COMMANDS.issubset(local):
                gate_checked.set()
            if withdrawn.is_set() and not acknowledged:
                withdrawal_seen.set()
            state.update(registered=True)
            state["catalog"].update(acknowledged=local if ready else [], synchronized=ready)
            return state

        class Muse:
            async def send_image(self, data, mime, session_id, *, message, **kwargs):
                envelope = json.loads(message.split("\n", 1)[1])
                if envelope.get("text") == "caption with refused image":
                    rejected_images.append(envelope["message_id"])
                    return {"ok": False, "status": 415}
                received_images.append((bytes(data), mime, session_id))
                return await self.send_chat(message, session_id)

            async def send_chat(self, text, session_id, **kwargs):
                header, raw = text.split("\n", 1)
                assert header == "Discord event. Use the amused-discord skill."
                msg = json.loads(raw)
                assert session_id == SESSIONS[msg["channel_id"]]
                await chats.put(msg)
                if msg.get("text") == "interrupted send":
                    await held_ack.wait()
                # Muse receives the message but returns an invalid acknowledgement.
                response = {} if msg.get("text") in ("lost receipt", "lost image receipt") else {
                    "session_id": session_id, "is_thread": True, "message_id": "m-" + msg["message_id"],
                }
                return {"ok": True, "response": response}

        @asynccontextmanager
        async def process(killed=False):
            proc = await asyncio.create_subprocess_exec(
                binary, "--ignored", "--exact", "provider::tests::broker_fixture", "--nocapture",
                env=env, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
            )
            try:
                yield await peer.connected.get(), proc
            finally:
                if proc.returncode is None:
                    proc.terminate()
                _, stderr = await asyncio.wait_for(proc.communicate(), 10)
                self.assertEqual(proc.returncode, -signal.SIGKILL if killed else 0, stderr.decode())
                self.assertNotIn(b"offline.fixture", stderr)
                self.assertNotIn(b"private-fixture", stderr)

        @asynccontextmanager
        async def broker():
            nonlocal acknowledged
            acknowledged = False
            gate_checked.clear()
            async with serve_local(root / "control.sock", status,
                                   api=api, operator_uid=os.getuid(),
                                   provider_grants={os.getuid(): {"discord"}}):
                release = await uploads.get()
                self.assertFalse(host.providers.commands())
                release.set()
                while set(host.providers.commands()) != COMMANDS:
                    await asyncio.sleep(0.01)
                for command, args in [
                    ("discord.read", {"channel_id": "9999"}),
                    ("discord.react", {"channel_id": "9999", "message_id": "11", "emoji": "👍"}),
                ]:
                    result = await host.providers.invoke(command, args, time.monotonic() + 2, host.providers.commands())
                    self.assertEqual(result["payload"], {"state": "refused", "reason": "forbidden"})
                await gate_checked.wait()
                self.assertTrue(chats.empty())
                acknowledged = True
                yield

        async def invoke(name, **args):
            result = await host.providers.invoke("discord." + name, args, time.monotonic() + 8, host.providers.commands())
            self.assertIn("payload", result, result)
            return result["payload"]

        epoch = int(time.time() * 1000 - 1420070400000) << 22

        def message(index, channel, text):
            return {"id": str(epoch + index), "channel_id": channel, "guild_id": "8000", "type": 0,
                    "author": {"id": "8300", "username": "fixture"}, "content": text,
                    "timestamp": datetime.now(timezone.utc).isoformat(), "mentions": [{"id": "42"}]}

        def reply(index, parent):
            return dict(message(index, parent["channel_id"], "reply in channel"), type=19,
                        message_reference={"type": 0, "channel_id": parent["channel_id"], "message_id": parent["id"]},
                        referenced_message=parent)

        owner = message(1, "8100", "channel one")
        corrected = dict(owner, content="corrected question", edited_timestamp=datetime.now(timezone.utc).isoformat(),
                         pinned=False, mention_everyone=False, mention_roles=[], attachments=[], embeds=[])
        lost = message(2, "8100", "lost receipt")
        pending = message(3, "8101", "queued during disconnect")
        last = message(4, "8100", "after restart")
        missing = message(12, "8100", "withdrawn while offline")
        hidden = message(14, "8100", "originally visible")
        paused = message(6, "8101", "waiting for route access")
        paused.update(author={"id": "8301", "username": "participant"}, mentions=[])
        # Simulate a catalog withdrawal in the middle of Discord preflight.
        peer.before_fetch["8100", owner["id"]] = withdraw_catalog
        with (patch.object(api, "session", return_value=Muse()), patch.object(Transfers, "_vm_upload", vm_upload),
              patch.object(Transfers, "_vm_download", vm_download), patch.object(Transfers, "_admit", busy_on_first_image)):
            async with process() as (ws, proc):
                for missing_grant in ("vm.download", "chat.image"):
                    with patch.object(api, "operations", api.operations - {missing_grant}):
                        async with serve_local(root / "control.sock", status, api=api, operator_uid=os.getuid(),
                                               provider_grants={os.getuid(): {"discord"}}):
                            while True:
                                line = await proc.stderr.readline()
                                self.assertTrue(line, "provider exited during grant check")
                                self.assertNotIn(b"offline.fixture", line)
                                if f"AMuseD denied {missing_grant}".encode() in line:
                                    break
                            self.assertFalse(host.providers.commands())
                            self.assertTrue(uploads.empty() and chats.empty())
                peer.revoked.add("8101")
                for item in (paused, message(10, "9999", "foreign"), message(11, "8100", "private-fixture"), owner):
                    await peer.create(ws, item)
                await peer.dispatch(ws, "MESSAGE_UPDATE", corrected)
                await peer.create(ws, lost)
                async with broker():
                    await withdrawal_seen.wait()
                    self.assertTrue(chats.empty())
                    acknowledged = True
                    first = await chats.get()
                    self.assertEqual(first["message_id"], owner["id"])
                    self.assertEqual((first["event"], first["text"]), ("create", "corrected question"))
                    self.assertTrue(first["is_direct_address"] and first["is_owner_message"])
                    self.assertEqual((await chats.get())["message_id"], lost["id"])
                    await peer.denied.wait()
                    self.assertTrue(chats.empty())
                    peer.revoked.remove("8101")
                    resumed = await chats.get()
                    self.assertEqual(resumed["message_id"], paused["id"])
                    self.assertFalse(resumed["is_owner_message"] or resumed["is_direct_address"])
                await peer.create(ws, pending)
                async with broker():
                    self.assertEqual((await chats.get())["message_id"], pending["id"])
                await peer.create(ws, missing)
                await peer.create(ws, hidden)
                await peer.create(ws, last)
                # A Gateway heartbeat requesting our current sequence proves the last
                # dispatch passed the socket reader before the graceful process stop.
                await ws.send('{"op":1,"d":null}')
                while await peer.heartbeats.get() != peer.seq:
                    pass
            peer.messages.pop(("8100", missing["id"]))
            peer.messages["8100", hidden["id"]] = dict(hidden, content="private-fixture",
                                                        edited_timestamp=datetime.now(timezone.utc).isoformat())
            interrupted = message(30, "8100", "interrupted send")
            ambiguous = dict(channel_id="8100", reply_to=interrupted["id"],
                             send_id="fb3706a8-65ff-4cfb-bc28-a034a05823e2", text="reply with lost HTTP receipt")
            async with process(killed=True) as (ws, proc):
                for item in (owner, lost, pending, last):
                    await peer.create(ws, item)
                async with broker():
                    self.assertEqual((await chats.get())["message_id"], last["id"])
                    # Only REST observed these parent changes during preflight.
                    for index, parent, state in [(15, missing, "deleted"), (16, hidden, "filtered")]:
                        child = reply(index, parent)
                        await peer.create(ws, child)
                        viewed = await chats.get()
                        self.assertEqual((viewed["message_id"], viewed["reply_context"]),
                                         (child["id"], {"state": state}))
                    await peer.create(ws, interrupted)
                    self.assertEqual((await chats.get())["message_id"], interrupted["id"])
                    peer.lose_post_response = True
                    self.assertEqual((await invoke("send", **ambiguous))["state"], "unknown")
                    self.assertEqual(len(peer.posts), 1)
                    proc.kill()
                    await proc.wait()
                    held_ack.set()
            async with process() as (ws, _):
                await peer.create(ws, interrupted)
                child = reply(13, corrected)
                await peer.create(ws, child)
                await peer.dispatch(ws, "MESSAGE_DELETE", {"guild_id":"8000", "channel_id":"8100", "id":owner["id"]})
                marker = message(8, "8100", "marker")
                await peer.create(ws, marker)
                before_edit = message(17, "8100", "initial wording")
                await peer.create(ws, before_edit)
                # REST is already at the next revision. Its Gateway echo arrives after delivery.
                rest_edit = dict(before_edit, content="current wording", edited_timestamp=datetime.now(timezone.utc).isoformat(),
                                 pinned=False, mention_everyone=False, mention_roles=[], attachments=[], embeds=[])
                peer.messages["8100", before_edit["id"]] = rest_edit
                async with broker():
                    viewed = await chats.get()
                    self.assertEqual((viewed["message_id"], viewed["reply_context"]),
                                     (child["id"], {"state": "deleted"}))
                    self.assertEqual((await chats.get())["event"], "delete")
                    # A marker behind all replays in the same channel proves FIFO advanced.
                    self.assertEqual((await chats.get())["message_id"], marker["id"])
                    viewed = await chats.get()
                    self.assertEqual((viewed["message_id"], viewed["event"], viewed["text"]),
                                     (before_edit["id"], "create", "current wording"))
                    await peer.dispatch(ws, "MESSAGE_UPDATE", rest_edit)
                    fence = message(101, "8100", "after edit replay")
                    await peer.create(ws, fence)
                    self.assertEqual((await chats.get())["message_id"], fence["id"])
                    self.assertEqual((await invoke("send", **ambiguous))["state"], "unknown")
                    self.assertEqual(len(peer.posts), 1)
                    own = peer.posts[0]
                    nonce = urlsafe_b64encode(UUID(ambiguous["send_id"]).bytes).decode().rstrip("=")
                    self.assertEqual(own["nonce"], nonce)
                    await peer.create(ws, own)
                    receipt = await chats.get()
                    self.assertEqual((receipt["event"], receipt["message_id"], receipt["reply_to"]),
                                     ("posted", own["id"], ambiguous["reply_to"]))
                    settled = await invoke("send", **ambiguous)
                    self.assertEqual((settled["state"], settled["message_id"], settled["text"]),
                                     ("posted", own["id"], ambiguous["text"]))
                    self.assertEqual(len(peer.posts), 1)
                    page_args = dict(channel_id="8100", reply_to=interrupted["id"], limit=1)
                    page = await invoke("read", **page_args)
                    self.assertIn("trigger", page)
                    entries = page["entries"].copy()
                    while page["next_cursor"]:
                        page = await invoke("read", cursor=page["next_cursor"], **page_args)
                        self.assertNotIn("trigger", page)
                        entries.extend(page["entries"])
                    self.assertTrue(any(row.get("send_id") == ambiguous["send_id"] and row["state"] == "posted" for row in entries))
                    self.assertTrue(any(row.get("message_id") == own["id"] for row in entries))

                    ordinary = dict(channel_id="8100", reply_to=fence["id"], send_id="060d676a-3681-42c5-b9d8-1cd9ff3e07f7",
                                    text="answer from Muse")
                    posted = await invoke("send", **ordinary)
                    self.assertEqual((posted["state"], posted["text"]), ("posted", ordinary["text"]))
                    msg_id = posted["message_id"]
                    self.assertEqual((await chats.get())["message_id"], msg_id)
                    await peer.create(ws, peer.posts[-1])
                    self.assertEqual((await invoke("send", **ordinary))["message_id"], msg_id)
                    self.assertEqual(len(peer.posts), 2)
                    conflict = await invoke("send", **(ordinary | {"text": "different answer"}))
                    self.assertEqual(conflict["state"], "refused")
                    denied = await invoke("edit", channel_id="8100", message_id=fence["id"], text="different answer")
                    self.assertEqual(denied["state"], "refused")
                    changed = await invoke("edit", channel_id="8100", message_id=msg_id, text="corrected answer")
                    self.assertEqual((changed["state"], changed["text"]), ("edited", "corrected answer"))
                    update = await chats.get()
                    self.assertEqual((update["event"], update["message_id"], update["text"]), ("update", msg_id, "corrected answer"))
                    for _ in range(2):
                        gone = await invoke("delete", channel_id="8100", message_id=msg_id)
                        self.assertEqual((gone["state"], gone["message_id"]), ("deleted", msg_id))
                    deletion = await chats.get()
                    self.assertEqual((deletion["event"], deletion["message_id"]), ("delete", msg_id))
                    self.assertNotIn(("8100", msg_id), peer.messages)
                    # Own captions use passive text and descriptors, including
                    # after a PATCH and its Gateway echo on an existing image.
                    art = dict(peer.posts[-1], id=str(int(msg_id) + 1), nonce=None,
                               content="original caption", attachments=[{
                                   "id": "620", "content_type": "image/png", "filename": "art.png", "size": 123,
                               }])
                    await peer.create(ws, art)
                    self.assertEqual((await chats.get())["event"], "posted")
                    changed = await invoke("edit", channel_id="8100", message_id=art["id"], text="new caption")
                    self.assertEqual(changed["state"], "edited")
                    updated = peer.messages["8100", art["id"]]
                    await peer.dispatch(ws, "MESSAGE_UPDATE", dict(updated, mention_roles=[], mention_everyone=False, pinned=False))
                    caption = await chats.get()
                    self.assertEqual((caption["event"], caption["text"], caption["attachments"][0]["id"]),
                                     ("update", "new caption", "620"))
                    end = message(200, "8100", "last marker")
                    await peer.create(ws, end)
                    self.assertEqual((await chats.get())["message_id"], end["id"])
                    # The Gateway can report a deletion before we see any
                    # receipt for the POST. A replay must not resurrect its text.
                    late = dict(channel_id="8100", reply_to=end["id"],
                                send_id="bd455c50-6e97-411a-a263-030bb6687249", text="withdrawn answer")
                    peer.lose_post_response = True
                    self.assertEqual((await invoke("send", **late))["state"], "unknown")
                    withdrawn_post = peer.posts[-1]
                    await peer.dispatch(ws, "MESSAGE_DELETE", {"guild_id": "8000", "channel_id": "8100",
                                                               "id": withdrawn_post["id"]})
                    await peer.gateway_event(ws, "MESSAGE_CREATE", withdrawn_post)
                    await peer.gateway_event(ws, "MESSAGE_CREATE", withdrawn_post)
                    fence = message(220, "8100", "after receipt replay")
                    await peer.create(ws, fence)
                    identity = await chats.get()
                    self.assertEqual((identity["event"], identity["message_id"], identity["reply_to"]),
                                     ("posted", withdrawn_post["id"], end["id"]))
                    self.assertNotIn("text", identity)
                    self.assertEqual((await chats.get())["message_id"], fence["id"])
                    receipt = await invoke("send", **late)
                    self.assertEqual((receipt["state"], receipt["context_state"]), ("posted", "deleted"))
                    self.assertEqual(len(peer.posts), 3)
                    self.assertTrue(chats.empty())

                    picture = test_png()
                    cdn_path = "/attachments/8100/8501/picture.png"
                    peer.cdn[cdn_path] = picture
                    source = {"id": "8501", "filename": "picture.png", "content_type": "image/png",
                              "size": len(picture), "width": 2, "height": 1,
                              "url": f"http://127.0.0.1:{env['DISCORD_TEST_HTTP_PORT']}{cdn_path}?hm=fixture"}
                    for index, caption in [(230, ""), (240, "return the picture")]:
                        trigger = dict(message(index, "8100", caption), attachments=[source])
                        await peer.create(ws, trigger)
                        incoming = await chats.get()
                        self.assertEqual((incoming["event"], incoming["message_id"], incoming["text"]),
                                         ("create", trigger["id"], caption))
                        self.assertEqual(incoming["image"], {"attachment_id": "8501", "state": "inline",
                                         "content_type": "image/png", "width": 2, "height": 1})
                        self.assertEqual(received_images[-1], (picture, "image/png", SESSIONS["8100"]))
                        if index == 230:
                            self.assertEqual(image_admissions, 2)
                            self.assertEqual(len(received_images), 1)
                        path = f"workspace/amused-discord/outbox/8100/{trigger['id']}/result.png"
                        vm_files[path] = picture
                        args = dict(channel_id="8100", reply_to=trigger["id"], send_id=str(UUID(int=index)),
                                    source={"vm_path": path})
                        if caption:
                            args["text"] = "two colored pixels"
                        peer.lose_post_response = bool(caption)
                        result = await invoke("send", **args)
                        self.assertEqual(result["state"], "unknown" if caption else "posted", result)
                        self.assertEqual(peer.uploads[-1], picture)
                        del vm_files[path]
                        await peer.create(ws, peer.posts[-1])
                        echo = await chats.get()
                        self.assertEqual((echo["event"], echo["reply_to"], echo["text"]),
                                         ("posted", trigger["id"], args.get("text", "")))
                        self.assertEqual(echo["attachments"][0]["id"], "8602")
                        self.assertNotIn("image", echo)
                        replay = await invoke("send", **args)
                        self.assertEqual((replay["state"], replay["message_id"]), ("posted", echo["message_id"]))
                        recovery = await invoke("read", channel_id="8100", reply_to=trigger["id"])
                        self.assertTrue(any(e.get("attachment_sha256") == sha256(picture).hexdigest()
                                            for e in recovery["entries"]), recovery)
                        self.assertEqual(vm_reads.count(path), 1)
                    self.assertEqual(len(peer.uploads), 2)
                    lost_image = dict(message(260, "8100", "lost image receipt"), attachments=[source])
                    await peer.create(ws, lost_image)
                    self.assertEqual((await chats.get())["message_id"], lost_image["id"])
                    await peer.create(ws, lost_image)
                    fence = message(270, "8100", "after lost image acknowledgement")
                    await peer.create(ws, fence)
                    self.assertEqual((await chats.get())["message_id"], fence["id"])
                    self.assertEqual(len(received_images), 3)
                    large = test_png(900, 900, Random(73).randbytes(900 * 900 * 3))
                    self.assertGreater(len(large), 2 << 20)
                    peer.cdn[cdn_path] = large
                    preview = dict(message(275, "8100", "inspect the preview"),
                                   attachments=[dict(source, size=len(large), width=900, height=900)])
                    await peer.create(ws, preview)
                    projected = await chats.get()
                    self.assertEqual((projected["image"]["state"], projected["attachments"][0]["width"]),
                                     ("preview", 900))
                    self.assertEqual(projected["image"]["width"], projected["image"]["height"])
                    self.assertLess(len(received_images[-1][0]), len(large))
                    self.assertLessEqual(len(received_images[-1][0]), 2 << 20)
                    self.assertEqual(len(received_images), 4)
                    peer.cdn[cdn_path] = picture
                    refused = dict(message(278, "8100", "caption with refused image"), attachments=[source])
                    await peer.create(ws, refused)
                    fallback = await chats.get()
                    self.assertEqual((fallback["message_id"], fallback["text"]), (refused["id"], refused["content"]))
                    self.assertEqual((fallback["image"]["state"], fallback["attachments"][0]["id"]),
                                     ("unavailable", source["id"]))
                    self.assertEqual(rejected_images, [refused["id"]])
                    peer.no_attach.add("8101")
                    delayed = message(280, "8101", "awaiting Attach Files")
                    await peer.create(ws, delayed)
                    await peer.attach_checked.wait()
                    denied = await invoke("send", channel_id="8101", reply_to=delayed["id"],
                                          send_id="cfb36213-6c25-4186-ac5c-d610e465528a", text="should stay local")
                    self.assertEqual(denied, {"state": "refused", "reason": "forbidden"})
                    fence = message(290, "8100", "other channel is ready")
                    await peer.create(ws, fence)
                    self.assertEqual((await chats.get())["message_id"], fence["id"])
                    peer.no_attach.clear()
                    self.assertEqual((await chats.get())["message_id"], delayed["id"])
                    path = f"workspace/amused-discord/outbox/8101/{delayed['id']}/too-large.png"
                    vm_files[path] = bytes((10 << 20) + 1)
                    args = dict(channel_id="8101", reply_to=delayed["id"], send_id=str(UUID(int=291)),
                                source={"vm_path": path})
                    oversized = await invoke("send", **args)
                    self.assertEqual(oversized, {"state": "refused", "reason": "invalid"})
                    del vm_files[path]
                    self.assertEqual(await invoke("send", **args), oversized)
                    self.assertEqual(vm_reads.count(path), 1)
                    self.assertEqual(len(peer.uploads), 2)


if __name__ == "__main__":
    unittest.main()
