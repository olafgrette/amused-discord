"""Run the provider against the real AMuseD broker and loopback Discord and Muse peers."""

import asyncio
from contextlib import asynccontextmanager, closing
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
import sqlite3
import struct
import subprocess
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit, parse_qs
from uuid import UUID
from base64 import b64decode, urlsafe_b64encode
import zlib

from amused.broker import serve_local
from amused.host import Host, ShellCommands, _SessionCatalog
from amused.operator_api import OperatorAPI
from amused.transfers import Transfers
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {"discord.list_channels", "discord.read", "discord.fetch_attachment", "discord.react",
            "discord.send", "discord.edit", "discord.delete", "discord.post_proactive",
            "discord.scratchpad"}
SESSIONS = {
    "8100": "502975d7-ae79-4320-b154-5af11414b775",
    "8101": "397b44dc-8994-4bb1-83c6-e090e25dea13",
}


def test_png(width=2, height=1, pixels=b"\xff\x00\x00\x00\xff\x00", *, comment=b""):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    stride = width * 3
    rows = b"".join(b"\x00" + pixels[pos:pos + stride] for pos in range(0, len(pixels), stride))
    metadata = chunk(b"tEXt", b"Comment\x00" + comment) if comment else b""
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + metadata
            + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b""))


def test_binary():
    result = subprocess.run(
        ["cargo", "test", "--lib", "--locked", "--offline", "--no-run", "--message-format=json"],
        cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True,
    )
    return next(row["executable"] for row in map(json.loads, result.stdout.splitlines())
                if row.get("executable") and row["target"]["name"] == "amused_discord")


class DiscordPeer:
    def __init__(self, sessions=SESSIONS):
        self.sessions = sessions
        self.connected = asyncio.Queue()
        self.heartbeats = asyncio.Queue()
        self.seq = 1
        self.revoked = set()
        self.no_send = set()
        self.denied = asyncio.Event()
        self.no_attach = set()
        self.attach_checked = asyncio.Event()
        self.messages = {}
        self.before_fetch = {}
        self.bot_id = "42"
        self.posts = []
        self.post_payloads = []
        self.typing_pulses = []
        self.last_pulse_at = None
        self.pulsed = asyncio.Event()
        self.next_rate_limit = None
        self.access_gate = None
        self.requests = []
        self.cdn = {}
        self.uploads = []
        self.lose_post_response = False
        self.latest_checks = asyncio.Queue()
        self.release_latest = None

    async def websocket(self, ws):
        await ws.send(json.dumps({"op": 10, "d": {"heartbeat_interval": 500}}))
        hello = json.loads(await ws.recv())
        assert hello["op"] == 2 and hello["d"]["token"] == "offline.fixture"
        self.seq = 1
        origin = f"ws://127.0.0.1:{ws.local_address[1]}"
        await ws.send(json.dumps({"op": 0, "s": 1, "t": "READY", "d": {
            "session_id": "fixture", "resume_gateway_url": origin, "user": {"id": self.bot_id},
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
        self.requests.append((method, path))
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
        response_headers = ""
        if path.startswith("/attachments/"):
            assert "authorization" not in fields
            if path in self.cdn:
                body = self.cdn[path]
            else:
                status = 404
        elif "authorization: bot offline.fixture" not in headers.lower():
            status = 401
        elif path == "/applications/@me":
            if self.access_gate:
                entered, release = self.access_gate
                self.access_gate = None
                entered.set()
                await asyncio.wait_for(release.wait(), 6)
            body = {"bot": {"id": self.bot_id}, "flags": 1 << 19}
        elif path.split("/")[:2] == ["", "channels"] and path.split("/")[2] in self.sessions:
            channel = path.split("/")[2]
            if path == f"/channels/{channel}":
                body = {"id": channel, "guild_id": "8000", "type": 0}
            elif path == f"/channels/{channel}/permissions/member/{self.bot_id}":
                permissions = 1 << 10 | 1 << 11 | 1 << 15 | 1 << 16
                if channel in self.no_attach:
                    permissions &= ~(1 << 15)
                    self.attach_checked.set()
                if channel in self.no_send:
                    permissions &= ~(1 << 11)
                    self.denied.set()
                if channel in self.revoked:
                    self.denied.set()
                    permissions = 0
                body = {"permissions": str(permissions)}
            elif path == f"/channels/{channel}/typing" and method == "POST":
                assert request == b""
                self.typing_pulses.append(channel)
                self.last_pulse_at = time.monotonic()
                self.pulsed.set()
                status = 204
            elif path == f"/channels/{channel}/messages" and method == "GET":
                rows = sorted((msg for (ch, _), msg in self.messages.items() if ch == channel),
                              key=lambda msg: int(msg["id"]))
                if query == {"limit": ["1"]}:
                    self.latest_checks.put_nowait(channel)
                    if self.release_latest is not None:
                        await self.release_latest.wait()
                    body = rows[-1:]
                elif "after" in query:
                    after = int(query["after"][0])
                    count = int(query["limit"][0])
                    body = [msg for msg in rows if int(msg["id"]) > after][:count][::-1]
                else:
                    before = int(query["before"][0]) if "before" in query else None
                    body = [msg for msg in reversed(rows) if before is None or int(msg["id"]) < before]
                    body = body[:int(query["limit"][0])]
            elif path == f"/channels/{channel}/messages" and method == "POST":
                assert payload["enforce_nonce"]
                assert payload["allowed_mentions"]["parse"] == [] and not payload["allowed_mentions"].get("replied_user", False)
                assert payload["flags"] & (1 << 12)
                msg_id = str(1 + max(int(key[1]) for key in self.messages))
                body = dict(id=msg_id, channel_id=channel, guild_id="8000", author={"id": self.bot_id, "bot": True},
                            content=payload.get("content", ""), type=0, nonce=payload["nonce"],
                            edited_timestamp=None, mentions=[], attachments=[], embeds=[],
                            timestamp=datetime.now(timezone.utc).isoformat())
                if "message_reference" in payload:
                    ref = payload["message_reference"]
                    assert isinstance(ref, dict) and ref["fail_if_not_exists"]
                    parent = self.messages[channel, ref["message_id"]]
                    body.update(type=19, message_reference={"channel_id": channel, "message_id": parent["id"]},
                                referenced_message=parent)
                if attachment is not None:
                    data = attachment.get_payload(decode=True)
                    self.uploads.append(data)
                    body["attachments"] = [{"id": "8602", "filename": attachment.get_filename(),
                                            "content_type": attachment.get_content_type(),
                                            "size": len(data), "width": 2, "height": 1}]
                self.messages[channel, msg_id] = body
                self.posts.append(body.copy())
                self.post_payloads.append(payload.copy())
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
        if self.next_rate_limit and self.next_rate_limit[:2] == (method, path):
            _, _, scope, delay = self.next_rate_limit
            self.next_rate_limit = None
            status, body = 429, {"retry_after": delay, "global": scope == "global"}
            response_headers = f"Retry-After: {delay}\r\nX-RateLimit-Scope: {scope}\r\n"
            if scope == "global":
                response_headers += "X-RateLimit-Global: true\r\n"
        data = body if isinstance(body, bytes) else (b"" if status == 204 else json.dumps(body).encode())
        writer.write(f"HTTP/1.1 {status} test\r\n{response_headers}Content-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode() + data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()


class MuseStatusStream:
    """One upstream side-chat subscription. A new stream has no prior activity."""

    def __init__(self, session):
        self.session = session
        self.events = asyncio.Queue()
        self.seq = 0

    def emit(self, name, **payload):
        self.seq += 1
        self.events.put_nowait({"type": "event", "event": name, "seq": self.seq,
                                "payload": {"session_id": self.session, "is_thread": True, **payload}})

    def agent(self, activity):
        self.emit("agent.status", agent_id="fixture-root", activity_code=activity,
                  activity_text="private-fixture", decoration=None)

    def task(self, agent, status, children=None):
        count = {} if children is None else {"active_subagent_count": children}
        self.emit("task.status", root_agent_id="fixture-root", agent_id=agent,
                  task_id=f"{agent}-task", status=status, **count)


class VmUploadStream:
    """VM-side receiver for the broker's multipart POST /fs/upload."""

    def __init__(self, content_type, store):
        self.request = bytearray(f"Content-Type: {content_type}\r\n\r\n".encode())
        self.store = store
        self.status = None

    async def send_body(self, data, end_body=False):
        self.request.extend(data)
        if end_body:
            mime = BytesParser(policy=policy.default).parsebytes(bytes(self.request))
            fields = {p.get_param("name", header="content-disposition"): p for p in mime.iter_parts()}
            assert fields["overwrite"].get_content() == "true"
            await self.store(fields["path"].get_content(), fields["file"].get_payload(decode=True))
            self.status = 200

    async def wait_response(self):
        assert self.status == 200

    async def read(self):
        return None

    async def aclose(self):
        pass


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_install_route_deliver_and_recover(self):
        await self.run_fixture()

    async def test_proactive_opportunity(self):
        await self.run_fixture(proactive=("8100", "8102", "8103"), cooldowns={"8102": 60})

    async def test_delivery_during_proactive_checks(self):
        await self.run_fixture(proactive=tuple(map(str, range(8100, 8109))), check_priority=True)

    async def test_scratchpad(self):
        await self.run_fixture(scratchpad=True)

    async def test_channel_activity_typing(self):
        await self.run_fixture(activity=True)

    async def test_contextual_send_and_followups(self):
        await self.run_fixture(contextual=True)

    async def run_fixture(self, proactive=(), *, cooldowns=None, check_priority=False, scratchpad=False, activity=False,
                          contextual=False):
        binary = await asyncio.to_thread(test_binary)
        # A single pinned SDK connection supports 32 chat subscriptions.
        channels = map(str, range(8100, 8133)) if activity else proactive
        peer = DiscordPeer(SESSIONS | {c: str(UUID(int=int(c))) for c in channels if c not in SESSIONS})
        rest = await asyncio.start_server(peer.rest, "127.0.0.1", 0)
        async with rest, serve(peer.websocket, "127.0.0.1", 0) as gateway, asyncio.timeout(150):
            # All lifetimes must run the same binary, even if another
            # Cargo invocation relinks the test target during the broker test.
            with tempfile.TemporaryDirectory(dir=Path(binary).parent) as build, tempfile.TemporaryDirectory() as tmp:
                binary = shutil.copy2(binary, build)
                root = Path(tmp)
                opt_in = f'[guilds."8000"]\nproactive_channels = {json.dumps(proactive)}\n' if proactive else ""
                if cooldowns:
                    entries = ", ".join(f'"{channel}" = {minutes}' for channel, minutes in cooldowns.items())
                    opt_in += f"proactive_cooldown_minutes = {{ {entries} }}\n"
                (root / "config.toml").write_text(
                    'bot_token = "offline.fixture"\nowner_user_id = "8300"\n'
                    'muse_skills_dir = "workspace/custom-skills"\nprivate_phrases = ["private-fixture", "create"]\n'
                    + opt_in + '[guilds."8000".channels]\n' +
                    "".join(f'"{c}" = "{s}"\n' for c, s in peer.sessions.items())
                )
                env = dict(os.environ, DISCORD_TEST_ROOT=tmp,
                           DISCORD_TEST_HTTP_PORT=str(rest.sockets[0].getsockname()[1]),
                           DISCORD_TEST_WS=f"ws://127.0.0.1:{gateway.sockets[0].getsockname()[1]}")
                await self.exercise(binary, env, root, peer, proactive, check_priority, scratchpad, activity, contextual)

    async def exercise(self, binary, env, root, peer, proactive, check_priority, scratchpad, activity, contextual):
        host = Host(root)
        shell = ShellCommands(host.providers)
        api = OperatorAPI(host)
        uploads = asyncio.Queue()
        chats = asyncio.Queue()
        subscriptions = {session: asyncio.Queue() for session in peer.sessions.values()}
        subscription_attempts = set()
        gate_checked = asyncio.Event()
        held_ack = asyncio.Event()
        withdrawn = asyncio.Event()
        withdrawal_seen = asyncio.Event()
        unregistered_seen = asyncio.Event()
        acknowledged = False
        vm_files = {}
        vm_reads = []
        vm_root = root / "vm"
        lost_vm_receipts = set()
        inbox_opens = []
        received_images = []
        rejected_images = []
        image_admissions = 0
        admit = Transfers._admit

        def busy_on_first_image(manager, record):
            nonlocal image_admissions
            if (record.params["op"] == "vm.upload"
                    and record.params["vm_path"].startswith("workspace/amused-discord/inbox/")):
                inbox_opens.append((record.params["vm_path"], record.params.get("expected_bytes")))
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

        async def store_vm_file(path, data):
            if path == "workspace/custom-skills/amused-discord/SKILL.md":
                self.assertEqual(data, (ROOT / "skills/amused-discord/SKILL.md").read_bytes())
                release = asyncio.Event()
                await uploads.put(release)
                await release.wait()
                return
            target = (vm_root / path).resolve()
            self.assertTrue(target.is_relative_to(vm_root / "workspace/amused-discord/inbox"))
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            if path in lost_vm_receipts:
                raise ConnectionResetError("VM upload response lost")

        async def vm_download(transfer, record, path):
            vm_reads.append(path)
            data = vm_files[path]
            total = await transfer._produce(record, data, 0)
            transfer._check_total(record, total)
            return {}, total

        def status():
            state = host.status()
            if shell.session is not None and not shell.session.registered.is_set():
                unregistered_seen.set()
                return state
            local = state["catalog"]["local"]
            exact = set(local) == COMMANDS | {"system.run"}
            ready = acknowledged and exact
            if exact:
                gate_checked.set()
            state.update(registered=True)
            state["catalog"].update(acknowledged=local if ready else [], synchronized=ready)
            if withdrawn.is_set() and not acknowledged:
                withdrawal_seen.set()
                state["catalog"].update(acknowledged=[name for name in local if name != "discord.post_proactive"],
                                        synchronized=True)
            return state

        class Muse:
            async def subscribe_chat(self, session_id, *, opened):
                subscription_attempts.add(session_id)
                stream = MuseStatusStream(session_id)
                subscriptions[session_id].put_nowait(stream)
                opened.set()
                while (event := await stream.events.get()) is not None:
                    yield event

            async def stream_request(self, method, path, *, headers):
                assert (method, path) == ("POST", "/fs/upload")
                content_type = next(h.value for h in headers if h.key == "Content-Type")
                return VmUploadStream(content_type, store_vm_file)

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
                assert session_id == peer.sessions[msg["channel_id"]]
                await chats.put(msg)
                if msg.get("text") == "interrupted send":
                    await held_ack.wait()
                # Muse receives the message but returns an invalid acknowledgement.
                lost = msg["event"] == "proactive_opportunity" or msg.get("text") in ("lost receipt", "lost image receipt")
                response = {} if lost else {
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
                self.assertNotIn(b"hm=fixture", stderr)
                self.assertNotIn(b"alpha,37", stderr)
                self.assertLessEqual(subscription_attempts, subscriptions.keys())

        @asynccontextmanager
        async def broker(before_ack=None, *, wait_for_gate=True):
            nonlocal acknowledged
            acknowledged = False
            gate_checked.clear()
            async with serve_local(root / "control.sock", status,
                                   api=api, operator_uid=os.getuid(),
                                   provider_grants={os.getuid(): {"discord"}}):
                release = await uploads.get()
                self.assertFalse(host.providers.commands())
                release.set()
                while not host.providers.commands():
                    await asyncio.sleep(0.01)
                self.assertEqual(set(host.providers.commands()), COMMANDS)
                self.assertEqual(set(shell.specs()), COMMANDS | {"system.run"})
                send = host.providers.commands()["discord.send"]
                self.assertEqual({k: v["type"] for k, v in send["required"].items()},
                                 {"channel_id": "string", "send_id": "string"})
                self.assertEqual({k: v["type"] for k, v in send["optional"].items()},
                                 {"reply_to": "string", "context_message_ids": "array",
                                  "text": "string", "source": "object"})
                post = host.providers.commands()["discord.post_proactive"]
                self.assertEqual({k: v["type"] for k, v in post["required"].items()},
                                 {"channel_id": "string", "opportunity_id": "string", "text": "string"})
                spec = host.providers.commands()["discord.scratchpad"]
                self.assertEqual({k: v["type"] for k, v in spec["required"].items()},
                                 dict.fromkeys(["channel_id", "reply_to", "send_id", "note_id", "action"], "string"))
                self.assertEqual({k: v["type"] for k, v in spec["optional"].items()},
                                 dict.fromkeys(["kind", "text", "person_id"], "string"))
                for command, args in [
                    ("discord.read", {"channel_id": "9999"}),
                    ("discord.react", {"channel_id": "9999", "message_id": "11", "emoji": "👍"}),
                ]:
                    result = await host.providers.invoke(command, args, time.monotonic() + 2, host.providers.commands())
                    self.assertEqual(result["payload"], {"state": "refused", "reason": "forbidden"})
                if wait_for_gate:
                    async with asyncio.timeout(5 if before_ack else None):
                        await gate_checked.wait()
                self.assertTrue(chats.empty())
                if before_ack:
                    before_ack()
                acknowledged = True
                # Run commands against the catalog acknowledged on this simulated Muse link.
                gadget = SimpleNamespace(registered=asyncio.Event(), _closed=False, owned=lambda: True,
                                         _device=SimpleNamespace(commands=shell.specs()))
                gadget.registered.set()
                shell.session = gadget
                shell.catalog = _SessionCatalog(shell, gadget)
                try:
                    yield
                finally:
                    shell.session = shell.catalog = None

        async def invoke(name, **args):
            result = await asyncio.to_thread(shell.run, "discord." + name, args, 8000)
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
        with (patch.object(api, "session", return_value=Muse()),
              patch.object(Transfers, "_vm_download", vm_download), patch.object(Transfers, "_admit", busy_on_first_image)):
            if activity:
                async with process() as (ws, _):
                    await self.exercise_channel_activity(peer, broker, subscriptions, shell, unregistered_seen)
                    self.assertTrue(chats.empty())
                    # Missing a subscription grant must still permit ordinary delivery.
                    for index, grant in enumerate(("chat.subscribe", "chat.unsubscribe")):
                        with patch.object(api, "operations", api.operations - {grant}):
                            async with broker(wait_for_gate=False):
                                mark = message(500 + index, "8101", "delivery without an activity stream")
                                await peer.create(ws, mark)
                                self.assertEqual((await chats.get())["message_id"], mark["id"])
                                self.assertTrue(all(queue.empty() for queue in subscriptions.values()))
                return
            if scratchpad:
                async with process() as (ws, _):
                    with closing(sqlite3.connect(root / "state/journal.sqlite3")) as db:
                        await self.exercise_scratchpad(db, ws, peer, broker, chats, message, invoke)
                return
            if contextual:
                database = root / "state/journal.sqlite3"
                await self.exercise_contextual(process, database, peer, broker, chats, epoch, invoke, vm_files, vm_reads)
                return
            if proactive:
                database = root / "state/journal.sqlite3"
                async with process() as (ws, _):
                    with closing(sqlite3.connect(database, isolation_level=None)) as db:
                        if check_priority:
                            await self.exercise_priority(db, ws, peer, broker, chats, message, proactive, held_ack)
                            return
                        args, post_id = await self.exercise_proactive(db, ws, peer, broker, chats, message, invoke)
                config = root / "config.toml"
                enabled = config.read_text()
                disabled = enabled.replace(f'proactive_channels = {json.dumps(proactive)}', 'proactive_channels = []')
                config.write_text("".join(line for line in disabled.splitlines(keepends=True)
                                          if not line.startswith("proactive_cooldown_minutes ")))
                with closing(sqlite3.connect(database, isolation_level=None)) as db:
                    db.execute("UPDATE proactive_schedules SET next_at=?", (int(time.time()) - 1,))
                    async with process():
                        self.assertIsNone(db.execute("SELECT next_at FROM proactive_schedules").fetchone())
                    config.write_text(enabled)
                    restart = int(time.time())
                    async with process() as (ws, _):
                        mark = message(40, "8101", "re-enabled")
                        await peer.create(ws, mark)
                        async with broker():
                            self.assertEqual((await chats.get())["message_id"], mark["id"])
                            self.assertEqual((await invoke("post_proactive", **args))["message_id"], post_id)
                            self.assertEqual(len(peer.posts), 1)
                            self.assertTrue(peer.latest_checks.empty() and chats.empty())
                            schedules = dict(db.execute("SELECT channel_id,next_at FROM proactive_schedules"))
                            self.assertEqual(set(schedules), set(proactive))
                            for next_at in schedules.values():
                                self.assertGreaterEqual(next_at, restart + 12 * 3600)
                                self.assertLessEqual(next_at, int(time.time()) + 24 * 3600)
                return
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
                    self.assertEqual(peer.typing_pulses, [])
                await peer.create(ws, pending)
                async with broker():
                    self.assertEqual((await chats.get())["message_id"], pending["id"])

                    # A global limit on preflight applies before the sibling's first REST call.
                    unavailable = {"state": "refused", "reason": "unavailable"}
                    peer.next_rate_limit = "GET", "/applications/@me", "global", 60
                    start = len(peer.requests)
                    limited = dict(channel_id="8100", reply_to=owner["id"], send_id=str(UUID(int=25)),
                                   text="rate limited")
                    self.assertEqual(await invoke("send", **limited), unavailable)
                    self.assertEqual(peer.requests[start:], [("GET", "/applications/@me")])
                    sibling = dict(channel_id="8101", reply_to=pending["id"], send_id=str(UUID(int=24)),
                                   text="sibling")
                    self.assertEqual(await invoke("send", **sibling), unavailable)
                    self.assertEqual(peer.requests[start:], [("GET", "/applications/@me")])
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
                    self.assertEqual(await invoke("scratchpad", channel_id="8100", reply_to=ambiguous["reply_to"],
                                                  send_id=ambiguous["send_id"], note_id=str(UUID(int=30)), action="add",
                                                  kind="open-question", text="Was the answer received?"),
                                     {"state": "refused", "reason": "unavailable"})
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

                    ordinary = dict(channel_id="8100", reply_to=fence["id"],
                                    send_id="060d676a-3681-42c5-b9d8-1cd9ff3e07f7", text="answer from Muse")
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
                    source_picture = test_png(comment=b"inline fixture note")
                    cdn_path = "/attachments/8100/8501/picture.png"
                    peer.cdn[cdn_path] = source_picture
                    source = {"id": "8501", "filename": "picture.png", "content_type": "image/png",
                              "size": len(source_picture), "width": 2, "height": 1,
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
                    peer.cdn[cdn_path] = source_picture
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

                    document = message(300, "8100", "read the attached files")
                    args = dict(channel_id="8100", message_id=document["id"])
                    inbox = f"workspace/amused-discord/inbox/8100/{document['id']}"
                    csv_data = b"name,count\r\nalpha,37\r\n"
                    bin_data = bytes(range(256))
                    pdf_data = b"%PDF-1.4\n% fixture document\n%%EOF\n"
                    second_png = test_png(pixels=b"\x00\x00\xff\xff\xff\xff")
                    # One-pixel images with a GIF comment and WebP EXIF coordinates at 0°N, 0°E.
                    gif = b64decode(
                        "R0lGODlhAQABAIEAAA03TQAAAAAAAAAAACH+EEdJRiBmaXh0dXJlIG5vdGUALAAAAAABAAEAAAgEAAEEBAA7"
                    )
                    webp = b64decode(
                        "UklGRrgAAABXRUJQVlA4WAoAAAAIAAAAAAAAAAAAVlA4TBEAAAAvAAAAAAfQmza0qf+BiOh/AABFWElGgAAAAE1N"
                        "ACoAAAAIAAGIJQAEAAAAAQAAABoAAAAAAAQAAQACAAAAAk4AAAAAAgAFAAAAAwAAAFAAAwACAAAAAkUAAAAABAAFAAAA"
                        "AwAAAGgAAAAAAAAAAAAAAAEAAAAAAAAAAQAAAAAAAAABAAAAAAAAAAEAAAAAAAAAAQAAAAAAAAAB"
                    )
                    files = [
                        ("8502", "counts.csv", "text/csv", csv_data),
                        ("8503", "sample.bin", "application/octet-stream", bin_data),
                        ("8504", "report.pdf", "application/pdf", pdf_data),
                        ("8507", "comment.gif", "image/gif", gif),
                        ("8508", "location.webp", "image/webp", webp),
                        ("8505", "picture.png", "image/png", picture),
                        ("8506", "picture.png", "image/png", second_png),
                    ]

                    def attachment(file_id, name, mime, data):
                        cdn_path = f"/attachments/8100/{file_id}/{name}"
                        peer.cdn[cdn_path] = data
                        return {
                            "id": file_id, "filename": name, "content_type": mime, "size": len(data),
                            "url": f"http://127.0.0.1:{env['DISCORD_TEST_HTTP_PORT']}{cdn_path}?hm=fixture",
                        }

                    document["attachments"] = [attachment(*f) for f in files]
                    images_before = len(received_images)
                    originals = [attachment("8517", "a.gif", "image/gif", gif),
                                 attachment("8518", "b.webp", "image/webp", webp)]
                    await peer.create(ws, dict(message(299, "8100", "original images"), attachments=originals))
                    passive = await chats.get()
                    self.assertEqual([a["id"] for a in passive["attachments"]], ["8517", "8518"])
                    self.assertEqual(passive["image"]["state"], "unavailable")
                    self.assertEqual(len(received_images), images_before)
                    self.assertEqual(inbox_opens, [])
                    await peer.create(ws, document)
                    descriptor = await chats.get()
                    self.assertEqual([a["id"] for a in descriptor["attachments"]], [f[0] for f in files])
                    self.assertEqual(descriptor["image"]["attachment_id"], "8505")
                    self.assertEqual(received_images[images_before:], [(picture, "image/png", SESSIONS["8100"])])
                    self.assertNotIn("hm=fixture", json.dumps(descriptor))
                    receipts = {}
                    expected_opens = []
                    for file_id, _, _, data in files:
                        digest = sha256(data).hexdigest()
                        path = f"{inbox}/{file_id}/{digest}"
                        receipts[file_id] = {"state": "fetched", "attachment_id": file_id, "vm_path": path,
                                             "bytes": len(data), "sha256": digest}
                        if file_id in ("8502", "8504", "8506", "8507", "8508"):
                            result = await invoke("fetch_attachment", attachment_id=file_id, **args)
                            self.assertEqual(result, receipts[file_id])
                            self.assertEqual((vm_root / path).read_bytes(), data)
                            expected_opens.append((path, len(data)))

                    # The VM commits the second file then loses its acknowledgement.
                    # Only the confirmed file may expose a path in the batch response.
                    bin_path = receipts["8503"]["vm_path"]
                    lost_vm_receipts.add(bin_path)
                    batch = await invoke("fetch_attachment", **args)
                    self.assertEqual(batch["state"], "complete", batch)
                    self.assertEqual(len(batch["results"]), len(files))
                    for (file_id, _, _, data), result in zip(files, batch["results"]):
                        receipt = receipts[file_id]
                        expected = {"state": "unknown", "attachment_id": file_id} if file_id == "8503" else receipt
                        self.assertEqual(result, expected)
                        self.assertEqual((vm_root / receipt["vm_path"]).read_bytes(), data)
                        expected_opens.append((receipt["vm_path"], len(data)))
                    self.assertEqual(inbox_opens, expected_opens)
                    self.assertEqual(len(received_images), images_before + 1)

                    # Corrupt only the receipt after the real upload completes.
                    upload = Transfers._vm_upload

                    async def wrong_destination(transfer, record, path, overwrite):
                        _, count = await upload(transfer, record, path, overwrite)
                        return {"vm_path": bin_path}, count

                    with patch.object(Transfers, "_vm_upload", wrong_destination):
                        bad = await invoke("fetch_attachment", attachment_id="8502", **args)
                    self.assertEqual(bad, {"state": "unknown", "attachment_id": "8502"})

                    with patch("amused.transfers.MAX_ACTIVE_TOTAL", 0), patch.object(Transfers, "_vm_upload") as write:
                        declined = await invoke("fetch_attachment", attachment_id="8502", **args)
                        write.assert_not_called()
                    self.assertEqual(declined, {"state": "refused", "reason": "unavailable", "attachment_id": "8502"})
                    draft = dict(channel_id="8100", reply_to=document["id"], send_id=str(UUID(int=300)))
                    posted = await invoke("send", **draft, text="I checked the files")
                    self.assertEqual((posted["state"], posted["message_id"]), ("posted", peer.posts[-1]["id"]))
                    self.assertEqual((await chats.get())["reply_to"], document["id"])
                    await self.exercise_media_references(peer, ws, message, chats, invoke, attachment, vm_root)
                    # Neither a missed deletion nor a filtered follow-up updates the admitted source.
                    deleted = message(430, "8100", "question")
                    answered = message(440, "8101", "question")
                    for raw in (deleted, answered):
                        await peer.create(ws, raw)
                        self.assertEqual((await chats.get())["message_id"], raw["id"])
                    del peer.messages["8100", deleted["id"]]
                    await peer.create(ws, message(441, "8101", "private-fixture"))
                    self.assertEqual(
                        await invoke("send", channel_id="8100", reply_to=deleted["id"],
                                     send_id=str(UUID(int=430)), text="answer"),
                        {"state": "refused", "reason": "deleted"},
                    )
                    self.assertEqual(
                        await invoke("send", channel_id="8101", reply_to=answered["id"],
                                     send_id=str(UUID(int=440)), text="answer"),
                        {"state": "refused", "reason": "stale"},
                    )
                    peer.next_rate_limit = "GET", "/applications/@me", "global", 60
                    self.assertEqual(await invoke("read", channel_id="8100"), unavailable)
                    requests = len(peer.requests)

                # Keep the provider running across the broker disconnect and its next skill upload.
                await peer.create(ws, message(550, "8101", "ready after broker reconnect"))
                async with broker():
                    self.assertEqual(await invoke("read", channel_id="8101"), unavailable)
                    self.assertEqual(peer.requests[requests:], [])
                    self.assertEqual(peer.typing_pulses, [])

    async def exercise_channel_activity(self, peer, broker, subscriptions, shell, unregistered_seen):
        async def connected():
            streams = {}
            try:
                async with asyncio.timeout(14):
                    for channel, session in peer.sessions.items():
                        streams[channel] = await subscriptions[session].get()
            except TimeoutError:
                self.fail(f"No subscription for channel {channel}")
            return streams

        expected = []

        async def pulse(channel):
            expected.append(channel)
            if len(peer.typing_pulses) < len(expected):
                peer.pulsed.clear()
                await asyncio.wait_for(peer.pulsed.wait(), 14)
            self.assertEqual(peer.typing_pulses, expected)
            return peer.last_pulse_at

        async def quiet():
            self.assertEqual(peer.typing_pulses, expected)
            peer.pulsed.clear()
            # Allow a full refresh interval and its Discord request deadline.
            try:
                await asyncio.wait_for(peer.pulsed.wait(), 13)
            except TimeoutError:
                return
            self.fail(f"Unexpected typing pulses: {peer.typing_pulses[len(expected):]}")

        # These streams carry manual/background work. No Discord message or tool call starts it.
        async with broker(wait_for_gate=False):
            streams = await connected()
            first, last = streams["8100"], streams["8132"]
            first.agent("working")
            started = await pulse("8100")
            # A short idle gap must not produce another immediate POST.
            first.agent("online")
            await asyncio.sleep(0.3)
            first.agent("working")
            first.task("fixture-root", "running", 1)
            first.task("fixture-child", "running")
            first.agent("online")
            first.task("fixture-root", "completed", 1)
            first.task("fixture-child", "completed")
            self.assertGreater(await pulse("8100") - started, 5)
            first.task("fixture-root", "completed", 0)
            await quiet()

            last.task("fixture-child", "running")
            await pulse("8132")
            last.events.put_nowait(None)  # The upstream stream ends while this route is busy.
            last = await asyncio.wait_for(subscriptions[last.session].get(), 12)
            first.agent("working")
            await pulse("8100")
            first.agent("online")
            await quiet()
            last.agent("working")
            await pulse("8132")

        # The broker socket now disconnects with the last session still busy.
        async with broker(wait_for_gate=False):
            streams = await connected()
            await quiet()
            streams["8132"].agent("working")
            await pulse("8132")
            peer.no_send.add("8132")
            await asyncio.wait_for(peer.denied.wait(), 12)
            streams["8100"].agent("working")
            await pulse("8100")
            shell.session.registered.clear()
            try:
                await asyncio.wait_for(unregistered_seen.wait(), 12)
                await quiet()
            finally:
                shell.session.registered.set()

        self.assertEqual(peer.messages, {})
        self.assertFalse(any("/messages" in path for _, path in peer.requests), peer.requests)

    async def exercise_scratchpad(self, db, ws, peer, broker, chats, message, invoke):
        async def deliver(raw):
            await peer.create(ws, raw)
            envelope = await asyncio.wait_for(chats.get(), 6)
            self.assertEqual(envelope["message_id"], raw["id"])
            return envelope

        async def confirmed_reply(raw, send_id):
            draft = dict(channel_id=raw["channel_id"], reply_to=raw["id"], send_id=str(UUID(int=send_id)))
            reply = await invoke("send", **draft, text="Acknowledged.")
            self.assertEqual(reply["state"], "posted", reply)
            receipt = await asyncio.wait_for(chats.get(), 6)
            self.assertEqual((receipt["event"], receipt["message_id"]), ("posted", reply["message_id"]))
            self.assertNotIn("scratchpad", receipt)
            return draft

        source = message(600, "8100", "Use the stable branch. I can review it on Monday.")
        await peer.create(ws, source)
        channel_id, personal_id = (str(UUID(int=i)) for i in (601, 602))
        channel = dict(note_id=channel_id, kind="decision", text="Ship the stable branch.")
        personal = dict(note_id=personal_id, kind="note", text="Available Monday.", person_id="8300")
        async with broker():
            self.assertNotIn("scratchpad", await chats.get())
            # Compare the regular projection at its full ASCII budget with
            # another copy while notes are active.
            large_text = "🚀" * 5120
            baseline = await deliver(dict(message(601, "8100", large_text), author={"id": "8301"}))
            draft = dict(channel_id="8100", reply_to=source["id"], send_id=str(UUID(int=603)))
            self.assertEqual(await invoke("scratchpad", **draft, **channel, action="add"),
                             {"state": "refused", "reason": "unavailable"})

            unsent = dict(message(602, "8100", "Another participant"), author={"id": "8301"})
            self.assertNotIn("scratchpad", await deliver(unsent))
            draft = await confirmed_reply(source, 605)
            self.assertEqual(await invoke("scratchpad", **draft, **dict(personal, person_id="8301"), action="add"),
                             {"state": "refused", "reason": "forbidden"})
            for note in (channel, personal):
                self.assertEqual(await invoke("scratchpad", **draft, **note, action="add"),
                                 {"state": "added", "note_id": note["note_id"]})
            self.assertEqual(await invoke("scratchpad", **draft, note_id=personal_id, action="pin"),
                             {"state": "pinned", "note_id": personal_id})
            sibling = await deliver(message(610, "8101", "Same author in another channel"))
            self.assertNotIn("scratchpad", sibling)
            peer.next_rate_limit = "GET", f"/channels/8100/messages/{source['id']}", "user", 5
            self.assertNotIn("scratchpad", await deliver(message(615, "8100", "Source temporarily unavailable")))
            later = await deliver(message(620, "8100", "What did we agree?"))
            notes = {n["note_id"]: n for n in later["scratchpad"]}
            self.assertEqual(len(later["scratchpad"]), 2)
            self.assertGreater(notes[channel_id].pop("expires_at"), time.time())
            self.assertEqual(notes, {channel_id: channel | {"source_message_id": source["id"], "pinned": False},
                                     personal_id: personal | {"source_message_id": source["id"], "pinned": True}})
            full = await deliver(dict(message(625, "8100", large_text), author={"id": "8301"}))
            self.assertEqual((full["text"], full["truncated_fields"]), (baseline["text"], baseline["truncated_fields"]))
            self.assertNotIn("scratchpad", full)
            self.assertLessEqual(len(json.dumps(full, separators=(",", ":"))), 60 * 1024)
            other = dict(message(630, "8100", "Mentioning a colleague"), author={"id": "8301"}, mentions=[{"id": "8300"}])
            self.assertEqual([n["note_id"] for n in (await deliver(other))["scratchpad"]], [channel_id])
            reference = {"type": 0, "channel_id": "8100", "message_id": source["id"]}
            child = dict(message(631, "8100", "A reply to the reviewer"), author={"id": "8301"}, type=19,
                         message_reference=reference, referenced_message=source)
            self.assertEqual({n["note_id"] for n in (await deliver(child))["scratchpad"]}, {channel_id, personal_id})

            # The optional source check sees the parent, then the final trigger
            # GET omits it. The personal note must follow the final view.
            child = dict(child, id=message(632, "8100", "")["id"])
            child_key = ("8100", child["id"])

            def omit_parent_on_final_fetch():
                peer.before_fetch[child_key] = lambda: peer.messages[child_key].pop("referenced_message")

            peer.before_fetch["8100", source["id"]] = omit_parent_on_final_fetch
            final_child = await deliver(child)
            self.assertEqual(final_child["reply_context"], {"state": "unavailable"})
            self.assertEqual([n["note_id"] for n in final_child["scratchpad"]], [channel_id])
            bot = dict(message(640, "8100", "Automated status"), author={"id": "8302", "bot": True})
            self.assertNotIn("scratchpad", await deliver(bot))
            for query in ({}, {"reply_to": source["id"]}):
                result = await invoke("read", channel_id="8100", **query)
                self.assertIn("trigger" if query else "messages", result)
                page = json.dumps(result)
                self.assertNotIn("scratchpad", page)
                self.assertNotIn(channel["text"], page)
                self.assertNotIn(personal["text"], page)
            self.assertEqual(await invoke("scratchpad", **draft, note_id=personal_id, action="resolve"),
                             {"state": "resolved", "note_id": personal_id})
            remaining = await deliver(message(650, "8100", "Which branch?"))
            self.assertEqual([n["note_id"] for n in remaining["scratchpad"]], [channel_id])

            # The edit was missed by the Gateway. Optional REST validation must
            # withhold the stale note and still deliver this new human create.
            peer.messages["8100", source["id"]] = dict(source, content="Use main instead.",
                                                        edited_timestamp=datetime.now(timezone.utc).isoformat())
            new_source = message(660, "8100", "Review scheduled for Thursday.")
            self.assertNotIn("scratchpad", await deliver(new_source))
            draft = await confirmed_reply(new_source, 661)
            for i in range(662, 667):
                note = dict(note_id=str(UUID(int=i)), kind="note", text=f"Thursday review item {i}.")
                self.assertEqual(await invoke("scratchpad", **draft, **note, action="add"),
                                 {"state": "added", "note_id": note["note_id"]})
            capped = await deliver(message(668, "8100", "What are the review items?"))
            self.assertEqual(len({n["note_id"] for n in capped["scratchpad"]}), 4)
            self.assertEqual(len(capped["scratchpad"]), 4)

            # Withdraw the source after its REST read, while the primary create
            # waits for its final access check. Observe the Gateway transaction
            # before releasing that check.
            entered, release = asyncio.Event(), asyncio.Event()
            peer.before_fetch["8100", new_source["id"]] = lambda: setattr(peer, "access_gate", (entered, release))
            final = message(670, "8100", "When is the review?")
            await peer.create(ws, final)
            try:
                async with asyncio.timeout(5):
                    await entered.wait()
                    await peer.dispatch(ws, "MESSAGE_DELETE", {k: new_source[k] for k in ("guild_id", "channel_id", "id")})
                    while not db.execute("SELECT 1 FROM envelopes WHERE message_id=? AND event='delete'",
                                         (new_source["id"],)).fetchone():
                        await asyncio.sleep(0.01)
            finally:
                release.set()
            for event, message_id in (("create", final["id"]), ("delete", new_source["id"])):
                envelope = await asyncio.wait_for(chats.get(), 6)
                self.assertEqual((envelope["event"], envelope["message_id"]), (event, message_id))
                self.assertNotIn("scratchpad", envelope)

    async def exercise_priority(self, db, ws, peer, broker, chats, message, proactive, held_ack):
        def next_at(channel):
            return db.execute("SELECT next_at FROM proactive_schedules WHERE channel_id=?", (channel,)).fetchone()[0]

        background, ninth = proactive[:-1], proactive[-1]
        due = int(time.time()) + 6
        db.executemany("INSERT INTO proactive_schedules(guild_id,channel_id,session_id,next_at) "
                       "VALUES ('8000',?,?,?)", [(c, peer.sessions[c], due - 1) for c in background]
                       + [(ninth, peer.sessions[ninth], due)])
        peer.release_latest = asyncio.Event()
        warmup = message(198, ninth, "warm up the connection")
        await peer.create(ws, warmup)
        async with broker():
            self.assertEqual((await chats.get())["message_id"], warmup["id"])
            try:
                async with asyncio.timeout(6):
                    first = await peer.latest_checks.get()
                # The provider times out each check after five seconds. Require
                # the ordinary delivery while all eight requests are still held.
                async with asyncio.timeout(3):
                    held = [first] + [await peer.latest_checks.get() for _ in background[1:]]
                    self.assertCountEqual(held, background)
                    self.assertEqual(next_at(ninth), due)
                    marker = message(200, ninth, "ordinary traffic during quiet checks")
                    await peer.create(ws, marker)
                    received = await chats.get()
                    self.assertEqual((received["event"], received["message_id"]), ("create", marker["id"]))
            finally:
                peer.release_latest.set()

            async with asyncio.timeout(5):
                offers = [await chats.get() for _ in background]
                while next_at(ninth) == due:
                    await asyncio.sleep(0.01)
            self.assertCountEqual([(o["event"], o["channel_id"]) for o in offers],
                                  [("proactive_opportunity", c) for c in background])
            self.assertTrue(peer.latest_checks.empty() and chats.empty())

        # In the reverse case every ordinary delivery is waiting for Muse's
        # receipt. Leave the due check pending until a delivery finishes.
        idle, occupied = proactive[0], proactive[1:]
        due = int(time.time()) + 10
        db.execute("UPDATE proactive_schedules SET next_at=? WHERE channel_id=?", (due, idle))
        pending = [message(300 + i, ch, "interrupted send") for i, ch in enumerate(occupied)]
        expected = {p["id"] for p in pending}
        for item in pending:
            await peer.create(ws, item)
        async with broker():
            try:
                async with asyncio.timeout(6):
                    arrivals = [await chats.get() for _ in pending]
                self.assertCountEqual([e["message_id"] for e in arrivals], expected)
                self.assertLess(time.time(), due)
                await asyncio.sleep(due + 2 - time.time())
                self.assertEqual(db.execute("SELECT count(*) FROM envelopes WHERE state='in_flight'").fetchone(), (8,))
                self.assertEqual(next_at(idle), due)
                self.assertTrue(peer.latest_checks.empty())
            finally:
                held_ack.set()
            async with asyncio.timeout(5):
                self.assertEqual(await peer.latest_checks.get(), idle)
                while not expected.issubset(row[0] for row in db.execute("SELECT message_id FROM envelopes WHERE state='accepted'")):
                    await asyncio.sleep(0.01)
            self.assertEqual(db.execute("SELECT count(*) FROM proactive_offers WHERE channel_id=?",
                                        (idle,)).fetchone(), (1,))
            self.assertTrue(chats.empty())

    async def exercise_media_references(self, peer, ws, message, chats, invoke, attachment, vm_root):
        def descriptors(value):
            if isinstance(value, dict):
                if "source" in value and "presentation" in value:
                    yield value
                for child in value.values():
                    yield from descriptors(child)
            elif isinstance(value, list):
                for item in value:
                    yield from descriptors(item)

        # A two-frame GIF uploaded through a component. Discord can omit the file
        # from the top-level attachments array and its size from the media item.
        gif = b64decode("R0lGODlhAgABAIEAAP8AAAAAAAAAAAAAACH/C05FVFNDQVBFMi4wAwEAAAAh+QQACgAAACwAAAAA"
                        "AgABAAAIBQABAAgIACH5BAEKAAEALAAAAAACAAEAgQCAAAAAAAAAAAAAAAgFAAEACAgAOw==")
        file = attachment("8520", "motion.gif", "image/gif", gif)
        media = {"attachment_id":file["id"], "url":file["url"], "content_type":"image/gif",
                 "width":2, "height":1, "flags":1}
        credential_link = "https://example.org/file?secret_key=synthetic-value"
        unflagged = {key:value for key, value in media.items() if key != "flags"}
        msg = dict(message(320, "8100", "What changes between the frames?"), attachments=[],
                   components=[{"type":12, "items":[{"media":unflagged, "description":f"See {credential_link}"},
                                                    {"media":media}]},
                               {"type":13, "file":media, "name":"motion.gif"}])
        file_path = urlsplit(file["url"]).path
        await peer.create(ws, msg)
        event = await chats.get()
        self.assertEqual([row["id"] for row in event["attachments"]], ["8520"])
        refs = list(descriptors(event["components"]))
        self.assertEqual([(r["source"], r["presentation"], r["attachment_id"]) for r in refs],
                         [("upload", "animation", "8520"), ("upload", "animation", "8520"),
                          ("upload", "file", "8520")])
        self.assertEqual(event["components"][0]["items"][0]["description"], "See [private link]")
        self.assertNotIn("hm=fixture", json.dumps(event))
        self.assertNotIn(("GET", file_path), peer.requests)
        args = {"channel_id":"8100", "message_id":msg["id"]}
        batch = await invoke("fetch_attachment", **args)
        self.assertEqual(batch["state"], "complete", batch)
        stored, = batch["results"]
        digest = sha256(gif).hexdigest()
        path = f"workspace/amused-discord/inbox/8100/{msg['id']}/8520/{digest}"
        self.assertEqual(stored, {"state":"fetched", "attachment_id":"8520",
                                  "bytes":len(gif), "sha256":digest, "vm_path":path})
        self.assertEqual((vm_root / path).read_bytes(), gif)
        self.assertEqual(peer.requests.count(("GET", file_path)), 1)

        # Discord can replace a component upload without changing edited_timestamp.
        # First expose the replacement only through REST to exercise send preflight.
        text_file = attachment("8521", "notes.txt", "text/plain", b"updated")
        components = [{"type":13, "file":{"attachment_id":text_file["id"], "url":text_file["url"]}}]
        key = (msg["channel_id"], msg["id"])
        peer.messages[key] = peer.messages[key] | {"components":components}
        posts_before = len(peer.posts)
        stale = await invoke("send", channel_id=key[0], reply_to=key[1],
                             send_id=str(UUID(int=8521)), text="answer based on motion.gif")
        self.assertEqual(stale, {"state":"refused", "reason":"stale"})
        self.assertEqual(len(peer.posts), posts_before)
        await peer.dispatch(ws, "MESSAGE_UPDATE", {"guild_id":"8000", "channel_id":key[0],
                                                   "id":key[1], "components":components})
        changed = await chats.get()
        self.assertEqual((changed["event"], changed["message_id"]), ("update", msg["id"]))
        self.assertEqual([row["id"] for row in changed["attachments"]], [text_file["id"]])

        link = "https://example.org/share/clip"
        share = dict(message(321, "8100", link), embeds=[], attachments=[])
        await peer.create(ws, share)
        first = await chats.get()
        self.assertEqual((first["message_id"], first["text"], first["embeds"]), (share["id"], link, []))
        preview = {"type":"gifv", "url":link, "video":{"url":"https://media.example.org/clip-secret.mp4"},
                   "thumbnail":{"url":"https://media.example.org/poster-secret.jpg", "width":30, "height":20}}
        await peer.dispatch(ws, "MESSAGE_UPDATE", {"guild_id":"8000", "channel_id":"8100",
                                                   "id":share["id"], "embeds":[preview]})
        # A create in the same FIFO is a barrier for the passive unfurl.
        public = "Score 0.5/1.0. Allow 10.0.0.0/8. Article https://example.org/story"
        barrier = message(322, "8100", f"{public} and a dashboard http://intranet.local/account and {credential_link}")
        await peer.create(ws, barrier)
        delivered = await chats.get()
        self.assertEqual((delivered["message_id"], delivered["text"]),
                         (barrier["id"], f"{public} and a dashboard [private link] and [private link]"))
        posts_before = len(peer.posts)
        filtered = await invoke("send", channel_id="8100", reply_to=barrier["id"],
                                send_id=str(UUID(int=8522)), text=credential_link)
        self.assertEqual(filtered, {"state":"refused","reason":"filtered"})
        self.assertEqual(len(peer.posts), posts_before)
        history = await invoke("read", channel_id="8100", limit=10)
        by_id = {row["message_id"]:row for row in history["messages"]}
        self.assertEqual(by_id[msg["id"]]["components"], changed["components"])
        gifv, = by_id[share["id"]]["embeds"]
        self.assertEqual(gifv["type"], "gifv")
        self.assertEqual({(r["source"],r["presentation"]) for r in descriptors(gifv)},
                         {("external","animation"),("external","poster")})
        self.assertNotIn("clip-secret", json.dumps(gifv))
        self.assertNotIn("poster-secret", json.dumps(gifv))
        self.assertEqual(by_id[barrier["id"]]["text"], delivered["text"])

        # REST omits the outer guild ID. The authorized route still determines
        # whether the referenced guild can contribute component uploads.
        foreign = dict(message(323, "8100", "A reference to another guild"), type=19,
                       message_reference={"type":0, "channel_id":"8100", "guild_id":"8999",
                                          "message_id":msg["id"]}, attachments=[], components=components)
        del foreign["guild_id"]
        peer.messages["8100", foreign["id"]] = foreign
        rows = await invoke("read", channel_id="8100", limit=1)
        row, = rows["messages"]
        self.assertEqual((row["message_id"], row["reference_kind"]), (foreign["id"], "cross_channel"))
        self.assertEqual(row["attachments"], [])
        self.assertEqual(row["components"][0]["file"]["source"], "unavailable")
        cdn_request = ("GET", urlsplit(text_file["url"]).path)
        before = peer.requests.count(cdn_request)
        refused = await invoke("fetch_attachment", channel_id="8100", message_id=foreign["id"],
                               attachment_id=text_file["id"])
        self.assertEqual(refused, {"state":"refused", "attachment_id":text_file["id"], "reason":"unavailable"})
        self.assertEqual(peer.requests.count(cdn_request), before)

    async def exercise_proactive(self, db, ws, peer, broker, chats, message, invoke):
        active_channel, channel, default_channel = "8100", "8102", "8103"
        enabled = (active_channel, channel, default_channel)
        # The last speaker posted after even the 45-minute-old dispatch below.
        old_ms = int(time.time() * 1000) - 40 * 60 * 1000
        for ch in enabled:
            old = message(1, ch, "private-fixture history")
            old.update(id=str(((old_ms - 1420070400000) << 22) + int(ch)),
                       timestamp=datetime.fromtimestamp(old_ms / 1000, timezone.utc).isoformat())
            if ch != active_channel:
                old["author"] = {"id": "8302", "username": "fixture bot", "bot": True}
            peer.messages[ch, old["id"]] = old

        def schedules():
            return db.execute("SELECT guild_id,channel_id,session_id,next_at FROM proactive_schedules "
                              "ORDER BY channel_id").fetchall()

        def schedule(ch, due):
            self.assertEqual(db.execute("UPDATE proactive_schedules SET next_at=? WHERE channel_id=?",
                                        (due, ch)).rowcount, 1)

        previous_ids = {ch: str(UUID(int=int(ch), version=4)) for ch in (channel, default_channel)}

        def set_previous_dispatch(ch, minutes_ago):
            previous = int(time.time()) - minutes_ago * 60
            db.execute("INSERT INTO proactive_offers(id,guild_id,channel_id,session_id,issued_at,expires_at,state,last_dispatch) "
                       "VALUES (?,'8000',?,?,?,?,'spent',?) ON CONFLICT(id) DO UPDATE SET issued_at=excluded.issued_at,"
                       "expires_at=excluded.expires_at,last_dispatch=excluded.last_dispatch",
                       (previous_ids[ch], ch, peer.sessions[ch], previous - 60, previous + 840, previous))

        async def wait_pending(item, event):
            async with asyncio.timeout(5):
                while not db.execute("SELECT 1 FROM envelopes WHERE channel_id=? AND message_id=? "
                                     "AND event=? AND state='pending'", (item["channel_id"], item["id"], event)).fetchone():
                    await asyncio.sleep(0.01)

        start = int(time.time())
        marker = message(10, "8101", "ordinary traffic on disabled route")
        await peer.create(ws, marker)
        async with broker():
            self.assertEqual((await chats.get())["message_id"], marker["id"])
            while len(rows := schedules()) < len(enabled):
                await asyncio.sleep(0.01)
            self.assertEqual([row[:3] for row in rows], [("8000", ch, peer.sessions[ch]) for ch in enabled])
            for _, _, _, next_at in rows:
                self.assertGreaterEqual(next_at, start + 12 * 3600)
                self.assertLessEqual(next_at, int(time.time()) + 24 * 3600)
            self.assertTrue(peer.latest_checks.empty() and chats.empty())

        active = message(20, active_channel, "still talking")
        await peer.create(ws, active)
        await wait_pending(active, "create")
        schedule(active_channel, int(time.time()) - 1)
        set_previous_dispatch(channel, 45)
        schedule(channel, int(time.time()) - 1)
        async with broker():
            self.assertEqual((await chats.get())["message_id"], active["id"])
            edit = dict(active, content="still here", edited_timestamp=datetime.now(timezone.utc).isoformat(),
                        pinned=False, mention_everyone=False, mention_roles=[], attachments=[], embeds=[])
            await peer.dispatch(ws, "MESSAGE_UPDATE", edit)
            self.assertEqual((await chats.get())["event"], "update")
            self.assertEqual(peer.posts, [])
            await peer.dispatch(ws, "MESSAGE_DELETE", {"guild_id": "8000", "channel_id": active_channel, "id": active["id"]})
            self.assertEqual((await chats.get())["event"], "delete")
            async with asyncio.timeout(2):
                while db.execute("SELECT state FROM envelopes WHERE message_id=? AND event='delete'",
                                 (active["id"],)).fetchone() != ("accepted",):
                    await asyncio.sleep(0.01)
            self.assertGreater(db.execute("SELECT next_at FROM proactive_schedules WHERE channel_id=?",
                                          (channel,)).fetchone()[0], int(time.time()))
            self.assertEqual(db.execute("SELECT id FROM proactive_offers WHERE channel_id=?", (channel,)).fetchall(),
                             [(previous_ids[channel],)])
            while not peer.latest_checks.empty():
                self.assertEqual(peer.latest_checks.get_nowait(), channel)

        # All routes are idle and overdue on reconnect. Deletion exposes old
        # REST history on 8100, but its recent Gateway create still counts.
        due = int(time.time()) - 60
        for ch in enabled:
            schedule(ch, due)

        # The two bot-only routes last posted two hours ago. Only the one
        # with a 60-minute cooldown may receive and consume a grant now.
        for ch in (channel, default_channel):
            set_previous_dispatch(ch, 120)

        def still_overdue():
            self.assertIsNone(db.execute("SELECT 1 FROM envelopes WHERE body IS NOT NULL").fetchone())
            self.assertEqual([row[3] for row in schedules()], [due] * len(enabled))
            self.assertTrue(peer.latest_checks.empty() and chats.empty())

        before = int(time.time())
        async with broker(before_ack=still_overdue):
            async with asyncio.timeout(6):
                offer = await chats.get()
            opportunity = UUID(offer["opportunity_id"])
            self.assertEqual(opportunity.version, 4)
            expiry = offer["expires_at_unix"]
            self.assertEqual(offer, {"v": 1, "event": "proactive_opportunity", "guild_id": "8000",
                                    "channel_id": channel, "opportunity_id": str(opportunity), "expires_at_unix": expiry})
            self.assertGreaterEqual(expiry, before + 900)
            self.assertLessEqual(expiry, int(time.time()) + 900)
            args = dict(channel_id=channel, opportunity_id=str(opportunity), text="any plans for tomorrow?")
            self.assertEqual(await invoke("post_proactive", **(args | {"channel_id": "8101"})),
                             {"state": "refused", "reason": "forbidden"})
            # Quiet proactive stays independent of contextual sends: a proactive
            # UUID cannot be consumed by discord.send and stale history cannot open authority.
            old_channel_id = next(msg_id for (ch, msg_id) in peer.messages if ch == channel)
            self.assertEqual(
                await invoke("send", channel_id=channel, context_message_ids=[old_channel_id],
                             send_id=str(opportunity), text="hijack proactive"),
                {"state": "refused", "reason": "invalid"},
            )
            self.assertEqual(
                await invoke("send", channel_id=channel, context_message_ids=[old_channel_id],
                             send_id=str(UUID(int=999)), text="stale history input"),
                {"state": "refused", "reason": "unavailable"},
            )
            self.assertEqual(peer.posts, [])
            post = await invoke("post_proactive", **args)
            self.assertEqual((post["state"], post["text"]), ("posted", args["text"]))
            self.assertIn("reply_to", post)
            self.assertIsNone(post["reply_to"])
            again = await invoke("post_proactive", **args)
            self.assertEqual((again["state"], again["message_id"]), ("posted", post["message_id"]))
            self.assertEqual(len(peer.posts), 1)
            own = peer.posts[0]
            self.assertEqual((own["type"], own["channel_id"], own["nonce"]),
                             (0, channel, urlsafe_b64encode(opportunity.bytes).decode().rstrip("=")))
            self.assertEqual(own["attachments"], [])
            self.assertNotIn("message_reference", own)
            self.assertNotIn("message_reference", peer.post_payloads[0])
            await peer.create(ws, own)
            echo = await chats.get()
            self.assertEqual((echo["event"], echo["message_id"], echo.get("reply_to"), echo["text"]),
                             ("posted", post["message_id"], None, args["text"]))
            self.assertNotIn("is_direct_address", echo)
            self.assertIsNone(db.execute("SELECT 1 FROM proactive_offers WHERE channel_id=?", (active_channel,)).fetchone())
            self.assertEqual(db.execute("SELECT id FROM proactive_offers WHERE channel_id=?", (default_channel,)).fetchall(),
                             [(previous_ids[default_channel],)])
            for _, _, _, next_at in schedules():
                self.assertGreaterEqual(next_at, before + 12 * 3600)
                self.assertLessEqual(next_at, int(time.time()) + 24 * 3600)

        # Move the default route's prior dispatch past 24 hours. Reconnect with
        # ordinary work while the override route's wake acknowledgement is lost.
        set_previous_dispatch(default_channel, 25 * 60)
        schedule(default_channel, int(time.time()) - 1)
        fence = message(30, channel, "back online")
        await peer.create(ws, fence)
        async with broker():
            async with asyncio.timeout(6):
                deliveries = [await chats.get(), await chats.get()]
            self.assertCountEqual([(e["event"], e["channel_id"], e.get("message_id")) for e in deliveries],
                                  [("create", channel, fence["id"]), ("proactive_opportunity", default_channel, None)])
            self.assertEqual((await invoke("post_proactive", **args))["message_id"], post["message_id"])
            self.assertEqual(len(peer.posts), 1)
            self.assertTrue(chats.empty())
            while not peer.latest_checks.empty():
                self.assertIn(peer.latest_checks.get_nowait(), (channel, default_channel))
        return args, post["message_id"]

    async def exercise_contextual(self, process, database, peer, broker, chats, epoch, invoke, vm_files, vm_reads):
        def nonce_of(send_id):
            return urlsafe_b64encode(UUID(send_id).bytes).decode().rstrip("=")

        def next_human(author_id, text, *, mentions=None, reply_parent=None):
            next_id = max([epoch + 700] + [int(key[1]) for key in peer.messages]) + 1
            msg = {
                "id": str(next_id), "channel_id": "8100", "guild_id": "8000", "type": 0,
                "author": {"id": author_id, "username": f"user-{author_id}"}, "content": text,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "mentions": [{"id": peer.bot_id}] if mentions is None else mentions,
            }
            if reply_parent is not None:
                msg.update(
                    type=19,
                    message_reference={"type": 0, "channel_id": "8100", "message_id": reply_parent["id"]},
                    referenced_message=reply_parent,
                )
            return msg

        async def deliver(ws, raw):
            await peer.create(ws, raw)
            envelope = await asyncio.wait_for(chats.get(), 6)
            self.assertEqual(envelope["message_id"], raw["id"])
            return envelope

        async def read_recovery(reply_to):
            page = await invoke("read", channel_id="8100", reply_to=reply_to, limit=2)
            self.assertIn("trigger", page)
            trigger = page["trigger"]
            entries = page["entries"].copy()
            while page["next_cursor"]:
                page = await invoke("read", channel_id="8100", reply_to=reply_to, limit=2, cursor=page["next_cursor"])
                self.assertNotIn("trigger", page)
                entries.extend(page["entries"])
            return trigger, entries

        async def expect_posted(ws, result, expected_text, expected_reply_to, send_id, expected_count):
            self.assertEqual(result["state"], "posted", result)
            self.assertEqual((result["channel_id"], result["text"]), ("8100", expected_text))
            self.assertIn("reply_to", result)
            self.assertEqual(result["reply_to"], expected_reply_to)
            self.assertEqual(len(peer.posts), expected_count)
            own = peer.posts[-1]
            payload = peer.post_payloads[-1]
            self.assertEqual(result["message_id"], own["id"])
            expected_nonce = nonce_of(send_id)
            self.assertEqual((own["nonce"], payload["nonce"]), (expected_nonce, expected_nonce))
            if expected_reply_to is None:
                self.assertEqual(own["type"], 0)
                self.assertNotIn("message_reference", own)
                self.assertNotIn("message_reference", payload)
            else:
                self.assertEqual(own["type"], 19)
                self.assertEqual(own["message_reference"]["message_id"], expected_reply_to)
                self.assertEqual(payload["message_reference"]["message_id"], expected_reply_to)
            echo = await asyncio.wait_for(chats.get(), 6)
            self.assertEqual((echo["event"], echo["message_id"], echo["text"]), ("posted", own["id"], expected_text))
            self.assertIn("reply_to", echo)
            self.assertEqual(echo["reply_to"], expected_reply_to)
            self.assertNotIn("scratchpad", echo)
            await peer.create(ws, own)
            return own, echo

        # Seed a 20-minute-old history-only message that was never admitted live.
        old_ms = int(time.time() * 1000) - 20 * 60 * 1000
        hist_only = {
            "id": str(((old_ms - 1420070400000) << 22) + 700),
            "channel_id": "8100", "guild_id": "8000", "type": 0,
            "author": {"id": "8300", "username": "user-8300"},
            "content": "Old history message.",
            "timestamp": datetime.fromtimestamp(old_ms / 1000, timezone.utc).isoformat(),
            "mentions": [],
        }
        peer.messages["8100", hist_only["id"]] = hist_only

        part1_id = str(UUID(int=710))
        part1_text = "Part 1: 14:00 UTC works once CI finishes."
        restart_lost_id = str(UUID(int=760))
        restart_lost_text = "Lost HTTP across restart."

        async with process() as (ws, _):
            with closing(sqlite3.connect(database, timeout=5, isolation_level=None)) as db:
                async with broker(wait_for_gate=False):
                    history = await invoke("read", channel_id="8100", limit=10)
                    self.assertEqual([m["message_id"] for m in history["messages"]], [hist_only["id"]])

                    other_bot = dict(next_human("8309", "Automated build update.", mentions=[]),
                                     author={"id": "8309", "username": "ci-bot", "bot": True})
                    await deliver(ws, other_bot)
                    secret_msg = next_human("8300", "private-fixture")
                    await peer.create(ws, secret_msg)
                    alice = next_human("8300", "Should we deploy at 14:00 UTC?")
                    await deliver(ws, alice)
                    bob = next_human("8301", "Works for me if CI is green.", mentions=[])
                    await deliver(ws, bob)

                    # Invalid contextual arguments and stale/non-admitted inputs cannot open authority.
                    for idx, bad_args in enumerate([
                        dict(text="missing context"),
                        dict(context_message_ids=[], text="empty context"),
                        dict(reply_to=None, context_message_ids=[alice["id"]], text="null reply_to"),
                        dict(context_message_ids=None, reply_to=alice["id"], text="null context"),
                        dict(context_message_ids=[alice["id"], alice["id"]], text="duplicate IDs"),
                        dict(reply_to=alice["id"], context_message_ids=[bob["id"]], text="reply outside context"),
                        dict(context_message_ids=[str(epoch + 100 + i) for i in range(51)], text="over 50 IDs"),
                    ], start=7001):
                        self.assertEqual(
                            await invoke("send", channel_id="8100", send_id=str(UUID(int=idx)), **bad_args),
                            {"state": "refused", "reason": "invalid"},
                        )
                    for idx, bad_ctx in enumerate([
                        [hist_only["id"]],
                        [alice["id"], hist_only["id"]],
                        [other_bot["id"]],
                        [secret_msg["id"]],
                    ], start=7020):
                        self.assertEqual(
                            await invoke("send", channel_id="8100", context_message_ids=bad_ctx,
                                         send_id=str(UUID(int=idx)), text="unadmitted source"),
                            {"state": "refused", "reason": "unavailable"},
                        )
                    self.assertEqual(len(peer.posts), 0)

                    # Write 1: Part 1 — 2-person room synthesis with unsorted context IDs and no reply_to.
                    res1 = await invoke("send", channel_id="8100", context_message_ids=[bob["id"], alice["id"]],
                                        send_id=part1_id, text=part1_text)
                    own1, _ = await expect_posted(ws, res1, part1_text, None, part1_id, 1)
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[own1["id"]],
                                     send_id=str(UUID(int=711)), text="citing own post"),
                        {"state": "refused", "reason": "unavailable"},
                    )
                    self.assertEqual(len(peer.posts), 1)

                    # Write 2: Part 2 follow-up before any new human turn (fresh UUID, same context).
                    part2_id = str(UUID(int=712))
                    part2_text = "Part 2: I will watch the build queue."
                    res2 = await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                        send_id=part2_id, text=part2_text)
                    own2, _ = await expect_posted(ws, res2, part2_text, None, part2_id, 2)
                    self.assertNotEqual(own2["id"], own1["id"])

                    # Write 3: Native Discord reply with a multi-message context set.
                    ref_id = str(UUID(int=713))
                    ref_text = "Noted on CI status."
                    res3 = await invoke("send", channel_id="8100", reply_to=bob["id"],
                                        context_message_ids=[bob["id"], alice["id"]], send_id=ref_id, text=ref_text)
                    own3, _ = await expect_posted(ws, res3, ref_text, bob["id"], ref_id, 3)

                    # Set-normalized retry and conflict detection.
                    replay1 = await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                           send_id=part1_id, text=part1_text)
                    self.assertEqual((replay1["state"], replay1["message_id"], replay1["text"]),
                                     ("posted", own1["id"], part1_text))
                    self.assertIn("reply_to", replay1)
                    self.assertIsNone(replay1["reply_to"])
                    replay3 = await invoke("send", channel_id="8100", reply_to=bob["id"],
                                           context_message_ids=[alice["id"], bob["id"]], send_id=ref_id, text=ref_text)
                    self.assertEqual((replay3["state"], replay3["message_id"], replay3["reply_to"]),
                                     ("posted", own3["id"], bob["id"]))
                    for conflict in [
                        dict(channel_id="8100", reply_to=alice["id"], context_message_ids=[alice["id"], bob["id"]],
                             send_id=part1_id, text=part1_text),
                        dict(channel_id="8100", context_message_ids=[alice["id"]], send_id=part1_id, text=part1_text),
                        dict(channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                             send_id=part1_id, text="different wording"),
                        dict(channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                             send_id=ref_id, text=ref_text),
                    ]:
                        self.assertEqual(await invoke("send", **conflict), {"state": "refused", "reason": "invalid"})
                    self.assertEqual(len(peer.posts), 3)

                    # Writes 4 & 5: Direct singleton keeps legacy digest whether context_message_ids is omitted or explicit.
                    single_id = str(UUID(int=714))
                    single_text = "Direct answer to Alice."
                    res4 = await invoke("send", channel_id="8100", reply_to=alice["id"],
                                        send_id=single_id, text=single_text)
                    own4, _ = await expect_posted(ws, res4, single_text, alice["id"], single_id, 4)
                    replay4 = await invoke("send", channel_id="8100", reply_to=alice["id"],
                                           context_message_ids=[alice["id"]], send_id=single_id, text=single_text)
                    self.assertEqual((replay4["state"], replay4["message_id"], replay4["reply_to"]),
                                     ("posted", own4["id"], alice["id"]))
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[alice["id"]],
                                     send_id=single_id, text=single_text),
                        {"state": "refused", "reason": "invalid"},
                    )
                    single2_id = str(UUID(int=715))
                    single2_text = "Direct answer to Bob."
                    res5 = await invoke("send", channel_id="8100", reply_to=bob["id"],
                                        context_message_ids=[bob["id"]], send_id=single2_id, text=single2_text)
                    own5, _ = await expect_posted(ws, res5, single2_text, bob["id"], single2_id, 5)
                    replay5 = await invoke("send", channel_id="8100", reply_to=bob["id"],
                                           send_id=single2_id, text=single2_text)
                    self.assertEqual((replay5["state"], replay5["message_id"], replay5["reply_to"]),
                                     ("posted", own5["id"], bob["id"]))
                    self.assertEqual(len(peer.posts), 5)

                    # Write 6: Lost HTTP receipt on room post -> unknown -> exact nonce Gateway recovery -> read via both sources.
                    lost_id = str(UUID(int=716))
                    lost_text = "Lost HTTP room post."
                    peer.lose_post_response = True
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[bob["id"], alice["id"]],
                                     send_id=lost_id, text=lost_text),
                        {"state": "unknown"},
                    )
                    self.assertEqual(len(peer.posts), 6)
                    own6 = peer.posts[-1]
                    self.assertEqual((own6["type"], own6["nonce"]), (0, nonce_of(lost_id)))
                    self.assertNotIn("message_reference", own6)
                    self.assertNotIn("message_reference", peer.post_payloads[-1])
                    self.assertTrue(chats.empty())
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                     send_id=lost_id, text=lost_text),
                        {"state": "unknown"},
                    )
                    self.assertEqual(len(peer.posts), 6)
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=alice["id"], send_id=lost_id,
                                     note_id=str(UUID(int=7160)), action="add", kind="note", text="before confirm"),
                        {"state": "refused", "reason": "unavailable"},
                    )
                    for cited in (alice["id"], bob["id"]):
                        _, unknown_rows = await read_recovery(cited)
                        self.assertTrue(any(r.get("send_id") == lost_id and r["state"] == "unknown" for r in unknown_rows),
                                        unknown_rows)
                    await peer.create(ws, own6)
                    echo6 = await asyncio.wait_for(chats.get(), 6)
                    self.assertEqual((echo6["event"], echo6["message_id"], echo6["text"]),
                                     ("posted", own6["id"], lost_text))
                    self.assertIn("reply_to", echo6)
                    self.assertIsNone(echo6["reply_to"])
                    settled6 = await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                            send_id=lost_id, text=lost_text)
                    self.assertEqual((settled6["state"], settled6["message_id"], settled6["text"]),
                                     ("posted", own6["id"], lost_text))
                    self.assertIn("reply_to", settled6)
                    self.assertIsNone(settled6["reply_to"])
                    self.assertEqual(len(peer.posts), 6)

                    alice_trigger, alice_entries = await read_recovery(alice["id"])
                    bob_trigger, bob_entries = await read_recovery(bob["id"])
                    self.assertEqual((alice_trigger["state"], alice_trigger["message_id"]), ("active", alice["id"]))
                    self.assertEqual((bob_trigger["state"], bob_trigger["message_id"]), ("active", bob["id"]))
                    alice_by_send = {row["send_id"]: row for row in alice_entries if "send_id" in row}
                    bob_by_send = {row["send_id"]: row for row in bob_entries if "send_id" in row}
                    for sid, expected_mid, expected_parent in [
                        (part1_id, own1["id"], None),
                        (part2_id, own2["id"], None),
                        (ref_id, own3["id"], bob["id"]),
                        (lost_id, own6["id"], None),
                    ]:
                        for table in (alice_by_send, bob_by_send):
                            self.assertIn(sid, table)
                            row = table[sid]
                            self.assertEqual((row["state"], row["message_id"]), ("posted", expected_mid))
                            self.assertIn("reply_to", row)
                            self.assertEqual(row["reply_to"], expected_parent)
                    self.assertEqual(alice_by_send[single_id]["message_id"], own4["id"])
                    self.assertNotIn(single2_id, alice_by_send)
                    self.assertEqual(bob_by_send[single2_id]["message_id"], own5["id"])
                    self.assertNotIn(single_id, bob_by_send)

                    # Writes 7 & 8: Contextual outbox image scoping (newest context ID for room, reply_to for referenced).
                    picture = test_png()
                    bad_room_path = f"workspace/amused-discord/outbox/8100/{alice['id']}/wrong.png"
                    vm_files[bad_room_path] = picture
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[bob["id"], alice["id"]],
                                     send_id=str(UUID(int=717)), source={"vm_path": bad_room_path}),
                        {"state": "refused", "reason": "invalid"},
                    )
                    self.assertEqual(vm_reads.count(bad_room_path), 0)
                    room_img_path = f"workspace/amused-discord/outbox/8100/{bob['id']}/room.png"
                    vm_files[room_img_path] = picture
                    room_img_id = str(UUID(int=718))
                    res7 = await invoke("send", channel_id="8100", context_message_ids=[bob["id"], alice["id"]],
                                        send_id=room_img_id, text="Room chart", source={"vm_path": room_img_path})
                    own7, echo7 = await expect_posted(ws, res7, "Room chart", None, room_img_id, 7)
                    self.assertEqual((res7["attachments"][0]["id"], echo7["attachments"][0]["id"]), ("8602", "8602"))
                    self.assertEqual(peer.uploads[-1], picture)
                    self.assertEqual(vm_reads.count(room_img_path), 1)
                    del vm_files[room_img_path]
                    replay7 = await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                           send_id=room_img_id, text="Room chart", source={"vm_path": room_img_path})
                    self.assertEqual((replay7["state"], replay7["message_id"]), ("posted", own7["id"]))
                    self.assertEqual(vm_reads.count(room_img_path), 1)
                    _, img_rows = await read_recovery(alice["id"])
                    self.assertTrue(
                        any(r.get("send_id") == room_img_id and r.get("attachment_sha256") == sha256(picture).hexdigest()
                            for r in img_rows),
                        img_rows,
                    )
                    bad_ref_path = f"workspace/amused-discord/outbox/8100/{bob['id']}/wrong-ref.png"
                    vm_files[bad_ref_path] = picture
                    self.assertEqual(
                        await invoke("send", channel_id="8100", reply_to=alice["id"],
                                     context_message_ids=[alice["id"], bob["id"]],
                                     send_id=str(UUID(int=7180)), source={"vm_path": bad_ref_path}),
                        {"state": "refused", "reason": "invalid"},
                    )
                    self.assertEqual(vm_reads.count(bad_ref_path), 0)
                    ref_img_path = f"workspace/amused-discord/outbox/8100/{alice['id']}/ref.png"
                    vm_files[ref_img_path] = picture
                    ref_img_id = str(UUID(int=719))
                    res8 = await invoke("send", channel_id="8100", reply_to=alice["id"],
                                        context_message_ids=[alice["id"], bob["id"]],
                                        send_id=ref_img_id, source={"vm_path": ref_img_path})
                    own8, echo8 = await expect_posted(ws, res8, "", alice["id"], ref_img_id, 8)
                    self.assertEqual((len(peer.uploads), echo8["attachments"][0]["id"]), (2, "8602"))
                    self.assertEqual(vm_reads.count(ref_img_path), 1)

                    # Scratchpad notes grounded in any explicitly cited human source of confirmed room post part1_id.
                    note_alice_id = str(UUID(int=721))
                    note_bob_id = str(UUID(int=722))
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=alice["id"], send_id=part1_id,
                                     note_id=note_alice_id, action="add", kind="decision",
                                     text="Deploy at 14:00 UTC once CI is green."),
                        {"state": "added", "note_id": note_alice_id},
                    )
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=bob["id"], send_id=part1_id,
                                     note_id=note_bob_id, action="add", kind="note",
                                     text="Watching CI before deploy.", person_id="8301"),
                        {"state": "added", "note_id": note_bob_id},
                    )
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=alice["id"], send_id=part1_id,
                                     note_id=str(UUID(int=723)), action="add", kind="note",
                                     text="Wrong author for alice", person_id="8301"),
                        {"state": "refused", "reason": "forbidden"},
                    )
                    peer.bot_id = "43"
                    try:
                        self.assertEqual(
                            await invoke("scratchpad", channel_id="8100", reply_to=alice["id"], send_id=part1_id,
                                         note_id=str(UUID(int=724)), action="add", kind="note",
                                         text="Wrong bot identity"),
                            {"state": "refused", "reason": "forbidden"},
                        )
                    finally:
                        peer.bot_id = "42"

                    # Write 9: Unrelated chatter passes without staling [alice, bob] and cannot borrow part1_id for notes.
                    charlie = next_human("8302", "Unrelated chatter in the room.", mentions=[])
                    charlie_env = await deliver(ws, charlie)
                    self.assertEqual([n["note_id"] for n in charlie_env["scratchpad"]], [note_alice_id])
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=charlie["id"], send_id=part1_id,
                                     note_id=str(UUID(int=725)), action="add", kind="note", text="Uncited source"),
                        {"state": "refused", "reason": "unavailable"},
                    )
                    pass_id = str(UUID(int=726))
                    pass_text = "Unrelated chatter did not stale us."
                    res9 = await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                        send_id=pass_id, text=pass_text)
                    await expect_posted(ws, res9, pass_text, None, pass_id, 9)

                    # Stale on an unconsidered material new human message, then resubmission.
                    bob2 = next_human("8301", "Actually wait, move deploy to 14:15 UTC.", mentions=[])
                    bob2_env = await deliver(ws, bob2)
                    self.assertEqual({n["note_id"] for n in bob2_env["scratchpad"]}, {note_alice_id, note_bob_id})
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob["id"]],
                                     send_id=str(UUID(int=731)), text="Still aiming for 14:00 UTC."),
                        {"state": "refused", "reason": "stale", "message_ids": [bob2["id"]]},
                    )
                    self.assertEqual(len(peer.posts), 9)

                    # Write 10: Resubmit with fresh UUID citing [bob2, alice, bob].
                    resub1_id = str(UUID(int=732))
                    resub1_text = "Updated: aiming for 14:15 UTC."
                    res10 = await invoke("send", channel_id="8100",
                                         context_message_ids=[bob2["id"], alice["id"], bob["id"]],
                                         send_id=resub1_id, text=resub1_text)
                    own10, _ = await expect_posted(ws, res10, resub1_text, None, resub1_id, 10)
                    _, bob2_rows = await read_recovery(bob2["id"])
                    self.assertTrue(any(r.get("send_id") == resub1_id and r.get("message_id") == own10["id"]
                                        for r in bob2_rows), bob2_rows)

                    # A third party replying directly to a cited source also stales until cited.
                    charlie_reply = next_human("8302", "Wait, I also have a blocker.", mentions=[], reply_parent=alice)
                    await deliver(ws, charlie_reply)
                    self.assertEqual(
                        await invoke("send", channel_id="8100",
                                     context_message_ids=[alice["id"], bob["id"], bob2["id"]],
                                     send_id=str(UUID(int=736)), text="Ignoring Charlie."),
                        {"state": "refused", "reason": "stale", "message_ids": [charlie_reply["id"]]},
                    )
                    self.assertEqual(len(peer.posts), 10)

                    # Write 11: Resubmit citing the third-party reply too.
                    resub2_id = str(UUID(int=737))
                    resub2_text = "Pausing for Charlie's blocker too."
                    res11 = await invoke("send", channel_id="8100",
                                         context_message_ids=[charlie_reply["id"], bob2["id"], bob["id"], alice["id"]],
                                         send_id=resub2_id, text=resub2_text)
                    await expect_posted(ws, res11, resub2_text, None, resub2_id, 11)

                    # Every cited source is live-checked before dispatch and before scratchpad writes.
                    peer.messages["8100", alice["id"]] = dict(
                        alice, content="Changed deploy time", edited_timestamp=datetime.now(timezone.utc).isoformat()
                    )
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[alice["id"], bob2["id"]],
                                     send_id=str(UUID(int=740)), text="using edited alice"),
                        {"state": "refused", "reason": "stale"},
                    )
                    self.assertEqual(
                        await invoke("scratchpad", channel_id="8100", reply_to=alice["id"], send_id=part1_id,
                                     note_id=str(UUID(int=741)), action="add", kind="note", text="after alice edited"),
                        {"state": "refused", "reason": "stale"},
                    )
                    del peer.messages["8100", bob["id"]]
                    self.assertEqual(
                        await invoke("send", channel_id="8100", context_message_ids=[bob["id"], bob2["id"]],
                                     send_id=str(UUID(int=742)), text="using deleted bob"),
                        {"state": "refused", "reason": "deleted"},
                    )
                    self.assertEqual(len(peer.posts), 11)

                    # Write 12: A prior genuine own post does not extend the 15-minute window.
                    dave = next_human("8303", "Quick check before expiry.", mentions=[])
                    await deliver(ws, dave)
                    dave_p1_id = str(UUID(int=751))
                    dave_p1_text = "Part 1 to Dave."
                    res12 = await invoke("send", channel_id="8100", context_message_ids=[dave["id"]],
                                         send_id=dave_p1_id, text=dave_p1_text)
                    await expect_posted(ws, res12, dave_p1_text, None, dave_p1_id, 12)
                    self.assertEqual(
                        db.execute("UPDATE envelopes SET expires_at=? WHERE channel_id='8100' AND message_id=? "
                                   "AND event='create'", (int(time.time()) - 1, dave["id"])).rowcount,
                        1,
                    )
                    for idx, expired_ctx in enumerate(([dave["id"]], [dave["id"], bob2["id"]]), start=752):
                        self.assertEqual(
                            await invoke("send", channel_id="8100", context_message_ids=expired_ctx,
                                         send_id=str(UUID(int=idx)), text="Part 2 after expiry."),
                            {"state": "refused", "reason": "expired"},
                        )
                    self.assertEqual(len(peer.posts), 12)

                    # Write 13: Uncertain contextual room post survives restart and reconciles by exact nonce.
                    peer.lose_post_response = True
                    self.assertEqual(
                        await invoke("send", channel_id="8100",
                                     context_message_ids=[bob2["id"], charlie_reply["id"]],
                                     send_id=restart_lost_id, text=restart_lost_text),
                        {"state": "unknown"},
                    )
                    self.assertEqual(len(peer.posts), 13)
                    own13 = peer.posts[-1]
                    self.assertEqual((own13["type"], own13["nonce"]), (0, nonce_of(restart_lost_id)))
                    self.assertNotIn("message_reference", own13)
                    self.assertNotIn("message_reference", peer.post_payloads[-1])
                    self.assertEqual(db.execute("SELECT count(*) FROM proactive_offers").fetchone(), (0,))
                    self.assertTrue(chats.empty())

        # Restart and verify uncertain contextual recovery, set-normalized replay, and multi-source read lookup.
        async with process() as (ws, _):
            async with broker(wait_for_gate=False):
                self.assertEqual(
                    await invoke("send", channel_id="8100",
                                 context_message_ids=[charlie_reply["id"], bob2["id"]],
                                 send_id=restart_lost_id, text=restart_lost_text),
                    {"state": "unknown"},
                )
                self.assertEqual(len(peer.posts), 13)
                await peer.create(ws, own13)
                echo13 = await asyncio.wait_for(chats.get(), 6)
                self.assertEqual((echo13["event"], echo13["message_id"], echo13["text"]),
                                 ("posted", own13["id"], restart_lost_text))
                self.assertIn("reply_to", echo13)
                self.assertIsNone(echo13["reply_to"])
                settled13 = await invoke("send", channel_id="8100",
                                         context_message_ids=[charlie_reply["id"], bob2["id"]],
                                         send_id=restart_lost_id, text=restart_lost_text)
                self.assertEqual((settled13["state"], settled13["message_id"], settled13["text"]),
                                 ("posted", own13["id"], restart_lost_text))
                self.assertIn("reply_to", settled13)
                self.assertIsNone(settled13["reply_to"])
                replayed1 = await invoke("send", channel_id="8100",
                                         context_message_ids=[alice["id"], bob["id"]],
                                         send_id=part1_id, text=part1_text)
                self.assertEqual((replayed1["state"], replayed1["message_id"]), ("posted", own1["id"]))
                self.assertEqual(len(peer.posts), 13)
                self.assertEqual(len({post["id"] for post in peer.posts}), 13)
                self.assertEqual(len({post["nonce"] for post in peer.posts}), 13)
                for cited in (bob2["id"], charlie_reply["id"]):
                    _, rows = await read_recovery(cited)
                    match = [r for r in rows if r.get("send_id") == restart_lost_id]
                    self.assertEqual(len(match), 1, rows)
                    self.assertEqual((match[0]["state"], match[0]["message_id"]), ("posted", own13["id"]))
                    self.assertIn("reply_to", match[0])
                    self.assertIsNone(match[0]["reply_to"])
                self.assertTrue(chats.empty())

                # A new speaker replies to Muse's room post after the provider restarts.
                question = next_human("8304", "Does that include the docs?", reply_parent=own13)
                await deliver(ws, question)
                context = [bob2["id"], charlie_reply["id"]]
                stale = await invoke("send", channel_id="8100", context_message_ids=context,
                                     send_id=str(UUID(int=770)), text="That covers it.")
                self.assertEqual(stale, {"state": "refused", "reason": "stale", "message_ids": [question["id"]]})
                self.assertEqual(len(peer.posts), 13)
                answer_id = str(UUID(int=771))
                answer = await invoke("send", channel_id="8100", context_message_ids=[*context, question["id"]],
                                      send_id=answer_id, text="Yes, the docs are included.")
                await expect_posted(ws, answer, "Yes, the docs are included.", None, answer_id, 14)


if __name__ == "__main__":
    unittest.main()
