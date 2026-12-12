"""Run the provider against the real AMuseD broker and loopback Discord and Muse peers."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from amused.broker import serve_local
from amused.host import Host
from amused.operator_api import OperatorAPI
from amused.transfers import Transfers
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {"discord.list_channels", "discord.read", "discord.react"}
SESSIONS = {
    "8100": "502975d7-ae79-4320-b154-5af11414b775",
    "8101": "397b44dc-8994-4bb1-83c6-e090e25dea13",
}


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
        self.messages = {}
        self.before_fetch = {}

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
        self.seq += 1
        await ws.send(json.dumps({"op": 0, "s": self.seq, "t": kind, "d": msg}))

    async def create(self, ws, msg):
        await self.dispatch(ws, "MESSAGE_CREATE", msg)

    async def rest(self, reader, writer):
        headers = (await reader.readuntil(b"\r\n\r\n")).decode()
        method, path, _ = headers.split("\r\n", 1)[0].split()
        status, body = 200, {}
        if method != "GET" or "authorization: bot offline.fixture" not in headers.lower():
            status = 401
        elif path == "/applications/@me":
            body = {"bot": {"id": "42"}, "flags": 1 << 19}
        elif path.split("/")[:2] == ["", "channels"] and path.split("/")[2] in SESSIONS:
            channel = path.split("/")[2]
            if path == f"/channels/{channel}":
                body = {"id": channel, "guild_id": "8000", "type": 0}
            elif path == f"/channels/{channel}/permissions/member/42":
                if channel in self.revoked:
                    self.denied.set()
                body = {"permissions": str(0 if channel in self.revoked else (1 << 10 | 1 << 16))}
            elif path.startswith(f"/channels/{channel}/messages/"):
                key = (channel, path.split("/")[-1])
                if hook := self.before_fetch.pop(key, None):
                    hook()
                body = self.messages.get(key, {})
                status = 200 if body else 404
            else:
                status = 404
        else:
            status = 404
        data = json.dumps(body).encode()
        writer.write(f"HTTP/1.1 {status} test\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode() + data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_install_route_deliver_and_recover(self):
        binary = await asyncio.to_thread(test_binary)
        peer = DiscordPeer()
        rest = await asyncio.start_server(peer.rest, "127.0.0.1", 0)
        async with rest, serve(peer.websocket, "127.0.0.1", 0) as gateway, asyncio.timeout(65):
            with tempfile.TemporaryDirectory() as tmp:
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
            async def send_chat(self, text, session_id, **kwargs):
                header, raw = text.split("\n", 1)
                assert header == "Discord event. Use the amused-discord skill."
                msg = json.loads(raw)
                assert session_id == SESSIONS[msg["channel_id"]]
                await chats.put(msg)
                if msg.get("text") == "interrupted send":
                    await held_ack.wait()
                # Muse receives the message but returns an invalid acknowledgement.
                response = {} if msg.get("text") == "lost receipt" else {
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
        with patch.object(api, "session", return_value=Muse()), patch.object(Transfers, "_vm_upload", vm_upload):
            async with process() as (ws, _):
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
            interrupted = message(7, "8100", "interrupted send")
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
                    fence = message(18, "8100", "after edit replay")
                    await peer.create(ws, fence)
                    self.assertEqual((await chats.get())["message_id"], fence["id"])
                    self.assertTrue(chats.empty())


if __name__ == "__main__":
    unittest.main()
