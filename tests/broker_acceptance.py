"""Run the provider against the real AMuseD broker and loopback Discord and Muse peers."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit, parse_qs
from uuid import UUID
from base64 import urlsafe_b64encode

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
        self.posts = []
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
        fields = dict(line.lower().split(": ", 1) for line in headers.split("\r\n")[1:] if ": " in line)
        length = int(fields.get("content-length", 0))
        payload = json.loads(await reader.readexactly(length)) if length else {}
        status, body = 200, {}
        if "authorization: bot offline.fixture" not in headers.lower():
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
                body = {"permissions": str(0 if channel in self.revoked else (1 << 10 | 1 << 11 | 1 << 16))}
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
                body = dict(parent, id=msg_id, author={"id": "42", "bot": True}, content=payload["content"], type=19,
                            nonce=payload["nonce"], message_reference={"channel_id": channel, "message_id": parent["id"]},
                            referenced_message=parent, edited_timestamp=None, mentions=[], attachments=[], embeds=[],
                            timestamp=datetime.now(timezone.utc).isoformat())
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
        data = b"" if status == 204 else json.dumps(body).encode()
        writer.write(f"HTTP/1.1 {status} test\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode() + data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_install_route_deliver_and_recover(self):
        binary = await asyncio.to_thread(test_binary)
        peer = DiscordPeer()
        rest = await asyncio.start_server(peer.rest, "127.0.0.1", 0)
        async with rest, serve(peer.websocket, "127.0.0.1", 0) as gateway, asyncio.timeout(90):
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


if __name__ == "__main__":
    unittest.main()
