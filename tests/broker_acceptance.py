"""Exercise the built provider through a private AMuseD broker. No pairing or Discord token needed."""

import asyncio
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from amused.broker import serve_local
from amused.host import Host
from amused.operator_api import OperatorAPI
from amused.transfers import Transfers


ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {"discord.list_channels", "discord.read", "discord.react"}
SKILL = ROOT / "skills/amused-discord/SKILL.md"


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_install_publish_invoke_and_reconnect(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            socket = root / "control.sock"
            config = root / "config.toml"
            config.write_text(
                'bot_token = "offline.fixture"\n'
                'owner_user_id = "8300"\n'
                'muse_skills_dir = "workspace/custom-skills"\n'
                '[guilds."8000".channels]\n'
                '"8100" = "502975d7-ae79-4320-b154-5af11414b775"\n'
            )
            host = Host(root)
            api = OperatorAPI(host)
            uploads = asyncio.Queue()

            # The real broker validates the operation and transfers bytes over the SDK's pipe.
            # Replace only the paired VM that would otherwise receive the file.
            async def vm_upload(transfer, record, path, overwrite):
                data, count = await transfer._stage(record)
                receipt = asyncio.Event()
                await uploads.put((path, overwrite, data, receipt))
                await receipt.wait()
                return {"vm_path": path}, count

            binary = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug/amused-discord"
            proc = await asyncio.create_subprocess_exec(
                binary, "--config", config, "--socket", socket,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
            )
            try:
                with patch.object(api, "session", return_value=object()), patch.object(
                    Transfers, "_vm_upload", vm_upload
                ):
                    for _ in range(2):
                        async with asyncio.timeout(15), serve_local(
                            socket, host.status, api=api, operator_uid=os.getuid(),
                            provider_grants={os.getuid(): {"discord"}},
                        ):
                            path, overwrite, data, receipt = await uploads.get()
                            self.assertEqual(path, "workspace/custom-skills/amused-discord/SKILL.md")
                            self.assertTrue(overwrite)
                            self.assertEqual(data, SKILL.read_bytes())
                            self.assertFalse(host.providers.commands())
                            receipt.set()
                            while set(host.providers.commands()) != COMMANDS:
                                await asyncio.sleep(0.01)
                            for command, args in [
                                ("discord.read", {"channel_id": "9100"}),
                                ("discord.react", {"channel_id": "9100", "message_id": "8200", "emoji": "👍"}),
                            ]:
                                result = await host.providers.invoke(
                                    command, args, time.monotonic() + 2, host.providers.commands()
                                )
                                self.assertTrue(result["ok"], result)
                                self.assertEqual(result["payload"]["state"], "refused")
                proc.terminate()
                _, stderr = await asyncio.wait_for(proc.communicate(), 3)
                self.assertEqual(proc.returncode, 0, stderr.decode())
                self.assertNotIn(b"offline.fixture", stderr)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()


if __name__ == "__main__":
    unittest.main()
