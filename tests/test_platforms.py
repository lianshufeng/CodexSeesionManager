import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from app.utils.path_utils import app_root, data_root
from app.utils.single_instance import SingleInstance
from app.services.app_config_service import AppConfig, AppConfigService


class PlatformTests(unittest.TestCase):
    def test_exact_archive(self):
        from app.services.platform_update import select_asset
        assets = [{"name": f"CodexSeesionManager-1.2.3-{target}.zip",
                   "browser_download_url": "https://example.invalid/test",
                   "digest": "sha256:" + "a" * 64}
                  for target in ("windows-x64", "macos-arm64", "macos-x64")]
        payload = {"tag_name": "1.2.3", "assets": assets}
        for index, (system, cpu) in enumerate([("win32", "AMD64"), ("darwin", "arm64"),
                                               ("darwin", "x86_64"), ("darwin", "unknown")]):
            with patch.object(sys, "platform", system), patch("platform.machine", return_value=cpu):
                self.assertIs(select_asset(payload), assets[index] if index < 3 else None)
                self.assertIsNone(select_asset(dict(payload, tag_name="2.0.0")))
                self.assertIsNone(select_asset(dict(payload, assets=[dict(a, digest=None) for a in assets])))

    def test_layout(self):
        with patch.dict(os.environ, CODEX_SESSION_DATA_DIR=""):
            with patch.object(sys, "platform", "win32"):
                self.assertEqual(data_root(), app_root())
            with patch.object(sys, "platform", "darwin"):
                self.assertEqual(data_root(), Path.home() / "Library/Application Support/CodexSeesionManager")

    def test_portable_config(self):
        with tempfile.TemporaryDirectory(prefix="中文 路径") as temp, patch.dict(
                os.environ, CODEX_SESSION_DATA_DIR=temp):
            store = AppConfigService()
            self.assertEqual(store.config_path.parent, Path(temp).resolve())
            store.save(AppConfig(port=12345))
            self.assertEqual(store.load().port, 12345)

    def test_instance(self):
        with tempfile.TemporaryDirectory() as temp:
            first, second = SingleInstance(Path(temp)), SingleInstance(Path(temp))
            try:
                self.assertTrue(first.acquire())
                self.assertFalse(second.acquire())
            finally:
                second.close()
                first.close()
            try:
                self.assertTrue(second.acquire())
            finally:
                second.close()
