from __future__ import annotations

import sys
import os
from pathlib import Path


def app_root() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[2]


def data_root() -> Path:
    """Return the writable application data directory.

    Windows keeps the existing portable layout. macOS stores mutable data in
    Application Support so a bundled .app does not need write access to its
    resources. CODEX_SESSION_DATA_DIR is reserved for isolated tests.
    """
    override = os.environ.get("CODEX_SESSION_DATA_DIR")
    if override:
        return Path(override).expanduser().resolve()
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "CodexSeesionManager"
    return app_root()
