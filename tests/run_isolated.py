"""在临时副本中验收，避免读取开发目录里的运行数据。"""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def run():
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="csm-test-") as temp:
        base = Path(temp)
        work = base / "src"
        home = base / "home"
        home.mkdir()
        paths = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "app", "tests", "icon", "main.py", "mitmdump_entry.py"],
            cwd=root,
        ).decode("utf-8").split("\0")
        for name in filter(None, paths):
            dest = work / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / name, dest)
        env = {k: v for k, v in os.environ.items() if k.upper() in {
            "PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "LANG", "LC_ALL",
            "TCL_LIBRARY", "TK_LIBRARY", "CONDA_PREFIX", "SYSTEMDRIVE",
            "PROGRAMFILES", "PROGRAMFILES(X86)", "PROGRAMW6432",
        }}
        if os.environ.get("CSM_TEST_CHROMIUM"):
            env["CSM_TEST_CHROMIUM"] = os.environ["CSM_TEST_CHROMIUM"]
        elif sys.platform == "win32" and os.environ.get("LOCALAPPDATA"):
            # 切换到临时用户目录前定位测试浏览器，不读取个人浏览器配置。
            cache_dir = Path(os.environ["LOCALAPPDATA"]) / "ms-playwright"
            shells = cache_dir.glob("chromium_headless_shell-*/**/chrome-headless-shell.exe")
            latest = max((p for p in shells if p.is_file()), key=lambda p: p.stat().st_mtime, default=None)
            if latest:
                env["CSM_TEST_CHROMIUM"] = str(latest)
        if sys.platform == "darwin" and os.environ.get("CSM_TEST_CODEX"):
            env["CSM_TEST_CODEX"] = os.environ["CSM_TEST_CODEX"]
            if os.environ.get("CSM_TEST_MANAGER"):
                env["CSM_TEST_MANAGER"] = os.environ["CSM_TEST_MANAGER"]
        cache = root / "app/services/tokenizer_cache"
        for resource in cache.glob("????????????????????????????????????????"):
            if resource.is_file() and all(c in "0123456789abcdef" for c in resource.name):
                target = work / resource.relative_to(root)
                target.parent.mkdir(exist_ok=True)
                shutil.copyfile(resource, target)
        env.update(HOME=str(home), USERPROFILE=str(home), APPDATA=str(home), LOCALAPPDATA=str(home),
                   TMP=temp, TEMP=temp, TMPDIR=temp, CODEX_HOME=str(home / ".codex"),
                   CODEX_SESSION_DATA_DIR=str(work), PYTHONUTF8="1", PYTHONNOUSERSITE="1",
                   CODEX_TOKEN_LEDGER_PATH=str(base / "ledger.sqlite3"), NO_PROXY="*")
        args = [sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v", *sys.argv[1:]]
        if not os.environ.get("GITHUB_ACTIONS"):
            return subprocess.call(args, cwd=work, env=env)
        result = subprocess.run(args, cwd=work, env=env, stderr=subprocess.PIPE, encoding="utf8", errors="replace")
        print(result.stderr, file=sys.stderr)
        if result.returncode:
            for line in result.stderr.splitlines():
                line = line.lstrip(" +|")
                if line.startswith(("FAIL:", "ERROR:", "AssertionError:", "ModuleNotFoundError:",
                                    "RuntimeError:", "FileNotFoundError:", "TimeoutError:", "ImportError:",
                                    "TypeError:", "AttributeError:", "_tkinter.TclError:", "OSError:",
                                    "PermissionError:", "ConnectionError:", "AccessDenied:", "KeyError:")):
                    print("::error::" + line[:400].replace("%", "%25"))
        return result.returncode


if __name__ == "__main__":
    sys.exit(run())
