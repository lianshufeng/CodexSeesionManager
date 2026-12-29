"""macOS 应用发现与终端启动。"""
from pathlib import Path
import os
import plistlib
import shlex
import shutil
import subprocess


def installations():
    for directory in (Path("/Applications"), Path.home() / "Applications"):
        for name in ("Codex", "ChatGPT", "Visual Studio Code"):
            bundle = directory / f"{name}.app"
            try:
                with (bundle / "Contents/Info.plist").open("rb") as stream:
                    info = plistlib.load(stream)
                program = Path(info["CFBundleExecutable"])
                if len(program.parts) != 1 or program.is_absolute():
                    continue
                binary = bundle / "Contents/MacOS" / program
                if binary.is_file() and os.access(binary, os.X_OK):
                    yield name, binary, bundle, str(info.get("CFBundleShortVersionString", ""))
            except (OSError, KeyError, ValueError, TypeError, plistlib.InvalidFileException):
                continue
    for path in (shutil.which("codex"), "/opt/homebrew/bin/codex", "/usr/local/bin/codex",
                 Path.home() / ".local/bin/codex"):
        if path and Path(path).is_file() and os.access(path, os.X_OK):
            yield "Codex CLI", Path(path), Path(path), ""
            break


def launch_terminal(binary, env, keys):
    args = ["/usr/bin/env"]
    for key in keys:
        if key not in env:
            args.extend(["-u", key])
    args.extend(f"{key}={env[key]}" for key in keys if key in env)
    args.append(str(binary))
    subprocess.run(["/usr/bin/osascript", "-e", "on run argv", "-e",
                    'tell application "Terminal" to do script (item 1 of argv)',
                    "-e", "end run", shlex.join(args)], check=True, timeout=15)


def bundled_cli(bundle: Path) -> Path | None:
    for relative in ("Contents/Resources/codex", "Contents/Resources/bin/codex",
                     "Contents/MacOS/codex"):
        candidate = bundle / relative
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return None


def bootstrap_shared_server(bundle: Path, *, home: Path) -> tuple[bool, str]:
    cli = bundled_cli(bundle)
    if cli is None:
        return False, "官方桌面包未包含可启动的 Codex CLI，无法启用共享服务"
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    result = subprocess.run(
        [str(cli), "app-server", "daemon", "bootstrap", "--remote-control"],
        cwd=str(home), env={**os.environ, "CODEX_HOME": str(home)},
        capture_output=True, text=True, encoding="utf8", errors="replace", timeout=30,
    )
    if result.returncode:
        return False, (result.stderr or result.stdout or "App Server 共享启动失败")[-1000:]
    return True, result.stdout.strip()[-1000:]
