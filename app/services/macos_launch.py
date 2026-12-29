"""macOS 应用发现与终端启动。"""
from pathlib import Path
import os
import plistlib
import shlex
import shutil
import subprocess
import textwrap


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


def create_cli_proxy_wrapper(directory: Path, cli: Path, socket_path: Path) -> Path:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    wrapper = directory / "codex-shared-proxy"
    wrapper.write_text(textwrap.dedent(f"""+        #!/bin/sh
        exec {shlex.quote(str(cli))} app-server proxy --sock {shlex.quote(str(socket_path))}
        """), encoding="utf8")
    wrapper.chmod(0o700)
    return wrapper
