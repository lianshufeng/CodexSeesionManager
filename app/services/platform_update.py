from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import os
import tempfile


def select_asset(payload):
    machine = platform.machine().lower()
    arch = {"amd64": "x64", "x86_64": "x64", "arm64": "arm64"}.get(machine)
    system = {"darwin": "macos", "win32": "windows"}.get(sys.platform)
    assets = payload.get("assets")
    tag = str(payload.get("tag_name", ""))
    if not system or not arch or not isinstance(assets, list) or not re.fullmatch(r"v?\d+\.\d+\.\d+", tag):
        return None
    expected = f"CodexSeesionManager-{tag}-{system}-{arch}.zip"
    return next((a for a in assets if isinstance(a, dict) and a.get("name") == expected
                 and a.get("browser_download_url") and re.fullmatch("sha256:[a-f0-9]{64}", str(a.get("digest")))), None)


def verify_mac_archive(archive: Path, stage: Path) -> Path:
    subprocess.run(["/usr/bin/ditto", "-x", "-k", str(archive), str(stage)], check=True)
    new = stage / "CodexSeesionManager.app"
    binary = new / "Contents/MacOS/CodexSeesionManager"
    if new.is_symlink() or not binary.resolve().is_relative_to(new.resolve()) or not os.access(binary, os.X_OK):
        raise RuntimeError("更新包中缺少应用程序")
    verify = ["/usr/bin/codesign", "--verify", "--deep", "--strict", "--verbose=2", str(new)]
    subprocess.run(verify, check=True)
    subprocess.run(["/usr/bin/lipo", str(binary), "-verify_arch", platform.machine()], check=True)
    subprocess.run([str(binary), "--self-test"], timeout=90, check=True)
    subprocess.run(verify, check=True)
    return new


def start_mac_update(archive: Path):
    executable = Path(sys.executable).resolve()
    app = executable.parent.parent.parent
    if (sys.platform != "darwin" or not getattr(sys, "frozen", False) or app.suffix != ".app"
            or executable != app / "Contents/MacOS/CodexSeesionManager" or not os.access(app.parent, os.W_OK)):
        raise RuntimeError("请将应用安装到可写的应用程序目录后再更新。")
    stage = Path(tempfile.mkdtemp(prefix=".csm-update-", dir=app.parent))
    launched = False
    try:
        new = verify_mac_archive(archive, stage)
        subprocess.Popen(["/bin/sh", "-c", """
            n=0
            while [ "$n" -lt 120 ]; do
                kill -0 "$1" 2>/dev/null || break
                n=$((n+1))
                sleep 1
            done
            kill -0 "$1" 2>/dev/null && exit 1
            /bin/mv "$2" "$4" || exit 1
            if /bin/mv "$3" "$2" && /usr/bin/open "$2"; then exit 0; fi
            if [ -d "$2" ]; then /bin/mv "$2" "$3" || exit 1; fi
            /bin/mv "$4" "$2" && /usr/bin/open "$2"
        """, "update", str(os.getpid()), str(app), str(new), str(stage / "previous.app")],
                         start_new_session=True, cwd=stage)
        launched = True
    except subprocess.SubprocessError as exc:
        raise RuntimeError("应用签名、解压或启动自检失败，已保留原版本。") from exc
    finally:
        if not launched:
            shutil.rmtree(stage, ignore_errors=True)
