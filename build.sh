#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
[[ "$(uname -s)" == Darwin ]]
mkdir -p build
rm -rf build/icon.iconset build/icon.icns
mkdir -p build/icon.iconset
for size in 16 32 128 256 512; do
  sips -z "$size" "$size" icon/tray_icon.png --out "build/icon.iconset/icon_${size}x${size}.png" >/dev/null
  double=$((size * 2))
  sips -z "$double" "$double" icon/tray_icon.png --out "build/icon.iconset/icon_${size}x${size}@2x.png" >/dev/null
done
iconutil -c icns build/icon.iconset -o build/icon.icns
python setup.py bdist_mac
app=build/CodexSeesionManager.app
bin="$app/Contents/MacOS"
test "$(plutil -extract CFBundleExecutable raw "$app/Contents/Info.plist")" = CodexSeesionManager
chmod +x "$bin/mosquitto/mosquitto"
if find "$app" \( -name auth.json -o -name .mitmproxy -o -name 'mitmproxy-ca*' -o -name '*.sqlite3' \) | grep .; then exit 1; fi
codesign --force --deep --sign - "$app"
codesign --verify --deep --strict "$app"
"$bin/CodexSeesionManager" --self-test
codesign --verify --deep --strict --verbose=2 "$app"
version=$(python -c 'from app.version import APP_VERSION; print(APP_VERSION)')
arch=$(uname -m)
if [[ "$arch" = x86_64 ]]; then arch=x64; fi
name="CodexSeesionManager-$version-macos-$arch"
ditto -c -k --keepParent "$app" "build/$name.zip"
python - "build/$name.zip" <<'PY'
from pathlib import Path
import sys
import tempfile
from app.services.platform_update import verify_mac_archive

with tempfile.TemporaryDirectory(prefix="更新 验收-") as stage:
    verify_mac_archive(Path(sys.argv[1]), Path(stage))
PY
for attempt in 1 2 3; do
  if hdiutil create -ov -format UDZO -volname CodexSeesionManager -srcfolder "$app" "build/$name.dmg"; then
    break
  fi
  if [[ "$attempt" == 3 ]]; then exit 1; fi
  sleep "$((attempt * 5))"
done
hdiutil verify "build/$name.dmg"
