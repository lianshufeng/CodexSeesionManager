#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
[[ "$(uname -s)" == Darwin ]]
mkdir -p build
python -c 'from PIL import Image; Image.open("icon/tray_icon.png").convert("RGBA").resize((1024,1024)).save("build/icon.icns")'
python setup.py bdist_mac
app=build/CodexSeesionManager.app
bin="$app/Contents/MacOS"
test "$(plutil -extract CFBundleExecutable raw "$app/Contents/Info.plist")" = CodexSeesionManager
chmod +x "$bin/mosquitto/mosquitto"
if find "$app" \( -name auth.json -o -name .mitmproxy -o -name 'mitmproxy-ca*' -o -name '*.sqlite3' \) | grep .; then exit 1; fi
codesign --force --deep --sign - "$app"
codesign --verify --deep --strict "$app"
"$bin/CodexSeesionManager" --self-test
version=$(python -c 'from app.version import APP_VERSION; print(APP_VERSION)')
arch=$(uname -m)
if [[ "$arch" = x86_64 ]]; then arch=x64; fi
name="CodexSeesionManager-$version-macos-$arch"
ditto -c -k --keepParent "$app" "build/$name.zip"
hdiutil create -ov -format UDZO -volname CodexSeesionManager -srcfolder "$app" "build/$name.dmg"
