#!/usr/bin/env bash
# update-vendor.sh — re-download and SHA384-verify locally vendored
# front-end dependencies for the ThreadTrace Dashboard.
#
# Usage:
#   ./threadtrace_dashboard/scripts/update-vendor.sh
#
# Vendored locally:
#   - Google Fonts (Bricolage Grotesque / Figtree / IBM Plex Mono) —
#     Google's CSS rotates the woff2 URLs over time, so SRI on the
#     remote CSS is brittle; we mirror the CSS + every woff2 it cites
#     to static/vendor/.
#
# SRI'd (NOT vendored) and version-pinned in static/index.html:
#   - cdn.tailwindcss.com/3.4.16
#   - cdn.jsdelivr.net/npm/alpinejs@3.14.1

set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
vendor_root="$repo_root/static/vendor"
font_dir="$vendor_root/fonts"
mkdir -p "$font_dir"

css_url='https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,400;12..96,500;12..96,600;12..96,700&family=Figtree:wght@400;500;600;700&family=IBM+Plex+Mono:wght@400;500;600&display=swap'
browser_ua='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'

echo "[fetch] Google Fonts CSS"
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
css_path="$tmpdir/fonts.css"
curl -fsSL -A "$browser_ua" "$css_url" -o "$css_path"

urls=$(grep -oE 'https://fonts\.gstatic\.com/[^)]+\.woff2' "$css_path" | sort -u)
count=$(echo "$urls" | wc -l | tr -d ' ')
echo "[fetch] $count woff2 files"

# Rewrite CSS to point at local paths while we walk URLs.
new_css="$tmpdir/fonts.local.css"
cp "$css_path" "$new_css"

while IFS= read -r u; do
    tail=$(basename "$u")
    fam=$(basename "$(dirname "$u")")
    # Re-derive family hint from the original path segment two-up.
    fam_hint=$(echo "$u" | awk -F'/' '{print $(NF-2)}')
    local_name="${fam_hint}--${tail}"
    curl -fsSL "$u" -o "$font_dir/$local_name"
    echo "  [ok] $local_name"
    # Escape forward slashes in URL for sed.
    esc_url=$(printf '%s' "$u" | sed 's_/_\\/_g; s_\&_\\\&_g')
    esc_repl=$(printf '%s' "fonts/$local_name" | sed 's_/_\\/_g')
    sed -i.bak "s/$esc_url/$esc_repl/g" "$new_css" && rm -f "$new_css.bak"
done <<< "$urls"

mv "$new_css" "$vendor_root/fonts.css"
size=$(wc -c < "$vendor_root/fonts.css" | tr -d ' ')
echo "[write] $vendor_root/fonts.css ($size bytes)"

# Verify SRI'd CDN bundles still match the integrity baked into static/index.html.
declare -a sri_assets=(
"tailwindcss@3.4.16|https://cdn.tailwindcss.com/3.4.16|mS5Uq7sE90lgbBDN8xgf34ibEgbZo4gB3tfLY40ZRle+M188BQw8onzNHg6GUZaA"
"alpinejs@3.14.1|https://cdn.jsdelivr.net/npm/alpinejs@3.14.1/dist/cdn.min.js|l8f0VcPi/M1iHPv8egOnY/15TDwqgbOR1anMIJWvU6nLRgZVLTLSaNqi/TOoT5Fh"
)

sri_fail=0
for row in "${sri_assets[@]}"; do
    IFS='|' read -r name url expected <<< "$row"
    echo "[sri-verify] $name"
    tmp="$tmpdir/$(basename "$url" | tr '/' '_').bin"
    curl -fsSL "$url" -o "$tmp"
    if command -v sha384sum >/dev/null 2>&1; then
        actual_hex="$(sha384sum "$tmp" | awk '{print $1}')"
    elif command -v shasum >/dev/null 2>&1; then
        actual_hex="$(shasum -a 384 "$tmp" | awk '{print $1}')"
    else
        actual_hex="$(openssl dgst -sha384 "$tmp" | awk '{print $NF}')"
    fi
    actual_b64="$(printf '%s' "$actual_hex" | xxd -r -p | base64 | tr -d '\n')"
    if [ "$actual_b64" != "$expected" ]; then
        echo "  [FAIL] expected sha384-$expected" >&2
        echo "         actual   sha384-$actual_b64" >&2
        sri_fail=1
    else
        echo "  [ok] sha384-$actual_b64"
    fi
done

if [ "$sri_fail" -ne 0 ]; then
    echo
    echo "SRI hash mismatch — bump the version pin or update integrity attribute." >&2
    exit 1
fi

echo
echo "Vendor refresh + SRI verification complete."
