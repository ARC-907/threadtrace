# update-vendor.ps1 — re-download and SHA384-verify locally vendored
# front-end dependencies for the ThreadTrace Dashboard.
#
# Usage:
#   pwsh ./threadtrace_dashboard/scripts/update-vendor.ps1
#
# Vendored locally:
#   - Google Fonts (Bricolage Grotesque / Figtree / IBM Plex Mono) —
#     Google's CSS rotates the woff2 URLs over time, so SRI on the
#     remote CSS is brittle; we mirror the CSS + every woff2 it cites
#     to /static/vendor/.
#
# SRI'd (NOT vendored) and version-pinned in static/index.html:
#   - cdn.tailwindcss.com/3.4.16
#   - cdn.jsdelivr.net/npm/alpinejs@3.14.1
#   (Browser fails closed if the upstream byte content changes.)

$ErrorActionPreference = 'Stop'
$ProgressPreference    = 'SilentlyContinue'

$repoRoot   = Split-Path -Parent $PSScriptRoot
$vendorRoot = Join-Path $repoRoot 'static/vendor'
$fontDir    = Join-Path $vendorRoot 'fonts'
New-Item -ItemType Directory -Force -Path $fontDir | Out-Null

$cssUrl  = 'https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,400;12..96,500;12..96,600;12..96,700&family=Figtree:wght@400;500;600;700&family=IBM+Plex+Mono:wght@400;500;600&display=swap'
$browserUA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'

Write-Host '[fetch] Google Fonts CSS'
$css = (Invoke-WebRequest -Uri $cssUrl -UseBasicParsing -Headers @{ 'User-Agent' = $browserUA }).Content

$urls = ([regex]::Matches($css, 'https://fonts\.gstatic\.com/[^\)]+\.woff2')) | ForEach-Object { $_.Value } | Sort-Object -Unique
Write-Host ("[fetch] {0} woff2 files" -f $urls.Count)

foreach ($u in $urls) {
    $tail     = ($u -split '/')[-1]
    $famHint  = ($u -split '/')[-3]
    $local    = Join-Path $fontDir ("$famHint--$tail")
    Invoke-WebRequest -Uri $u -UseBasicParsing -OutFile $local
    Write-Host ('  [ok] {0}' -f (Split-Path -Leaf $local))
    $css = $css.Replace($u, "fonts/$famHint--$tail")
}

$cssOut = Join-Path $vendorRoot 'fonts.css'
[System.IO.File]::WriteAllText($cssOut, $css, [System.Text.UTF8Encoding]::new($false))
Write-Host ('[write] {0} ({1} bytes)' -f $cssOut, (Get-Item $cssOut).Length)

# Also verify the *SRI-pinned* CDN bundles still match the integrity hashes
# baked into static/index.html. If upstream rotates content under the same
# version tag (rare for tagged URLs, but possible), the dashboard will fail
# closed in the browser; this script lets us detect it before deploy.
$sriAssets = @(
    @{
        Name = 'tailwindcss@3.4.16'
        Url  = 'https://cdn.tailwindcss.com/3.4.16'
        ExpectedSha384 = 'mS5Uq7sE90lgbBDN8xgf34ibEgbZo4gB3tfLY40ZRle+M188BQw8onzNHg6GUZaA'
    }
    @{
        Name = 'alpinejs@3.14.1'
        Url  = 'https://cdn.jsdelivr.net/npm/alpinejs@3.14.1/dist/cdn.min.js'
        ExpectedSha384 = 'l8f0VcPi/M1iHPv8egOnY/15TDwqgbOR1anMIJWvU6nLRgZVLTLSaNqi/TOoT5Fh'
    }
)

$sha = [System.Security.Cryptography.SHA384]::Create()
$sriFail = $false
foreach ($a in $sriAssets) {
    Write-Host ("[sri-verify] {0}" -f $a.Name)
    $resp = Invoke-WebRequest -Uri $a.Url -UseBasicParsing
    $bytes = $resp.RawContentStream.ToArray()
    $actual = [Convert]::ToBase64String($sha.ComputeHash($bytes))
    if ($actual -ne $a.ExpectedSha384) {
        Write-Host ('  [FAIL] expected sha384-{0}' -f $a.ExpectedSha384) -ForegroundColor Red
        Write-Host ('         actual   sha384-{0}' -f $actual) -ForegroundColor Red
        $sriFail = $true
    } else {
        Write-Host ('  [ok] sha384-{0}' -f $actual) -ForegroundColor Green
    }
}

if ($sriFail) {
    Write-Host "`nSRI hash mismatch — bump the version pin or update integrity attribute." -ForegroundColor Red
    exit 1
}

Write-Host "`nVendor refresh + SRI verification complete."
