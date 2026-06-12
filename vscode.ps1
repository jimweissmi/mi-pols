# Activates this project's Python venv and launches VS Code in the project folder.
# Self-locating: $PSScriptRoot is the folder this script lives in, so it works
# no matter where the project is cloned (e.g. a different path on another machine).
$proj = $PSScriptRoot
Set-Location $proj

$activate = Join-Path $proj '.venv\Scripts\Activate.ps1'
if (Test-Path $activate) {
    & $activate
    Write-Host "Python venv activated: $proj\.venv" -ForegroundColor Green
} else {
    Write-Warning "No venv found at $activate"
}

code $proj
