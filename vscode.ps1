# Activates the mi-pols Python venv and launches VS Code in the project folder.
$proj = 'C:\Users\jweis\projects\mi-pols'
Set-Location $proj

$activate = Join-Path $proj '.venv\Scripts\Activate.ps1'
if (Test-Path $activate) {
    & $activate
    Write-Host "Python venv activated: $proj\.venv" -ForegroundColor Green
} else {
    Write-Warning "No venv found at $activate"
}

code $proj
