# Run the V2 dashboard on Windows: create .venv on first run, install requirements, open the app in the browser.
# Usage (PowerShell):  .\run_app.ps1  |  .\run_app.ps1 -Port 8600  |  .\run_app.ps1 -NoBrowser  |  .\run_app.ps1 -Reinstall
# Double-click alternative: run_app.bat
param([int]$Port = 8501, [switch]$Reinstall, [switch]$NoBrowser)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

if (-not (Test-Path 'serve\agg_forecasts.parquet') -or -not (Test-Path 'serve\lineage.json')) {
    Write-Host 'Missing serve/ extract (agg_forecasts.parquet, lineage.json). Copy the NB26 serve/ folder into v2_app/serve first.' -ForegroundColor Red
    exit 1
}

$venvPy = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if ($Reinstall -and (Test-Path '.venv')) { Remove-Item -Recurse -Force '.venv' }
if (-not (Test-Path $venvPy)) {
    $base = $null
    foreach ($cand in @('py -3.12', 'py -3', 'python')) {
        $exe, $arg = $cand.Split(' ', 2)
        if (Get-Command $exe -ErrorAction SilentlyContinue) {
            $ver = & $exe $arg -c "import sys; print(sys.version_info >= (3, 10))" 2>$null
            if ($ver -eq 'True') { $base = $cand; break }
        }
    }
    if (-not $base) { Write-Host 'Python >= 3.10 not found. Install Python 3.12 from python.org, then re-run.' -ForegroundColor Red; exit 1 }
    Write-Host "First run: creating .venv with '$base' and installing requirements (about 600 MB)..." -ForegroundColor Cyan
    $exe, $arg = $base.Split(' ', 2)
    & $exe $arg -m venv .venv
    & $venvPy -m pip install --disable-pip-version-check --no-cache-dir -q -r requirements.txt
}

if (-not (Test-Path 'serve\facts.json')) {
    Write-Host 'serve/facts.json not found: building it from the committed evidence...' -ForegroundColor Cyan
    Push-Location ..
    & $venvPy v2_app\build_facts.py
    Pop-Location
}

# small thread pools: the app needs little CPU, and large BLAS/DuckDB pools fail on machines short of memory
$env:OPENBLAS_NUM_THREADS = '1'
$env:OMP_NUM_THREADS = '1'
Write-Host "Dashboard: http://localhost:$Port   (Ctrl+C to stop)" -ForegroundColor Green
if (-not $NoBrowser) {
    # headless server (no first-run e-mail prompt); a small job opens the browser once the health check answers
    Start-Job -ArgumentList $Port -ScriptBlock {
        param($p)
        for ($i = 0; $i -lt 90; $i++) {
            try { if ((Invoke-WebRequest -UseBasicParsing "http://localhost:$p/_stcore/health" -TimeoutSec 2).Content -eq 'ok') { Start-Process "http://localhost:$p"; break } } catch {}
            Start-Sleep -Seconds 1
        }
    } | Out-Null
}
& $venvPy -m streamlit run streamlit_app.py --server.port $Port --server.headless true
