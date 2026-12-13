[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Namespace,
    [string]$Bucket = "corpus-biomedico-DAP",
    [string]$DatasetVersion = "v1.0.0",
    [ValidatePattern('^[A-Za-z0-9_-]+$')]
    [string]$RunId = "completo-v1",
    [ValidatePattern('^[A-Za-z0-9_-]+$')]
    [string]$DiagnosticId = ("revision-" + [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssZ") + "-" + [Guid]::NewGuid().ToString("N").Substring(0, 8)),
    [ValidateSet("cpu-basic", "cpu-upgrade", "cpu-xl", "cpu-performance")]
    [string]$Flavor = "cpu-upgrade",
    [ValidateRange(1, [int]::MaxValue)]
    [int]$SamplePairs = 200,
    [ValidateRange(1, 3600)]
    [int]$MaxSeconds = 1800,
    [string]$Timeout = "45m",
    [string]$HfCli = ".\.venv-hf\Scripts\hf.exe",
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
$codePath = Join-Path $repoRoot "Procesamiento\4 - Dedup interna"
if (-not $DryRun -and -not (Test-Path -LiteralPath $HfCli -PathType Leaf) -and
        -not (Get-Command $HfCli -ErrorAction SilentlyContinue)) {
    throw "No se encontro la CLI de Hugging Face: $HfCli"
}
$root = "Base de datos/4 - Dedup interna/$DatasetVersion"
$diagnosticsPrefix = "$root/runs/$RunId/diagnosticos/$DiagnosticId"
$jobArgs = @(
    "jobs", "run", "--detach",
    "--name", "dedup-probe-$DiagnosticId",
    "--label", "pipeline=dedup_probe",
    "--label", "run_id=$RunId",
    "--flavor", $Flavor, "--timeout", $Timeout,
    "--secrets", "HF_TOKEN",
    "-v", "${codePath}:/app:ro",
    "-v", "hf://buckets/$Namespace/${Bucket}:/bucket:ro",
    "python:3.12", "--", "sh", "/app/hf/start_hf.sh", "/app/hf/diagnose_resume.py",
    "--checkpoint-prefix", "$root/checkpoints/$RunId",
    "--bucket-id", "$Namespace/$Bucket",
    "--diagnostics-prefix", $diagnosticsPrefix,
    "--input-file", "/bucket/Base de datos/3 - Eliminar ruido/$DatasetVersion/data/sin_ruido.jsonl",
    "--output-dir", "/tmp/dedup-probe-$DiagnosticId",
    "--sample-pairs", $SamplePairs.ToString(),
    "--max-seconds", $MaxSeconds.ToString(),
    "--upload-seconds", "60"
)
Write-Host "Checkpoint original: $root/checkpoints/$RunId (solo lectura)"
Write-Host "Diagnostico:         $diagnosticsPrefix"
Write-Host "Muestra:             $SamplePairs pares pendientes"
Write-Host "Limite del worker:   $MaxSeconds segundos"
Write-Host "Timeout del Job:     $Timeout (incluye instalacion y telemetria)"
if ($DryRun) {
    Write-Host "DRY RUN: no se enviara el Job."
    Write-Output ($HfCli + " " + (($jobArgs | ForEach-Object { '"' + $_ + '"' }) -join " "))
    exit 0
}
& $HfCli @jobArgs
if ($LASTEXITCODE -ne 0) {
    throw "hf jobs run termino con codigo $LASTEXITCODE"
}
