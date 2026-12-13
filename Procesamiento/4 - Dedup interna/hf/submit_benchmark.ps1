[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Namespace,
    [string]$Bucket = "corpus-biomedico-DAP",
    [string]$HfCli = ".\.venv-hf\Scripts\hf.exe",
    [switch]$LocalInput,
    [switch]$ResourceBounded,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
if ($LocalInput -and -not $ResourceBounded) {
    throw "-LocalInput requiere -ResourceBounded; el recorrido anterior fue deshabilitado."
}
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
$codePath = Join-Path $repoRoot "Procesamiento\4 - Dedup interna"
$benchmarkPath = Join-Path $codePath "hf\benchmark_resume.py"
if (-not (Test-Path -LiteralPath $benchmarkPath -PathType Leaf)) {
    throw "No se encontro el worker: $benchmarkPath"
}
if (-not $DryRun -and -not (Test-Path -LiteralPath $HfCli -PathType Leaf) -and
        -not (Get-Command $HfCli -ErrorAction SilentlyContinue)) {
    throw "No se encontro la CLI de Hugging Face: $HfCli"
}

$runId = "completo-v1"
$root = "Base de datos/4 - Dedup interna/v1.0.0"
$checkpointPrefix = "$root/checkpoints/$runId"
$sourceManifest = "$checkpointPrefix/manifests/20261018T012607Z-28a3cc03b129.json"
$sourceSha256 = "26e716e7c7741513a0e61084811778d1063be8a64420d4ffd9b95d66738ef911"
$diagnosticKind = if ($ResourceBounded) { "benchmark-resource" } elseif ($LocalInput) { "benchmark-3000-local" } else { "benchmark-3000" }
$diagnosticId = "$diagnosticKind-" + [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssZ") + "-" + [Guid]::NewGuid().ToString("N").Substring(0, 8)
$diagnosticsPrefix = "$root/runs/$runId/diagnosticos/$diagnosticId"
$jobArgs = @(
    "jobs", "run", "--detach",
    "--name", "dedup-$diagnosticId",
    "--label", "pipeline=dedup_benchmark",
    "--label", "run_id=$runId",
    "--flavor", "cpu-upgrade", "--timeout", "60m",
    "--secrets", "HF_TOKEN",
    "-v", "${codePath}:/app:ro",
    "-v", "hf://buckets/$Namespace/${Bucket}:/bucket:ro",
    "python:3.12", "--", "sh", "/app/hf/start_hf.sh", "/app/hf/benchmark_resume.py",
    "--checkpoint-prefix", $checkpointPrefix,
    "--source-manifest", $sourceManifest,
    "--source-sha256", $sourceSha256,
    "--bucket-id", "$Namespace/$Bucket",
    "--diagnostics-prefix", $diagnosticsPrefix,
    "--input-file", "/bucket/Base de datos/3 - Eliminar ruido/v1.0.0/data/sin_ruido.jsonl",
    "--output-dir", "/tmp/dedup-$diagnosticId",
    "--max-pairs", "3000", "--batch-size", "1000", "--verify-seconds", "1200"
)

Write-Host "Origen:      $sourceManifest"
Write-Host "Resultados:  $diagnosticsPrefix"
if ($ResourceBounded) {
    $referencePrefix = "$root/runs/$runId/diagnosticos/benchmark-3000-local-20261209T032442Z-9f6d16db/checkpoints"
    $jobArgs = @(
        "jobs", "run", "--detach", "--name", "dedup-$diagnosticId",
        "--label", "pipeline=dedup_benchmark", "--label", "run_id=$runId",
        "--flavor", "cpu-upgrade", "--timeout", "45m", "--secrets", "HF_TOKEN",
        "--env", "PIP_NO_CACHE_DIR=1", "-v", "${codePath}:/app:ro",
        "python:3.12", "--", "sh", "/app/hf/start_hf.sh", "/app/hf/bounded_resume.py",
        "--checkpoint-prefix", $checkpointPrefix, "--source-sha256", $sourceSha256,
        "--run-prefix", "$root/runs/$runId", "--diagnostics-prefix", $diagnosticsPrefix,
        "--bucket-id", "$Namespace/$Bucket", "--output-dir", "/tmp/dedup-$diagnosticId",
        "--input-remote", "Base de datos/3 - Eliminar ruido/v1.0.0/data/sin_ruido.jsonl",
        "--input-sha256", "b5c8c88cfb0930a6fbeb4ac6c912446642be75c7ca5859e8c6e7b18bc050d81f",
        "--reference-manifest", "$referencePrefix/manifests/20261209T032919Z-2a6b660e3183.json",
        "--reference-sha256", "7af680c30420b333aede4b7575454b28f3ade160bad202fd376de33adc08f9cd",
        "--verification-seconds", "600", "--worker-seconds", "2400"
    )
    Write-Host "Prueba:      10 minutos de verificacion, 40 GB de disco y 28 GB de RAM"
    Write-Host "Job:         cpu-upgrade, hasta 45 minutos incluyendo transferencias"
} else {
    Write-Host "Prueba:      3000 pares en lotes de 1000, hasta 20 minutos de verificacion"
    Write-Host "Job:         cpu-upgrade, hasta 60 minutos incluyendo transferencias"
}
if ($DryRun) {
    Write-Host "DRY RUN: no se enviara el Job."
    Write-Output ($HfCli + " " + (($jobArgs | ForEach-Object { '"' + $_ + '"' }) -join " "))
    exit 0
}
& $HfCli @jobArgs
if ($LASTEXITCODE -ne 0) {
    throw "hf jobs run termino con codigo $LASTEXITCODE"
}
