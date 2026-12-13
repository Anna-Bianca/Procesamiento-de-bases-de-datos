[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Namespace,

    [string]$Bucket = "corpus-biomedico-DAP",
    [string]$DatasetVersion = "v1.0.0",

    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[A-Za-z0-9_-]+$')]
    [string]$RunId,

    [ValidateSet("audit", "apply")]
    [string]$Mode = "audit",
    [string]$ReviewCsv = "",

    [ValidateSet("cpu-basic", "cpu-upgrade", "cpu-xl", "cpu-performance")]
    [string]$Flavor = "cpu-upgrade",
    [string]$Timeout = "7d",
    [ValidateRange(0, [int]::MaxValue)]
    [int]$MaxRecords = 0,
    [ValidateRange(1, [int]::MaxValue)]
    [int]$BatchSize = 2000,
    [ValidateRange(2, [int]::MaxValue)]
    [int]$MaxBucket = 64,
    [ValidateRange(0, [double]::MaxValue)]
    [double]$CheckpointSeconds = 3600,
    [ValidateRange(60, [int]::MaxValue)]
    [int]$CheckpointTimeoutSeconds = 1800,
    [switch]$LocalInput,
    [ValidatePattern('^[a-fA-F0-9]{64}$')]
    [string]$InputSha256,
    [ValidatePattern('^[a-fA-F0-9]{64}$')]
    [string]$ExpectedCheckpointSha256,
    [ValidateRange(0, [int]::MaxValue)]
    [int]$VerificationSeconds = 0,
    [switch]$ResourceBounded,
    [switch]$Export,
    [string]$HfCli = ".\.venv-hf\Scripts\hf.exe",
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
if ($LocalInput -and -not $ResourceBounded) {
    throw "-LocalInput requiere -ResourceBounded; el recorrido anterior fue deshabilitado."
}
if ($Mode -eq "audit" -and $RunId -eq "completo-v1" -and -not $ResourceBounded) {
    throw "La auditoria oficial completo-v1 requiere -ResourceBounded."
}
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
$codePath = Join-Path $repoRoot "Procesamiento\4 - Dedup interna"
if (-not (Test-Path -LiteralPath $codePath -PathType Container)) {
    throw "No existe la carpeta de código: $codePath"
}
if (-not $DryRun -and
        -not (Test-Path -LiteralPath $HfCli -PathType Leaf) -and
        -not (Get-Command $HfCli -ErrorAction SilentlyContinue)) {
    throw "No se encontró la CLI de Hugging Face: $HfCli"
}
if ($Export -and -not $ResourceBounded) {
    throw "-Export requiere -ResourceBounded."
}
if ($ResourceBounded) {
    if ($Mode -ne "audit" -or $MaxRecords -ne 0 -or $MaxBucket -ne 64 -or
            $RunId -ne "completo-v1" -or $DatasetVersion -ne "v1.0.0" -or
            -not $ExpectedCheckpointSha256 -or $Flavor -ne "cpu-upgrade") {
        throw "El modo acotado requiere completo-v1, v1.0.0, cpu-upgrade y el SHA-256 oficial esperado."
    }
    $LocalInput = $true
    if ($Export) { $VerificationSeconds = 3600 }
    if ($VerificationSeconds -eq 0) { $VerificationSeconds = 1800 }
    if ($VerificationSeconds -gt 3600) { throw "El tramo admite hasta 3600 segundos de verificación." }
    $Timeout = "90m"
}
if (($LocalInput -or $ExpectedCheckpointSha256 -or $VerificationSeconds -gt 0) -and
        ($Mode -ne "audit" -or $MaxRecords -gt 0)) {
    throw "La copia local y los límites requieren reanudar una auditoría completa."
}
if ($InputSha256 -and -not $LocalInput) {
    throw "-InputSha256 requiere -LocalInput."
}
if ($LocalInput -and -not $InputSha256) {
    if ($DatasetVersion -ne "v1.0.0") {
        throw "Indique -InputSha256 para esta versión de la entrada."
    }
    $InputSha256 = "b5c8c88cfb0930a6fbeb4ac6c912446642be75c7ca5859e8c6e7b18bc050d81f"
}

$bucketMount = "hf://buckets/$Namespace/${Bucket}:/bucket"
$inputFile = "/bucket/Base de datos/3 - Eliminar ruido/$DatasetVersion/data/sin_ruido.jsonl"
$stepRoot = "/bucket/Base de datos/4 - Dedup interna/$DatasetVersion"
$outputDir = "$stepRoot/runs/$RunId"
$checkpointDir = "$stepRoot/checkpoints/$RunId"
$checkpointPrefix = "Base de datos/4 - Dedup interna/$DatasetVersion/checkpoints/$RunId"
$jobName = "dedup-$Mode-$RunId"

$jobArgs = @(
    "jobs", "run",
    "--detach",
    "--name", $jobName,
    "--label", "pipeline=dedup",
    "--label", "mode=$Mode",
    "--label", ("dataset_version=" + $DatasetVersion.Replace('.', '_')),
    "--label", "run_id=$RunId",
    "--flavor", $Flavor,
    "--timeout", $Timeout,
    "--secrets", "HF_TOKEN",
    "-v", "${codePath}:/app:ro",
    "-v", $bucketMount,
    "python:3.12",
    "--",
    "sh", "/app/hf/start_hf.sh", "/app/hf/dedup_hf.py",
    "--mode", $Mode,
    "--input-file", $inputFile,
    "--output-dir", $outputDir,
    "--checkpoint-dir", $checkpointDir,
    "--bucket-id", "$Namespace/$Bucket",
    "--checkpoint-prefix", $checkpointPrefix,
    "--scratch-dir", "/tmp/dedup-$RunId",
    "--checkpoint-seconds", $CheckpointSeconds.ToString([Globalization.CultureInfo]::InvariantCulture),
    "--checkpoint-timeout-seconds", $CheckpointTimeoutSeconds.ToString(),
    "--batch-size", $BatchSize.ToString(),
    "--progress-every", "10000",
    "--heartbeat-seconds", "15",
    "--max-bucket", $MaxBucket.ToString(),
    "--resume"
)
if ($MaxRecords -gt 0) {
    $jobArgs += @("--max-records", $MaxRecords.ToString())
}
if ($LocalInput) {
    $jobArgs += @("--local-input-sha256", $InputSha256)
}
if ($ExpectedCheckpointSha256) {
    $jobArgs += @("--expected-checkpoint-sha256", $ExpectedCheckpointSha256)
}
if ($VerificationSeconds -gt 0) {
    $jobArgs += @("--verification-seconds", $VerificationSeconds.ToString())
}

if ($ReviewCsv) {
    $jobArgs += @("--review-csv", $ReviewCsv)
}
if ($Mode -eq "apply" -and -not $ReviewCsv) {
    Write-Warning "No se indicó -ReviewCsv; se usará grupos.csv dentro de la salida."
}
if ($ResourceBounded) {
    $id = "oficial-resource-" + [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssZ") + "-" + [Guid]::NewGuid().ToString("N").Substring(0, 8)
    $runPrefix = "Base de datos/4 - Dedup interna/$DatasetVersion/runs/$RunId"
    $diagnosticsPrefix = "$runPrefix/diagnosticos/$id"
    $jobArgs = @(
        "jobs", "run", "--detach", "--name", $jobName,
        "--label", "pipeline=dedup", "--label", "mode=audit", "--label", "run_id=$RunId",
        "--flavor", $Flavor, "--timeout", $Timeout, "--secrets", "HF_TOKEN",
        "--env", "PIP_NO_CACHE_DIR=1", "-v", "${codePath}:/app:ro",
        "python:3.12", "--", "sh", "/app/hf/start_hf.sh", "/app/hf/bounded_resume.py",
        "--official", "--checkpoint-prefix", $checkpointPrefix, "--source-sha256", $ExpectedCheckpointSha256,
        "--run-prefix", $runPrefix, "--diagnostics-prefix", $diagnosticsPrefix,
        "--bucket-id", "$Namespace/$Bucket", "--output-dir", "/tmp/dedup-$id",
        "--input-remote", "Base de datos/3 - Eliminar ruido/$DatasetVersion/data/sin_ruido.jsonl",
        "--input-sha256", $InputSha256, "--verification-seconds", $VerificationSeconds.ToString(),
        "--worker-seconds", "5000"
    )
    if ($Export) { $jobArgs += "--export" }
    Write-Host "Resultados:  $diagnosticsPrefix"
}
Write-Host "Bucket:      $Namespace/$Bucket"
Write-Host "Entrada:     $inputFile"
Write-Host "Salida:      $outputDir"
Write-Host "Checkpoint:  $checkpointDir"
Write-Host "Modo:        $Mode"
Write-Host "Hardware:    $Flavor"
Write-Host "Timeout:     $Timeout"
if ($LocalInput) {
    Write-Host "Lectura:     copia temporal del JSONL con SHA-256 verificado"
}
if ($VerificationSeconds -gt 0) {
    Write-Host "Tramo:       hasta $VerificationSeconds segundos de verificación con cierre y restauración"
}

if ($DryRun) {
    Write-Host "DRY RUN: no se enviará el Job."
    Write-Output ($HfCli + " " + (($jobArgs | ForEach-Object { '"' + $_ + '"' }) -join " "))
    exit 0
}

& $HfCli @jobArgs
if ($LASTEXITCODE -ne 0) {
    throw "hf jobs run terminó con código $LASTEXITCODE"
}
