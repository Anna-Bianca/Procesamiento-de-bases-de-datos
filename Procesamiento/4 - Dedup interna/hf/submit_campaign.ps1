[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Namespace,
    [ValidateSet("preflight", "start", "status", "pause", "resume")]
    [string]$Action = "preflight",
    [string]$Bucket = "corpus-biomedico-DAP",
    [ValidatePattern('^[A-Za-z0-9_-]+$')]
    [string]$CampaignId,
    [ValidatePattern('^[a-fA-F0-9]{64}$')]
    [string]$ExpectedCheckpointSha256,
    [string]$Python = ".\.venv-hf\Scripts\python.exe",
    [switch]$AuthorizeStart,
    [switch]$BillingChecked,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$scriptPath = Join-Path $PSScriptRoot "campaign_cli.py"
$arguments = @($scriptPath, "--action", $Action, "--namespace", $Namespace, "--bucket", $Bucket)
if ($CampaignId) { $arguments += @("--campaign-id", $CampaignId) }
if ($ExpectedCheckpointSha256) { $arguments += @("--expected-checkpoint-sha256", $ExpectedCheckpointSha256) }
if ($AuthorizeStart) { $arguments += "--authorize-start" }
if ($BillingChecked) { $arguments += "--billing-checked" }
if ($DryRun) { $arguments += "--dry-run" }
& $Python @arguments
if ($LASTEXITCODE -ne 0) {
    throw "La administracion de campana termino con codigo $LASTEXITCODE"
}
