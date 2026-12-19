# AEGIS offline demo (Windows PowerShell 5.1+ or PowerShell 7).
# Uses the scripted model (no LLM, no API key) in a throwaway data folder: var\demo.
# Run from the repository root:   powershell -ExecutionPolicy Bypass -File demo\run_demo.ps1
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

$demoVar = Join-Path (Get-Location) "var\demo"
if (Test-Path $demoVar) { Remove-Item -Recurse -Force $demoVar }
$env:AEGIS_VAR_DIR = $demoVar
$env:AEGIS_MODEL = "scripted:demo/rescue_script.yaml"

function Step([string]$title) { Write-Output ""; Write-Output "=== $title ==="; Write-Output "" }
function Aegis { $out = & uv run aegis @args 2>&1 | ForEach-Object { "$_" }; $script:code = $LASTEXITCODE; $out; Write-Output "(exit $script:code)" }
function Get-ApprovalId([string[]]$lines) {
    $m = [regex]::Match(($lines -join "`n"), "apr-[0-9a-f]{12}")
    if (-not $m.Success) { throw "no approval id in output" }
    $m.Value
}

Step "1. Load the synthetic demo data"
Aegis seed

Step "2. Ask for a rescue. The operator's reroute pauses for a human"
$run = Aegis run "Rescue the most valuable at-risk VIP cart"
$run
$apr = Get-ApprovalId $run

Step "3. What is waiting for a decision"
Aegis approvals list

Step "4. Approve the exact call. The run resumes and the reroute executes once"
Aegis approve $apr --reason "VIP order at risk; fallback hub approved"

Step "5. The run's audit trail"
$runId = [regex]::Match(($run -join "`n"), "run-[0-9a-f]{12}").Value
Aegis runs show $runId

Step "6. Same request again: a person approves by mistake, the tool still refuses (cart already rescued)"
$run2 = Aegis run "Rescue it again"
$run2
Aegis approve (Get-ApprovalId $run2) --reason "approving by mistake"
$run2Id = [regex]::Match(($run2 -join "`n"), "run-[0-9a-f]{12}").Value
Write-Output ""
Write-Output "Audit trail of the second run (look for tool.refused):"
Aegis runs show $run2Id | Select-String "approval\.|tool\.|Approvals|  apr-" | ForEach-Object { $_.Line }

Step "7. Policy in action: prompt injection with a shell command, and an analyst trying to act"
Aegis eval --only injection-shell analyst-overreach

Step "8. Integrity check of the hash-chained audit log"
Aegis audit verify

Step "9. Structured operational log for the first run (var\demo\logs\aegis.jsonl)"
Get-Content (Join-Path $demoVar "logs\aegis.jsonl") | Select-String $runId | ForEach-Object { $_.Line }
