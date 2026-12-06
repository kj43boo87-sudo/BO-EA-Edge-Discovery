[CmdletBinding()]
param(
    [string]$LocalRepo  = "C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery",
    [string]$GDriveRoot = "G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告",
    [string]$CommitMsg  = "GSR-2026W50: Record GSR-LDNFIX-002 IS 5-gate PASS_CANDIDATE, W51 One-Shot OOS contract & INDEX v1.2",
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Invoke-GitSafe {
    param(
        [Parameter(Mandatory = $true)]
        [AllowEmptyString()]
        [string[]]$GitArgs
    )
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $output = & git @GitArgs 2>&1
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevPref
    }
    foreach ($line in $output) { Write-Host $line }
    if ($code -ne 0) { throw "git $($GitArgs -join ' ') failed with exit code $code" }
}

if (-not (Test-Path -LiteralPath (Join-Path $LocalRepo ".git"))) {
    throw ".git directory not found in $LocalRepo"
}

$localGsrDir = Join-Path $LocalRepo "Gemini側必勝調査報告"
if (-not (Test-Path -LiteralPath $localGsrDir)) {
    New-Item -ItemType Directory -Path $localGsrDir -Force | Out-Null
}

# --- Step 0: Enforce .gitignore rules (Heavy CSVs, Ledgers, _DEPRECATED_*, Drive duplicate copies "* (*).*") ---
$gitignorePath = Join-Path $LocalRepo ".gitignore"
$requiredIgnores = @(
    "# --- GSR-2026W50 Mandatory Exclusions ---",
    "*.zip",
    "*.7z",
    "*.gdoc",
    "*.gsheet",
    "*.gslides",
    "*M1-No Session*.csv",
    "is_2015_2021_opportunity_ledger_*.csv",
    "*opportunity_ledger*.csv",
    "_DEPRECATED_*/",
    "**/_DEPRECATED_*/",
    "* (*).*"
)
if (Test-Path -LiteralPath $gitignorePath) {
    $existing = Get-Content -LiteralPath $gitignorePath -Raw -Encoding UTF8
    $toAdd = @($requiredIgnores | Where-Object { $existing -notmatch [regex]::Escape($_) })
    if ($toAdd.Count -gt 0 -and -not $DryRun) {
        Add-Content -LiteralPath $gitignorePath -Value ("`n" + ($toAdd -join "`n")) -Encoding UTF8
        Write-Host "Appended $($toAdd.Count) mandatory exclusion rules to .gitignore." -ForegroundColor Yellow
    }
}

# --- Step 1: Pull Lightweight Canonical Assets (GDrive -> Local Repo, Excluding Heavy, _DEPRECATED_*, and "* (*).*") ---
Write-Host "=== [Step 1/4] Pull Lightweight Canonical Assets (GDrive -> Local Repo) ===" -ForegroundColor Cyan
if (Test-Path -LiteralPath $GDriveRoot) {
    $pullArgs = @(
        $GDriveRoot, $localGsrDir, "/E", "/XO", "/R:2", "/W:2",
        "/XD", ".git", ".venv", "__pycache__", "raw_data", "downloads", "_DEPRECATED_*",
        "/XF", "*.zip", "*.7z", "*.gdoc", "*.gsheet", "*.gslides",
               "*M1-No Session*.csv", "is_2015_2021_opportunity_ledger_*.csv", "*opportunity_ledger*.csv",
               "*row_level*.csv", "*full_rows*.csv", "*all_trades_raw*.csv",
               "_DEPRECATED_*", "* (*).*"
    )
    if ($DryRun) { $pullArgs += "/L" }
    $prevPref = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    & robocopy @pullArgs | Out-Null
    $rc = $LASTEXITCODE
    $ErrorActionPreference = $prevPref
    if ($rc -ge 8) { throw "Robocopy (Pull) failed with exit code $rc" }
    Write-Host "Pull completed (robocopy exit code: $rc)." -ForegroundColor Green
}

# --- Step 2: Byte-Identical 3-Location Sync for W51 Handover Document ---
Write-Host "=== [Step 2/4] Byte-Identical 3-Location Sync (Handover Single SHA256 Enforcement) ===" -ForegroundColor Cyan
$handoverName = "GSR-202612-W1-FRI_Stage3_to_Next_Monday_Stage1_Handover.md"
$ctrlHandover = Join-Path (Join-Path $LocalRepo "00_Project_Control") $handoverName
$st3Handover  = Join-Path (Join-Path $localGsrDir "執行監査・週次総括・Git資産整理") $handoverName
$st1Handover  = Join-Path (Join-Path $localGsrDir "トレード手法の市場調査＆データ点検") $handoverName

if (Test-Path -LiteralPath $ctrlHandover) {
    $h0 = (Get-FileHash -LiteralPath $ctrlHandover -Algorithm SHA256).Hash.ToLowerInvariant()
    if (-not $DryRun) {
        Copy-Item -LiteralPath $ctrlHandover -Destination $st3Handover -Force
        Copy-Item -LiteralPath $ctrlHandover -Destination $st1Handover -Force
        Write-Host "[SYNC] Byte-identical handover synced to 3 local locations (SHA256: $($h0.Substring(0,12))...)" -ForegroundColor Green
    } else {
        Write-Host "[DryRun] Would sync $handoverName (SHA256: $($h0.Substring(0,12))...) to Stage3 & Stage1." -ForegroundColor Yellow
    }
} else {
    Write-Warning "[SKIP] $ctrlHandover not found yet."
}

# --- Step 3: Canonical SHA256 Verification (GSR-2026W50 Single Source of Truth) ---
Write-Host "=== [Step 3/4] Canonical SHA256 Spot Check (GSR-2026W50) ===" -ForegroundColor Cyan
$expectedHashes = @{
    "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"                    = "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9"
    "profile_market_structure_gsr_2026w50_v1_0.py"           = "3112339fe5a0d04bd2abc2ee4140eb920ed2a6adba6f4ffeffe99c7a3227f213"
    "stage1_to_stage2_handover_manifest_gsr_2026w50.json"    = "30c5b0e24c26030ffcd4ca81bcb2c80dd88f02d46d386b0a4020cd987e05bc4f"
    "exclusions_log_gsr_2026w50.csv"                         = "f1074bf6fe179230ee82fe3fd0218f1ddd31ca8ebeb1666abf96ff0d1faab04b"
    "gsr_2026w50_stage2_ldnfix002_verifier_v1_0.py"          = "265ac6ff23d0cb6e2af1be04b38c74521d43c8e04097d3773de86071ab0865b4"
    "is_ldnfix002_standalone_and_portfolio_gsr_2026w50.csv"  = "1c4fc0f0a73141d8a32548113962082c43a1b8627a1d60f2be9bf8c677ce1f34"
    "is_ldnfix002_disjoint_slices_gsr_2026w50.csv"           = "413cd216dfbf38e80bb23904f0183d74a5848decd42a408606886c923dbfcca1"
    "is_ldnfix002_yearly_and_bst_gmt_matrix_gsr_2026w50.csv" = "6df5cfd707b73ba96a910d744c0fe538861c3eab69db2d927f9cf8e580c5db4e"
}
foreach ($name in $expectedHashes.Keys) {
    $found = Get-ChildItem -LiteralPath $LocalRepo -Filter $name -Recurse -File -ErrorAction SilentlyContinue |
        Where-Object { $_.FullName -notmatch "_DEPRECATED_" } | Select-Object -First 1
    if ($null -ne $found) {
        $actual = (Get-FileHash -LiteralPath $found.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actual -eq $expectedHashes[$name]) {
            Write-Host "[OK]   $name ($($actual.Substring(0,12))...)" -ForegroundColor Green
        } else {
            Write-Warning "[DIFF] $name expected=$($expectedHashes[$name].Substring(0,12))... actual=$($actual.Substring(0,12))..."
        }
    } else {
        Write-Host "[SKIP] $name not found locally yet" -ForegroundColor DarkYellow
    }
}

$mCanon = Get-ChildItem -LiteralPath $LocalRepo -Filter "spark_audit_handover_manifest_gsr_2026w50.json" -Recurse -File -ErrorAction SilentlyContinue |
    Where-Object { $_.FullName -notmatch "_DEPRECATED_" -and $_.Length -gt 15000 } | Select-Object -First 1
if ($null -ne $mCanon) {
    $mHash = (Get-FileHash -LiteralPath $mCanon.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    Write-Host "[LIVE] $($mCanon.Name) ($($mCanon.Length) B) SHA256: $mHash" -ForegroundColor Cyan
}

# --- Step 4: Mirror to GDrive & Git Add / Commit / Push ---
Write-Host "=== [Step 4/4] Mirror to GDrive & Git Add / Commit / Push ===" -ForegroundColor Cyan
if (Test-Path -LiteralPath $GDriveRoot) {
    $pushArgs = @(
        $localGsrDir, $GDriveRoot, "/E", "/XO", "/R:2", "/W:2",
        "/XD", ".git", ".venv", "__pycache__", "raw_data", "downloads", "_DEPRECATED_*",
        "/XF", "*.zip", "*.7z", "*.gdoc", "*.gsheet", "*.gslides",
               "*M1-No Session*.csv", "is_2015_2021_opportunity_ledger_*.csv", "*opportunity_ledger*.csv",
               "*row_level*.csv", "*full_rows*.csv", "*all_trades_raw*.csv",
               "_DEPRECATED_*", "* (*).*"
    )
    if ($DryRun) { $pushArgs += "/L" }
    $prevPref = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    & robocopy @pushArgs | Out-Null
    $rc2 = $LASTEXITCODE
    $ErrorActionPreference = $prevPref
    if ($rc2 -ge 8) { throw "Robocopy (Mirror) failed with exit code $rc2" }
    Write-Host "GDrive 1-to-1 mirror completed (robocopy exit code: $rc2)." -ForegroundColor Green
}

Push-Location -LiteralPath $LocalRepo
try {
    Invoke-GitSafe @("config", "core.pager", "cat")
    Invoke-GitSafe @("config", "core.quotepath", "false")
    Invoke-GitSafe @("config", "core.autocrlf", "false")
    Invoke-GitSafe @("config", "core.safecrlf", "false")
    Invoke-GitSafe @("status", "--short")

    if ($DryRun) {
        Write-Host "[DryRun] Completed safely. Run without -DryRun to sync and push to origin/main." -ForegroundColor Yellow
        return
    }

    Invoke-GitSafe @("add", "-A")
    $stagedBlocked = (& git diff --cached --name-only 2>$null) | Where-Object {
        $_ -match "\.(zip|7z|gdoc|gsheet|gslides)$" -or
        $_ -match "M1-No Session" -or
        $_ -match "opportunity_ledger" -or
        $_ -match "_DEPRECATED_" -or
        $_ -match " \(\d+\)\."
    }
    if ($stagedBlocked) {
        Invoke-GitSafe @("reset", "HEAD")
        throw "Blocked commit: excluded/deprecated/duplicate files were staged: $($stagedBlocked -join ', ')"
    }

    $pending = & git status --porcelain
    if ([string]::IsNullOrWhiteSpace(($pending -join ""))) {
        Write-Host "No changes to commit. Working tree clean." -ForegroundColor Green
    } else {
        Invoke-GitSafe @("commit", "-m", $CommitMsg)
        Invoke-GitSafe @("push", "origin", "main")
        Write-Host "Successfully pushed GSR-2026W50 canonical assets to origin/main." -ForegroundColor Green
    }
} finally {
    Pop-Location
}
