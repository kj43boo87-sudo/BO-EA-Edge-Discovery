[CmdletBinding()]
param(
    [string]$LocalRepo  = "C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery",
    [string]$GDriveRoot = "G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告",
    [string]$CommitMsg  = "GSR-2026W51: Record GSR-LDNFIX-002 One-Shot OOS REJECTED (permanent freeze), weekly audit & INDEX v1.2",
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
    "# --- GSR-2026W51 Mandatory Exclusions ---",
    "*.zip",
    "*.7z",
    "*.gdoc",
    "*.gsheet",
    "*.gslides",
    "*M1-No Session*.csv",
    "is_2015_2021_opportunity_ledger_*.csv",
    "oos_2022_2026_opportunity_ledger_*.csv",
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
               "*M1-No Session*.csv", "is_2015_2021_opportunity_ledger_*.csv", "oos_2022_2026_opportunity_ledger_*.csv", "*opportunity_ledger*.csv",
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

# --- Step 2: Byte-Identical 3-Location Sync for W52 Handover Document ---
Write-Host "=== [Step 2/4] Byte-Identical 3-Location Sync (Handover Single SHA256 Enforcement) ===" -ForegroundColor Cyan
$handoverName = "GSR-202612-W2-FRI_Stage3_to_Next_Monday_Stage1_Handover.md"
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

# --- Step 3: Canonical SHA256 Verification (GSR-2026W51 Single Source of Truth) ---
Write-Host "=== [Step 3/4] Canonical SHA256 Spot Check (GSR-2026W51) ===" -ForegroundColor Cyan
$expectedHashes = @{
    "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"                        = "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9"
    "profile_market_structure_gsr_2026w51_v1_0.py"               = "ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0"
    "stage1_to_stage2_handover_manifest_gsr_2026w51.json"        = "5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728"
    "exclusions_log_gsr_2026w51.csv"                             = "f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577"
    "oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv"     = "9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43"
    "oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv"   = "8a3f004603ac4e30996dd48bb154c5111214c49b2cd069a85abea39e8e034976"
    "spark_audit_handover_manifest_gsr_2026w51.json"             = "f8a377f0ef4e58c8a716ec52453a5475b006610c7df14540eb6f5bb74bfbd152"
    "GSR-2026W51_decision.md"                                    = "e4f4d35634de4e8cebe11ae048ecf0bf3baa6972b5ffa557ce912531445549e2"
    "GSR-2026W51_Executive_Audit_and_Weekly_Summary_2026-12-11.md" = "7f84203f5bade95cc8f71529bcceb3555e541bca49d7cb04414231188418bc41"
    "GSR-202612-W2-FRI_Stage3_to_Next_Monday_Stage1_Handover.md" = "22d2d0ed5e8dfcb9c9aa1fec0b812303eb02fe9344924105d867048266c9b25a"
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

# --- Step 4: Mirror to GDrive & Git Add / Commit / Push ---
Write-Host "=== [Step 4/4] Mirror to GDrive & Git Add / Commit / Push ===" -ForegroundColor Cyan
if (Test-Path -LiteralPath $GDriveRoot) {
    $pushArgs = @(
        $localGsrDir, $GDriveRoot, "/E", "/XO", "/R:2", "/W:2",
        "/XD", ".git", ".venv", "__pycache__", "raw_data", "downloads", "_DEPRECATED_*",
        "/XF", "*.zip", "*.7z", "*.gdoc", "*.gsheet", "*.gslides",
               "*M1-No Session*.csv", "is_2015_2021_opportunity_ledger_*.csv", "oos_2022_2026_opportunity_ledger_*.csv", "*opportunity_ledger*.csv",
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
        Write-Host "Successfully pushed GSR-2026W51 canonical assets to origin/main." -ForegroundColor Green
    }
} finally {
    Pop-Location
}
