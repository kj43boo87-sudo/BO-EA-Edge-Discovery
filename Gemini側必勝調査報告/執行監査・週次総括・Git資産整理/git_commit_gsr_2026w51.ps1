[CmdletBinding()]
param(
    [string]$LocalRepo  = "C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery",
    [string]$GDriveRoot = "G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告",
    [string]$CommitMsg  = "GSR-2026W51: Record GSR-LDNFIX-002 One-Shot OOS FAIL (permanent freeze), Stage2 isolation, weekly audit & INDEX v1.2",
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

# --- Step 1: Non-Destructive Isolation of Stage 2 Cloud Provisional Files (05:50-05:55 JST) -> _DEPRECATED_GSR2026W51 ---
Write-Host "=== [Step 1/5] Isolate Stage 2 Provisional Files -> _DEPRECATED_GSR2026W51 ===" -ForegroundColor Cyan
$stage2Roots = @(
    (Join-Path $localGsrDir "機会台帳突合＆IS統計・Plateau検証"),
    (Join-Path $GDriveRoot  "機会台帳突合＆IS統計・Plateau検証")
)
$canonicalVerifierHash = "011298bbf7f3a29c98069bdf9a54a44806919e54ce9daa3538ff0621ec18582f"
$canonicalStandHash    = "9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43"

foreach ($s2Dir in $stage2Roots) {
    if (-not (Test-Path -LiteralPath $s2Dir)) { continue }
    $depDir = Join-Path $s2Dir "_DEPRECATED_GSR2026W51"
    $toIsolate = @()

    # 1) Legacy provisional CSVs containing "unknown"
    foreach ($legacyCsv in @("oos_ldnfix002_yearly_and_bst_gmt_matrix_gsr_2026w51.csv", "oos_ldnfix002_disjoint_slices_and_wmr_path_gsr_2026w51.csv")) {
        $p = Join-Path $s2Dir $legacyCsv
        if (Test-Path -LiteralPath $p) { $toIsolate += (Get-Item -LiteralPath $p) }
    }
    # 2) Old standalone CSV if hash differs from 19:19 confirmed version
    $pStand = Join-Path $s2Dir "oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv"
    if (Test-Path -LiteralPath $pStand) {
        $h = (Get-FileHash -LiteralPath $pStand -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($h -ne $canonicalStandHash) { $toIsolate += (Get-Item -LiteralPath $pStand) }
    }
    # 3) Old verifier script if hash differs from 19:19 confirmed version
    $pPy = Join-Path $s2Dir "gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py"
    if (Test-Path -LiteralPath $pPy) {
        $h = (Get-FileHash -LiteralPath $pPy -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($h -ne $canonicalVerifierHash) { $toIsolate += (Get-Item -LiteralPath $pPy) }
    }
    # 4) Old 5,915 B manifest JSON
    $pJson = Join-Path $s2Dir "spark_audit_handover_manifest_gsr_2026w51.json"
    if (Test-Path -LiteralPath $pJson) {
        $item = Get-Item -LiteralPath $pJson
        if ($item.Length -lt 6100) { $toIsolate += $item }
    }

    if ($toIsolate.Count -gt 0) {
        if (-not $DryRun -and -not (Test-Path -LiteralPath $depDir)) {
            New-Item -ItemType Directory -Path $depDir -Force | Out-Null
        }
        foreach ($f in $toIsolate) {
            $dest = Join-Path $depDir $f.Name
            if ($DryRun) {
                Write-Host "[DryRun] Would isolate $($f.FullName) -> $dest" -ForegroundColor Yellow
            } else {
                Move-Item -LiteralPath $f.FullName -Destination $dest -Force
                Write-Host "[ISOLATED] $($f.Name) -> _DEPRECATED_GSR2026W51" -ForegroundColor DarkYellow
            }
        }
    }
}

# --- Step 2: Pull Lightweight Canonical Assets (GDrive -> Local Repo, Excluding Heavy, _DEPRECATED_*, and "* (*).*") ---
Write-Host "=== [Step 2/5] Pull Lightweight Canonical Assets (GDrive -> Local Repo) ===" -ForegroundColor Cyan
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

# --- Step 3: Byte-Identical 3-Location Sync for W52 Handover Document ---
Write-Host "=== [Step 3/5] Byte-Identical 3-Location Sync (Handover Single SHA256 Enforcement) ===" -ForegroundColor Cyan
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

# --- Step 4: Canonical SHA256 Verification (GSR-2026W51 Single Source of Truth) ---
Write-Host "=== [Step 4/5] Canonical SHA256 Spot Check (GSR-2026W51) ===" -ForegroundColor Cyan
$expectedHashes = @{
    "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"                        = "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9"
    "profile_market_structure_gsr_2026w51_v1_0.py"               = "ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0"
    "stage1_to_stage2_handover_manifest_gsr_2026w51.json"        = "5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728"
    "exclusions_log_gsr_2026w51.csv"                             = "f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577"
    "gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py"          = "011298bbf7f3a29c98069bdf9a54a44806919e54ce9daa3538ff0621ec18582f"
    "oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv"     = "9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43"
    "oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv"   = "8a3f004603ac4e30996dd48bb154c5111214c49b2cd069a85abea39e8e034976"
    "GSR-2026W51_Stage2_LDNFIX002_OOS_Report.md"                 = "68fb1c088ae3c78bf5e0cc5d17d4bfe2ecc478f18de810001fb0063066cc98ff"
    "GSR-2026W51_decision.md"                                    = "fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551"
    "GSR-2026W51_Executive_Audit_and_Weekly_Summary_2026-12-11.md" = "4051275d7babd13f02e071a1603e97bb8fc8cc2bb65272c2a4a3c114d2504c88"
    "GSR-202612-W2-FRI_Stage3_to_Next_Monday_Stage1_Handover.md" = "d67fa30619c0316bcce38e359cadf4a9f86f2a566da6c9167c9fa3ee657e8af6"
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

$mCanon = Get-ChildItem -LiteralPath $LocalRepo -Filter "spark_audit_handover_manifest_gsr_2026w51.json" -Recurse -File -ErrorAction SilentlyContinue |
    Where-Object { $_.FullName -notmatch "_DEPRECATED_" -and $_.Length -ge 6100 } | Select-Object -First 1
if ($null -ne $mCanon) {
    $mHash = (Get-FileHash -LiteralPath $mCanon.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    Write-Host "[LIVE] $($mCanon.Name) ($($mCanon.Length) B) SHA256: $mHash" -ForegroundColor Cyan
}

# --- Step 5: Mirror to GDrive & Git Add / Commit / Push ---
Write-Host "=== [Step 5/5] Mirror to GDrive & Git Add / Commit / Push ===" -ForegroundColor Cyan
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
