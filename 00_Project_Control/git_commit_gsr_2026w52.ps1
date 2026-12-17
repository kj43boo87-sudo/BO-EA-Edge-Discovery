[CmdletBinding()]
param(
    [string]$LocalRepo  = "C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery",
    [string]$GDriveRoot = "G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告",
    [string]$CommitMsg  = "GSR-2026W52: Finalize GSR-VOLBRK-001 all-3-symbol REJECT (OOS intact), EPS=1e-9 rule, Aegis audit & INDEX update",
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# --- M1 Pro Path & Environment Safety Guard ---
if ($LocalRepo -match "kj43b\\Desktop") {
    throw "Deprecated path detected ($LocalRepo). Use M1 Pro canonical path: C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery"
}
if (-not (Test-Path -LiteralPath (Join-Path $LocalRepo ".git"))) {
    throw ".git directory not found in $LocalRepo (User: $env:USERNAME)"
}
Write-Host "=== [M1 Pro] Repo: $LocalRepo | User: $env:USERNAME | DryRun: $DryRun ===" -ForegroundColor Cyan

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

$localGsrDir = Join-Path $LocalRepo "Gemini側必勝調査報告"
if (-not (Test-Path -LiteralPath $localGsrDir)) {
    New-Item -ItemType Directory -Path $localGsrDir -Force | Out-Null
}

# --- Step 0: Enforce .gitignore & Git LF Line-Ending Rules ---
$gitignorePath = Join-Path $LocalRepo ".gitignore"
$requiredIgnores = @(
    "# --- GSR-2026W52 M1 Pro Mandatory Exclusions ---",
    "*.zip",
    "*.7z",
    "*.gdoc",
    "*.gsheet",
    "*.gslides",
    "*M1-No Session*.csv",
    "*TICK-No Session*.csv",
    "is_2015_2021_opportunity_ledger_*.csv",
    "oos_2022_2026_opportunity_ledger_*.csv",
    "*opportunity_ledger*.csv",
    "_DEPRECATED_*/",
    "**/_DEPRECATED_*/",
    "_archived_*/",
    "**/_archived_*",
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

# --- Step 1: Isolate Old Cloud Provisional Manifest (d4d91311...) -> _DEPRECATED_GSR2026W52 ---
Write-Host "=== [Step 1/5] Isolate Provisional spark_audit_handover_manifest_gsr_2026w52.json -> _DEPRECATED_GSR2026W52 ===" -ForegroundColor Cyan
$oldManifestHashPrefix = "d4d91311"
foreach ($s2Dir in @(
    (Join-Path $localGsrDir "機会台帳突合＆IS統計・Plateau検証"),
    (Join-Path $GDriveRoot  "機会台帳突合＆IS統計・Plateau検証")
)) {
    if (-not (Test-Path -LiteralPath $s2Dir)) { continue }
    $mPath = Join-Path $s2Dir "spark_audit_handover_manifest_gsr_2026w52.json"
    if (Test-Path -LiteralPath $mPath) {
        $mh = (Get-FileHash -LiteralPath $mPath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($mh.StartsWith($oldManifestHashPrefix)) {
            $depDir = Join-Path $s2Dir "_DEPRECATED_GSR2026W52"
            if ($DryRun) {
                Write-Host "[DryRun] Would isolate old provisional manifest ($($mh.Substring(0,12))...) -> $depDir" -ForegroundColor Yellow
            } else {
                if (-not (Test-Path -LiteralPath $depDir)) { New-Item -ItemType Directory -Path $depDir -Force | Out-Null }
                Move-Item -LiteralPath $mPath -Destination (Join-Path $depDir "spark_audit_handover_manifest_gsr_2026w52_provisional_d4d91311.json") -Force
                Write-Host "[ISOLATED] Provisional manifest -> _DEPRECATED_GSR2026W52" -ForegroundColor DarkYellow
            }
        }
    }
}

# --- Step 2: Pull Lightweight Canonical Assets (GDrive -> M1 Pro Local Repo) ---
Write-Host "=== [Step 2/5] Pull Lightweight Canonical Assets (GDrive -> Local Repo) ===" -ForegroundColor Cyan
if (Test-Path -LiteralPath $GDriveRoot) {
    $pullArgs = @(
        $GDriveRoot, $localGsrDir, "/E", "/XO", "/R:2", "/W:2",
        "/XD", ".git", ".venv", "__pycache__", "raw_data", "downloads", "_DEPRECATED_*", "_archived_*",
        "/XF", "*.zip", "*.7z", "*.gdoc", "*.gsheet", "*.gslides",
               "*M1-No Session*.csv", "*TICK-No Session*.csv", "*opportunity_ledger*.csv",
               "*row_level*.csv", "*full_rows*.csv", "*all_trades_raw*.csv",
               "_DEPRECATED_*", "_archived_*", "* (*).*"
    )
    if ($DryRun) { $pullArgs += "/L" }
    $prevPref = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    & robocopy @pullArgs | Out-Null
    $rc = $LASTEXITCODE
    $ErrorActionPreference = $prevPref
    if ($rc -ge 8) { throw "Robocopy (Pull) failed with exit code $rc" }
    Write-Host "Pull completed (robocopy exit code: $rc)." -ForegroundColor Green
}

# --- Step 3: Byte-Identical 3-Location Sync for GSR-2027W01 Handover ---
Write-Host "=== [Step 3/5] Byte-Identical 3-Location Sync (Handover Single SHA256 Enforcement) ===" -ForegroundColor Cyan
$handoverName = "GSR-202612-W3-FRI_Stage3_to_Next_Monday_Stage1_Handover.md"
$ctrlHandover = Join-Path (Join-Path $LocalRepo "00_Project_Control") $handoverName
$st3Handover  = Join-Path (Join-Path $localGsrDir "執行監査・週次総括・Git資産整理") $handoverName
$st1Handover  = Join-Path (Join-Path $localGsrDir "トレード手法の市場調査＆データ点検") $handoverName

if (Test-Path -LiteralPath $ctrlHandover) {
    $h0 = (Get-FileHash -LiteralPath $ctrlHandover -Algorithm SHA256).Hash.ToLowerInvariant()
    if (-not $DryRun) {
        Copy-Item -LiteralPath $ctrlHandover -Destination $st3Handover -Force
        Copy-Item -LiteralPath $ctrlHandover -Destination $st1Handover -Force
        Write-Host "[SYNC] Byte-identical handover synced to 3 locations (SHA256: $($h0.Substring(0,12))...)" -ForegroundColor Green
    } else {
        Write-Host "[DryRun] Would sync $handoverName (SHA256: $($h0.Substring(0,12))...) to Stage3 & Stage1." -ForegroundColor Yellow
    }
}

# --- Step 4: Canonical SHA256 Auto-Verification (All 11+ Confirmed Files) ---
Write-Host "=== [Step 4/5] Canonical SHA256 Spot Check (GSR-2026W52) ===" -ForegroundColor Cyan
$expectedHashes = @{
    "MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md"                        = "0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9"
    "GSR-2026W51_decision.md"                                    = "fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551"
    "profile_market_structure_gsr_2026w52_v1_0.py"               = "48f754366757e1230e13ddd328c74ddcbbb4e3e74b537d52597f40f79623b9ba"
    "stage1_to_stage2_handover_manifest_gsr_2026w52.json"        = "fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820"
    "GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md"             = "17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4"
    "HANDOVER_GSR_2026W52_STAGE1.md"                             = "d1bf1276b6cbe6f4a1ec2e3bfd452a7ddfd60b5ab89c5ca375418e26a3d31290"
    "evaluate_stage2_gsr_volbrk001_gsr_2026w52_v1_0.py"          = "db5c4c3f8dc81c15d99b18a404037abe9c37e6817573c53b46ed9c933d61b186"
    "stage2_results_summary_gsr_2026w52.json"                    = "8a5f6b9f197bc08af121930d03a921cef4ec1ffa9e34a25821bfc18d3d50b3a1"
    "stage2_192cell_plateau_gsr_2026w52.csv"                     = "127286650906a912891cb226b48d37a7da23fd21290284423c18408966d87473"
    "stage2_disjoint_marginals_gsr_2026w52.csv"                  = "492e7e71dfda313a93de02af5c4121c2030b4c0e2125834d0582b45a7c324890"
    "stage2_friction_and_wf_gsr_2026w52.csv"                     = "b9f6824e55289fd813e09e544329905a2df51bec585817860d62e020143a2002"
    "spark_audit_handover_manifest_gsr_2026w52.json"             = "22c953e65e4e586c74c1f679d9bcb8b710f3bb53b0e37b015d648211e7c5e6d3"
    "GSR-2026W52_decision.md"                                    = "94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170"
    "GSR-2026W52_Executive_Audit_and_Weekly_Summary_2026-12-18.md" = "5aabc92255cf16e79cb5d83d9fd6ec8db66143dacdd673e60862118fbb175241"
    "GSR-202612-W3-FRI_Stage3_to_Next_Monday_Stage1_Handover.md" = "06723f6801572a19d452631093b106f9ae6a0c357d290657242065d89b75c773"
    "01_過去棄却ログ・失敗事例集.md"                             = "6160bfb5c0aa9d0a656f4e2255f58c73999c05524dd6342aafab63518df5cdf3"
}
foreach ($name in $expectedHashes.Keys) {
    $found = Get-ChildItem -LiteralPath $LocalRepo -Filter $name -Recurse -File -ErrorAction SilentlyContinue |
        Where-Object { $_.FullName -notmatch "_DEPRECATED_|_archived_" } | Select-Object -First 1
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

# --- Step 5: Mirror to GDrive & Git Config (LF) / Add / Commit / Push ---
Write-Host "=== [Step 5/5] Mirror to GDrive & Git LF Enforcement / Push ===" -ForegroundColor Cyan
if (Test-Path -LiteralPath $GDriveRoot) {
    $pushArgs = @(
        $localGsrDir, $GDriveRoot, "/E", "/XO", "/R:2", "/W:2",
        "/XD", ".git", ".venv", "__pycache__", "raw_data", "downloads", "_DEPRECATED_*", "_archived_*",
        "/XF", "*.zip", "*.7z", "*.gdoc", "*.gsheet", "*.gslides",
               "*M1-No Session*.csv", "*TICK-No Session*.csv", "*opportunity_ledger*.csv",
               "*row_level*.csv", "*full_rows*.csv", "*all_trades_raw*.csv",
               "_DEPRECATED_*", "_archived_*", "* (*).*"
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
    Invoke-GitSafe @("config", "core.eol", "lf")
    Invoke-GitSafe @("config", "core.safecrlf", "false")
    Invoke-GitSafe @("status", "--short")

    if ($DryRun) {
        Write-Host "[DryRun] Completed safely. Run without -DryRun to commit and push to origin/main." -ForegroundColor Yellow
        return
    }

    Invoke-GitSafe @("add", "-A")
    $stagedBlocked = (& git diff --cached --name-only 2>$null) | Where-Object {
        $_ -match "\.(zip|7z|gdoc|gsheet|gslides)$" -or
        $_ -match "M1-No Session|TICK-No Session" -or
        $_ -match "opportunity_ledger" -or
        $_ -match "_DEPRECATED_|_archived_" -or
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
        Write-Host "Successfully pushed GSR-2026W52 canonical assets to origin/main." -ForegroundColor Green
    }
} finally {
    Pop-Location
}
