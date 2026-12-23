# GSR-2027W01 Stage 1 Profile Report (Executed Local M1 Pro)

- **Generated UTC**: `2026-12-21T20:27:41Z` (Runtime: `466.18s`, `chunksize=2,000,000`, `float64`, Zero Downsampling)
- **OOS Lock**: `oos_locked: true` (`oos_rows_inspected: 0`, `AUDJPY` 2022–2026 100% Untouched)
- **Manifest JSON**: `stage1_to_stage2_handover_manifest_gsr_2027w01.json` (SHA256: `1e8fe4e357a8a83e94cc22d9aaba7aebc64e582cfc396236fc5958aae1e72cfd`)

## 1. Track A (`GSR-CROSSLL-001` — BO Mainline: AUDJPY 3-Currency Lead-Lag)
- **Ledger**: `C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv` (`149,409` rows, SHA256: `d84d1869779e32fb9b815c86f8e5a33e1097b8ec55fad4f02ef2dc54b381c28c`)
- **Evaluation Grid M1 Bars**: `2,614,638` | **Zero-Tick-60s Excluded (Any of 3)**: `14,296` (AUDJPY `185` / USDJPY `8,414` / EURUSD `6,774`)
- **Valid 3-Currency Sync Bars**: `2,600,281` | **Raw Prefilter**: `218,902` | **Cooldown Excluded**: `69,493` | **Final IS Candidates**: `149,409`
- **6m Continuity (`has_t_plus_1_and_6_bars=True`)**: `148,944` / `149,409`
- **By Direction**: `{'BUY': 75008, 'SELL': 74401}` | **By Year**: `{'2015': 23833, '2016': 18526, '2017': 19593, '2018': 20680, '2019': 19839, '2020': 23309, '2021': 23629}`

## 2. Track B (`GSR-FXVOL-001` — FX Contrast: M15 Parkinson Compression Breakout, 50,000 JPY)
- **Ledger**: `C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_fxvol001_gsr_2027w01.csv` (`11,495` rows, SHA256: `cf4977f654d8ea6d5745faca0668834ca48e51054977bf1ab8b50a2750cad4c7`)
  - `AUDJPY`: M15 bars=`174,524`, candidates=`2,482` (viewed_band_clean=True: `2,482`, False: `0`)
  - `EURUSD`: M15 bars=`174,523`, candidates=`5,526` (viewed_band_clean=True: `5,524`, False: `2`)
  - `USDJPY`: M15 bars=`174,521`, candidates=`3,487` (viewed_band_clean=True: `3,279`, False: `208`)
