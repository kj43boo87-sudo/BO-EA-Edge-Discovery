# GSR-2026W52 Stage 1 Profile Report: `GSR-VOLBRK-001` (Executed Local M1 Pro)

- **Generated UTC**: `2026-12-14T08:37:52Z`
- **Execution Status**: `EXECUTED_LOCAL_M1_PRO` (Runtime: `436.69s`, `chunksize=2000000`, `float64`, Zero Downsampling)
- **IS Period**: `2015-01-01 00:00:00 UTC` ～ `2021-12-31 23:59:59 UTC` (`oos_locked: true`, `oos_rows_inspected: 0`)
- **Opportunity Ledger**: `C:\GSR_EdgeDiscovery\data\ledgers\is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv` (`93,977` rows, `28,080,301` bytes, SHA256: `ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c`)
- **Manifest JSON**: `stage1_to_stage2_handover_manifest_gsr_2026w52.json` (SHA256: `fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820`)

## 1. Per-Symbol Summary (M1 Compression-Breakout + 60s Tick Enrichment)

| Symbol | M1 IS Bars | Raw Breakouts | Viewed-Band Excluded | Final IS Candidates | Tick Coverage | Median Spread 60s (pips) | Median Tick Count 60s | Median Accel 15s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| AUDJPY | 2,614,638 | 43,866 | 0 | 26,345 | 26,342 / 26,345 | 0.7000 | 50.0 | 0.966 |
| EURUSD | 2,610,900 | 56,903 | 829 | 34,055 | 34,048 / 34,055 | 0.3000 | 46.0 | 1.000 |
| USDJPY | 2,608,784 | 55,827 | 275 | 33,577 | 33,577 / 33,577 | 0.3000 | 40.0 | 1.000 |

## 2. Tick Format & Seam Continuity Audit

### AUDJPY
- Active IS Tick Files: `2` / `2` (OOS-Locked Skipped: `0`, Total IS Ticks Evaluated: `199,823,466`, Seam Duplicates Removed: `73`, OOS Rows Inspected: `0`)
  - `2026.10.15AUDJPY(2)-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2015-01-01T22:00:02.966000+00:00` ～ `2019-12-31T21:59:46.986000+00:00`, IS ticks=`141,877,874`, early_oos_stop=`False`
  - `2026.10.15AUDJPY-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2019-12-29T22:02:45.163000+00:00` ～ `2021-12-31T21:59:56.124000+00:00`, IS ticks=`57,945,592`, early_oos_stop=`True`
### EURUSD
- Active IS Tick Files: `2` / `2` (OOS-Locked Skipped: `0`, Total IS Ticks Evaluated: `195,648,875`, Seam Duplicates Removed: `0`, OOS Rows Inspected: `0`)
  - `2026.10.15EURUSD(2)-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2015-01-01T22:00:01.413000+00:00` ～ `2019-12-31T21:59:57.829000+00:00`, IS ticks=`145,998,651`, early_oos_stop=`False`
  - `2026.10.15EURUSD(3)-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2019-12-29T22:03:26.782000+00:00` ～ `2021-12-31T21:59:56.170000+00:00`, IS ticks=`49,650,224`, early_oos_stop=`True`
### USDJPY
- Active IS Tick Files: `2` / `2` (OOS-Locked Skipped: `0`, Total IS Ticks Evaluated: `159,772,340`, Seam Duplicates Removed: `27`, OOS Rows Inspected: `0`)
  - `2026.12.14USDJPY(2)-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2015-01-01T22:00:03.297000+00:00` ～ `2019-12-31T21:59:43.368000+00:00`, IS ticks=`120,544,977`, early_oos_stop=`False`
  - `2026.10.15USDJPY-TICK-No Session.csv`: cols=`['DateTime', 'Bid', 'Ask', 'Volume']`, fmt=`%Y%m%d %H:%M:%S.%f`, IS range=`2019-12-29T22:00:08.734000+00:00` ～ `2021-12-31T21:59:56.151000+00:00`, IS ticks=`39,227,363`, early_oos_stop=`True`
