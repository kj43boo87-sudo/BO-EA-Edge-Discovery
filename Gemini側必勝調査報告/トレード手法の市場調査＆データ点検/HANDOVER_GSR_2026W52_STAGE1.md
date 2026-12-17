# HANDOVER: GSR-2026W52 Stage 1 -> Stage 2 (`GSR-VOLBRK-001`)

- **Case ID**: `GSR-2026W52` / **Candidate**: `GSR-VOLBRK-001` / **Parent**: `root`
- **Status**: `STAGE1_COMPLETE_READY_FOR_STAGE2_IS_ONLY`
- **Generated UTC**: `2026-12-14T08:37:52Z`
- **OOS Lock**: `oos_locked: true` (`oos_rows_inspected: 0`)
- **Label-Free Purity**: `VERIFIED` (zero future price or outcome columns in ledger)

## Verified Artifact Hashes (SHA256)
- `is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv` (Local NVMe, excluded from Git/Drive sync): `ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c`
- `stage1_to_stage2_handover_manifest_gsr_2026w52.json`: `fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820`
- `GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md`: `17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4`

## Stage 2 Next Actions (IS 2015-2021 Only)
1. Load local ledger CSV and verify SHA256 against `stage1_to_stage2_handover_manifest_gsr_2026w52.json`.
2. Join `Open[t+1]` and `Open[t+6]` strictly within IS 2015-2021 to evaluate `BO_STANDARD` (5m expiry, Payoff 1.85, BE 54.0541%).
3. Run Plateau / sensitivity analysis over `c_vol_prev`, `breakout_to_atr_ratio`, `tick_spread_median_60s`, and `tick_accel_ratio_15s`.
4. Do NOT open OOS (2022-2026) until Stage 2 IS passes all 5 gates and receives Master Director authorization.
