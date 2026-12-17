# GSR-2026W52 Stage 2 IS Statistical & 192-Cell Disjoint Plateau Report (`GSR-VOLBRK-001`)

- **Generated UTC**: `2026-12-15T21:34:22Z`
- **Execution Status**: `EXECUTED_LOCAL_M1_PRO` (Runtime: `9.35s`)
- **OOS Physical Lock**: `oos_locked=True`, `oos_rows_inspected=0`
- **Filter Audit**: Raw `93977` -> Warmup `0` -> YearGuard `0` -> Viewed `0` -> Fwd `0` -> M1Join `0` -> Final `93977` (Tick Missing: `10`)

## 1. Per-Symbol Baseline, Friction Stress & Gate Summary

| Symbol | n | +0.0p WR% / EV | +0.1p WR% / CLB_t | +0.2p WR% / CLB_t | +0.3p WR% | Half-Spread Ref | 64-Cell CLB>0 (MaxCluster) | Pseudo-Plateau | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|
| AUDJPY | 26345 | 46.1492% / -0.14624 | 45.3597% / -0.172258 | 42.7709% / -0.220158 | 42.0877% | +0.35p: 40.1632% | 0/64 (0) | False | **REJECT** |
| EURUSD | 34055 | 46.5159% / -0.139455 | 45.6879% / -0.164667 | 42.0555% / -0.232 | 39.0134% | +0.15p: 43.6001% | 0/64 (0) | False | **REJECT** |
| USDJPY | 33577 | 47.0382% / -0.129794 | 46.1536% / -0.156167 | 43.0027% / -0.214544 | 42.27% | +0.15p: 44.5037% | 0/64 (0) | False | **REJECT** |

## 2. Yearly Stability (+0.1p) & IS Walk-Forward

### AUDJPY (`years_wr_gt_be_01p`: 0/7, WF Early `45.1735%` vs Late `45.572%`)
- 2015: 45.2231% (n=3496) | 2016: 45.4274% (n=3346) | 2017: 45.6267% (n=3327) | 2018: 44.5191% (n=3868) | 2019: 44.1749% (n=4575) | 2020: 46.6056% (n=3712) | 2021: 46.2074% (n=4021)
### EURUSD (`years_wr_gt_be_01p`: 0/7, WF Early `45.9962%` vs Late `45.2043%`)
- 2015: 46.5946% (n=5550) | 2016: 46.7696% (n=5309) | 2017: 45.648% (n=5262) | 2018: 44.7988% (n=4672) | 2019: 43.9805% (n=5125) | 2020: 46.5559% (n=4152) | 2021: 45.3701% (n=3985)
### USDJPY (`years_wr_gt_be_01p`: 0/7, WF Early `46.5075%` vs Late `45.6965%`)
- 2015: 46.0538% (n=4536) | 2016: 47.0032% (n=4755) | 2017: 46.7831% (n=4694) | 2018: 46.185% (n=4941) | 2019: 44.4837% (n=5665) | 2020: 46.6727% (n=4418) | 2021: 46.2566% (n=4568)
