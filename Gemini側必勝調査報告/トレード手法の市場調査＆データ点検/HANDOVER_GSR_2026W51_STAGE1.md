# HANDOVER_GSR_2026W51_STAGE1 — 第1工程→第2工程 引き継ぎ書（ローカル全量実測確定版）

- **案件ID**: `GSR-2026W51` / **対象候補**: `GSR-LDNFIX-002`（One-Shot OOS 初回開封）
- **実行日時 (JST)**: `2026-12-09T01:14:15+09:00`
- **スクリプト**: `profile_market_structure_gsr_2026w51_v1_0.py` (v1.0.0, SHA256: `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0`)
- **Label-Free純度**: 勝敗・損益・未来リターン列ゼロ（物理削除済）

## 1. Gate 1 入力5ファイル SHA256完全照合結果
| 対象ファイル | Bytes | SHA256 | 照合状態 |
| :--- | ---: | :--- | :--- |
| EURUSD Raw M1 | 258,932,307 | `029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d` | **EXACT_MATCH** |
| GBPUSD Raw M1 | 258,199,124 | `05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803` | **EXACT_MATCH** |
| W50 IS Reference Ledger | 628,824 | `cfd410194260634a5f87735f1f61b3562d32ea6bf32211e3737c761bd566a253` | **EXACT_MATCH** |
| W50 Final Decision | 9,378 | `58e08cf66dfaf86a6914c5b9f012924ff8c011e007c635b13f851064fa9860e4` | **EXACT_MATCH** |
| W50->W51 Handover | 3,862 | `850fa9e818ddc8b6e66c3f3781f74a8c7bddc3d90f267ecba0439124e661979a` | **EXACT_MATCH** |

## 2. `GSR-LDNFIX-002` One-Shot OOS 専用台帳確定サマリー
- **出力ファイル**: `oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv` (SHA256: `aa808f341433f5405d713f4e02a4b4d6811698d2706fe0dc31a6c7c0b0c8f6eb`, 407,196 bytes, 総行数 `1439` 行)
- **OOS対象期間**: `2022-01-03` 〜 `2026-10-14` / **同時発火日数**: `482` 日
- **通貨別内訳**: `{"EURUSD": {"total_rows": 728, "continuity_pass_rows": 728, "date_range": ["2022-01-03", "2026-10-14"], "dst_breakdown": {"BST": 429, "GMT": 299}, "direction_breakdown": {"SELL": 375, "BUY": 353}, "grade_breakdown": {"NONE": 271, "PURE_STRONG": 253, "WEAK_SUB": 204}, "w_twap_5m_is_fixed_bin_breakdown": {"Q1": 360, "Q2": 205, "Q3": 104, "Q4": 59}, "is_month_end_true_rows": 41, "is_dual_pair_same_day_rows": 482, "nan_counts": {"z_vwap_15m": 0, "w_twap_5m_ratio": 0, "cross_corr_15m_eur_gbp": 0}}, "GBPUSD": {"total_rows": 711, "continuity_pass_rows": 711, "date_range": ["2022-01-03", "2026-10-14"], "dst_breakdown": {"BST": 430, "GMT": 281}, "direction_breakdown": {"BUY": 361, "SELL": 350}, "grade_breakdown": {"NONE": 261, "PURE_STRONG": 237, "WEAK_SUB": 213}, "w_twap_5m_is_fixed_bin_breakdown": {"Q1": 366, "Q2": 183, "Q3": 89, "Q4": 73}, "is_month_end_true_rows": 42, "is_dual_pair_same_day_rows": 482, "nan_counts": {"z_vwap_15m": 0, "w_twap_5m_ratio": 0, "cross_corr_15m_eur_gbp": 0}}}`

## 3. Label-Free 共変量シフト事前診断（IS 2015–2021 vs OOS 2022–2026）
### EURUSD (IS n=1127 vs OOS n=728)
- BUY比率: IS `0.540373` → OOS `0.48489` (`-5.55` pp)
- BST比率: IS `0.591837` → OOS `0.589286` (`-0.26` pp)
- `w_twap_5m_ratio > 0.470` (Q4帯) 出現率: IS `0.248447` → OOS `0.081044` (`-16.74` pp)
| 特徴量 | IS中央値 (IQR) | OOS中央値 (IQR) | 変化率 (%) |
| :--- | :--- | :--- | ---: |
| `atr14_pips` | 2.95 (1.3643) | 2.6214 (1.503575) | -11.14% |
| `pre_15m_range_pips` | 14.1 (8.2) | 12.35 (8.4) | -12.41% |
| `move15m_atr` | 2.9406 (2.08545) | 2.8803 (1.822) | -2.05% |
| `w_twap_5m_ratio` | 0.387574 (0.165146) | 0.305963 (0.14717) | -21.06% |
| `phi_urp` | 0.312175 (0.335391) | 0.291866 (0.287013) | -6.51% |

### GBPUSD (IS n=1157 vs OOS n=711)
- BUY比率: IS `0.503889` → OOS `0.507736` (`+0.38` pp)
- BST比率: IS `0.567848` → OOS `0.604782` (`+3.69` pp)
- `w_twap_5m_ratio > 0.470` (Q4帯) 出現率: IS `0.305964` → OOS `0.102672` (`-20.33` pp)
| 特徴量 | IS中央値 (IQR) | OOS中央値 (IQR) | 変化率 (%) |
| :--- | :--- | :--- | ---: |
| `atr14_pips` | 4.1857 (2.0428) | 3.3643 (1.77855) | -19.62% |
| `pre_15m_range_pips` | 20.4 (12.3) | 16.0 (9.65) | -21.57% |
| `move15m_atr` | 3.0365 (2.0432) | 2.8807 (1.70315) | -5.13% |
| `w_twap_5m_ratio` | 0.401515 (0.178844) | 0.299595 (0.144193) | -25.38% |
| `phi_urp` | 0.330408 (0.318482) | 0.303871 (0.298391) | -8.03% |

## 4. 行単位除外監査ログ
- **ファイル**: `exclusions_log_gsr_2026w51.csv` (SHA256: `f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577`, 12 行, 理由別: `{'MISSING_SIGNAL_BAR_HOLIDAY_OR_GAP': 12}`)
