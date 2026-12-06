# HANDOVER_GSR_2026W50_STAGE1 — 第1工程→第2工程 引き継ぎ書（ローカル全量実測確定版）

- **案件ID**: `GSR-2026W50` / **対象候補**: `GSR-LDNFIX-002`
- **実行日時 (JST)**: `2026-11-30T05:35:55+09:00`
- **スクリプト**: `profile_market_structure_gsr_2026w50_v1_0.py` (v1.0.0, SHA256: `3112339fe5a0d04bd2abc2ee4140eb920ed2a6adba6f4ffeffe99c7a3227f213`)
- **OOS遮断状態**: `oos_locked: true`（EURUSD / GBPUSD の `2022-01-01+` を読み込み段階で物理スキップ）
- **Label-Free純度**: 勝敗・損益・未来リターン列ゼロ（物理削除済）

## 1. Gate 1 入力原本SHA256＆W49台帳完全突合結果
| 対象ファイル | Bytes | SHA256 | 照合ステータス |
| :--- | ---: | :--- | :--- |
| EURUSD Raw M1 | 258,932,307 | `029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d` | **EXACT_MATCH** |
| GBPUSD Raw M1 | 258,199,124 | `05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803` | **EXACT_MATCH** |
| W49 Reference Ledger | 1,760,257 | `0272871721a3e96b6ace75afaa72e13708c8d398355a2cc971459d8cdec1a1c1` | **EXACT_MATCH** |

- **W49 `GSR-LDNFIX-001` 突合アサーション**: EURUSD `1127`行（差分 `0`件 / `100%_EXACT_MATCH`）、GBPUSD `1157`行（差分 `0`件 / `100%_EXACT_MATCH`）

## 2. `GSR-LDNFIX-002` 専用台帳出力確定サマリー
- **出力ファイル**: `is_2015_2021_opportunity_ledger_gsr_ldnfix002_gsr_2026w50.csv` (SHA256: `cfd410194260634a5f87735f1f61b3562d32ea6bf32211e3737c761bd566a253`, 628,824 bytes, 総行数 `2284` 行)
- **同時発火営業日数 (`is_dual_pair_same_day == True`)**: `754` 日
- **通貨別内訳**: `{"EURUSD": {"total_rows": 1127, "continuity_pass_rows": 1127, "dst_breakdown": {"BST": 667, "GMT": 460}, "direction_breakdown": {"BUY": 609, "SELL": 518}, "grade_breakdown": {"NONE": 446, "PURE_STRONG": 420, "WEAK_SUB": 261}, "is_month_end_true_rows": 52, "is_dual_pair_same_day_rows": 754, "nan_counts": {"z_vwap_15m": 0, "w_twap_5m_ratio": 0, "cross_corr_15m_eur_gbp": 1}}, "GBPUSD": {"total_rows": 1157, "continuity_pass_rows": 1157, "dst_breakdown": {"BST": 657, "GMT": 500}, "direction_breakdown": {"BUY": 583, "SELL": 574}, "grade_breakdown": {"PURE_STRONG": 462, "NONE": 439, "WEAK_SUB": 256}, "is_month_end_true_rows": 60, "is_dual_pair_same_day_rows": 754, "nan_counts": {"z_vwap_15m": 0, "w_twap_5m_ratio": 0, "cross_corr_15m_eur_gbp": 0}}}`

## 3. 行単位除外監査ログ
- **ファイル**: `exclusions_log_gsr_2026w50.csv` (SHA256: `f1074bf6fe179230ee82fe3fd0218f1ddd31ca8ebeb1666abf96ff0d1faab04b`, 23 行, 理由別: `{'MISSING_SIGNAL_BAR_HOLIDAY_OR_GAP': 22, 'MISSING_ATR_HISTORY': 1}`)
