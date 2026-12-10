🏷️ [TRACE: GSR-202612-W2-WED | OOS_FAIL（ローカル517MB生M1 One-Shot OOS実測確定：Gate 2 / Gate 3 / Gate 5 不合格） | GSR-2026W51 第2工程：GSR-LDNFIX-002 One-Shot OOS（2022–2026）確定レポート]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-2026W50; GSR-202612-W1-FRI; GSR-2026W50_decision.md; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; stage1_to_stage2_handover_manifest_gsr_2026w51.json; oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv; exclusions_log_gsr_2026w51.csv; gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py; spark_audit_handover_manifest_gsr_2026w51.json
record_id: GSR-202612-W2-WED
session_title: GSR-2026W51 第2工程：GSR-LDNFIX-002 One-Shot OOS（2022–2026）確定検証レポート（19:19 JST 同期版）
case_id: GSR-202612-W2-WED
parent_case_id: GSR-2026W51
decision: OOS_FAIL
target_market: EURUSD_M1 / GBPUSD_M1 (BO_STANDARD / London Fixing 16:00 London 5-min expiry)
attachment_file: gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py, GSR-2026W51_Stage2_LDNFIX002_OOS_Report.md, oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv, oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv, spark_audit_handover_manifest_gsr_2026w51.json
part_info: 1/1
timestamp: 2026-12-09 19:19:09 JST
-->

# GSR-2026W51 第2工程：`GSR-LDNFIX-002` One-Shot OOS（2022–2026）確定検証レポート（`LOCAL_OOS_517MB_FULL_VERIFIED`）

- **同期注記**: 本レポートは `2026-12-09 05:55:00 JST` クラウド暫定版から `unknown` 項目をすべて排除し、`2026-12-09 19:19:09 JST` ローカル517MB生M1実行結果（`spark_audit_handover_manifest_gsr_2026w51.json` 6,363 B）と完全同期した単一正本である。

## 1. Gate 1 審査：入力8資産 SHA256完全照合および母数保存則（`PASS`）

- `sha256_all_match: true`（`stage1_py`, `stage1_manifest`, `oos_ledger_csv`, `exclusions_csv`, `w50_decision`, `w50_handover`, `raw_m1_eurusd`, `raw_m1_gbpusd` 全8資産一致）
- OOS対象行数：`1,439` 行（EURUSD `728` + GBPUSD `711` / ユニーク日数 `957` 日 / 同時発火 `482` 日 / 除外 `12` 行）

## 2. One-Shot OOS 主契約・副次契約・参考枠 実測結果（`OOS_FAIL`）

| 契約区分 | $n$ | +0.0p 勝率 / EV | +0.1p 勝率 / EV | +0.1p $\text{CLB}_{97.5\%,t}$ ($t$) | +0.2p 勝率 / EV | +0.3p 勝率 / EV | 中央値 | ピークDD / 初期比DD / $\text{MDD}_{95\%}$ |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Scheme 1: `EURUSD_ALL_POOLED`** | **728** | 56.4560% / +0.0444 | **55.7692%** / +0.0317 | **-0.040245** (+0.8655) | **53.8462%** / -0.0038 | 52.1978% / -0.0343 | +0.60p | **29.6177%** / 55.0% / 72.6451% |
| **Scheme 4: `2通貨リスク平価`** | **957** | EV +0.0313 | EV +0.0120 | **-0.046870** (+0.3998) | EV -0.0093 | EV -0.0315 | — | **35.8346%** / 58.5% / 96.0912% |
| Reference: `GBPUSD_ALL_POOLED` | 711 | 54.8523% / +0.0148 | 53.4459% / -0.0113 | -0.083624 (-0.3052) | 53.0239% / -0.0191 | 52.4613% / -0.0295 | +0.70p | — |

- `+0.2p` 時の `Scheme 1` 最終残高は `47,200円`（純損 `-2,800円`、ピークDD `44.2033%`、初期5万円比 `71.3%`、Boot $\text{MDD}_{95\%}=105.7262\%$）。`Scheme 4` `+0.2p` 最終残高は `41,125円`（純損 `-8,875円`、ピークDD `52.1113%`）。

## 3. 事前登録済み診断サマリー（EURUSD $n=728$ / GBPUSD $n=711$）

1. **夏時間/冬時間 (`BST` vs `GMT`)**: EURUSD `BST`（$n=429$）`+0.1p` `53.3800%`（BE割れ, $\text{CLB}_t=-0.1024$）vs `GMT`（$n=299$）`59.1973%`（$\text{CLB}_t=-0.0179$）。GBPUSD `BST` `51.8605%` vs `GMT` `55.8719%`。
2. **年次分解 (`2022–2026`)**: EURUSD `+0.1p` `57.14% / 59.60% / 56.86% / 50.30% / 55.56%`（`+0.2p` は 2024年 `53.59%`・2025年 `49.10%`・2026年 `52.14%` と3年連続BE割れ、最悪年2025年 `-11,600円` [`+0.1p`] / `-15,300円` [`+0.2p`]）。
3. **`w_twap_5m_is_fixed_bin`（符号反転）**: EURUSD Q1（$n=360$）`53.8889%`、Q2（$n=205$）`51.2195%`、Q3（$n=104$）`64.4231%`、Q4（$n=59$）`67.7966%`（$\text{CLB}_t=+0.0354$）。ISと完全逆転。
4. **WMR 5分計測窓位相ズレ診断**: EURUSD 前半2分（`16:00–16:02`）中央値 `+0.10p`（順行 `50.14%`）vs 後半3分（`16:02–16:05`）中央値 `+0.55p`（順行 `55.36%`）。GBPUSD 前半2分 `0.00p`（`48.80%`）vs 後半3分 `+0.40p`（`52.74%`）。

<!-- RESEARCH_TRACE_END -->
