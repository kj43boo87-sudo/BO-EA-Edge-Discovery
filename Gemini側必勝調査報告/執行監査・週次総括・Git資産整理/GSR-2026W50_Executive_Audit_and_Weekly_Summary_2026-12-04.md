# GSR-2026W50 週次統合総括書（GSR-LDNFIX-002 IS全5ゲート完全合格・W51 One-Shot OOS契約・Git正本整理）

🏷️ [TRACE: GSR-202612-W1-FRI | 採用候補（PASS_CANDIDATE：ALL 5 GATES PASS） | GSR-2026W50 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W50; GSR-LDNFIX-002; GSR-202612-W1-WED; GSR-202612-W1-THU-SPARK-REAUDIT; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; spark_audit_handover_manifest_gsr_2026w50.json
record_id: GSR-202612-W1-FRI
session_title: GSR-2026W50 週次統合総括書（2026-12-04）
case_id: GSR-202612-W1-FRI
decision: PASS_CANDIDATE
oos_locked: true
-->

- **作成日**: 2026-12-04 (JST)
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **単一正本基準**: `2026-12-03 14:11:23 JST` ローカル517MB生M1（IS限定）完全実測版（`LOCAL_517MB_IS_ONLY_FULL_VERIFIED`, `unknown` 0件）および Aegis（Spark）独立再監査 `GSR-202612-W1-THU-SPARK-REAUDIT`（`PASS / PASS_CANDIDATE`）。

## 1. 主要実測値サマリー（Payoff 1.85 / BE 54.054054% / 同値LOSE）

| 評価軸 / スライス | $n$ | +0.1p 勝率 / EV | +0.1p $\text{CLB}_{97.5\%,t}$ ($t$) | +0.2p 勝率 ($	ext{CLB}_t$) | +0.3p 勝率 ($	ext{CLB}_t$) | 中央値 | 備考 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **Scheme 1: `EURUSD ALL_POOLED`** | **1,127** | **60.7808%** / +0.1244 | **+0.070170** (+4.50) | **59.7161%** (+0.0503) | **57.8527%** (+0.0166) | **+1.10p** | **一次評価主契約（PASS）** |
| └ EURUSD `BST` / `GMT` | 667 / 460 | 62.07% / 58.91% | +0.0793 / +0.0038 | 60.57% / 58.48% | 58.62% / 56.74% | +1.10p / +1.10p | 両レジーム $	ext{CLB}_t > 0$ |
| └ EURUSD `BUY` / `SELL` | 609 / 518 | 61.08% / 60.42% | +0.0599 / +0.0361 | 59.93% / 59.46% | 58.13% / 57.53% | +1.20p / +0.90p | 方向非対称なし |
| └ EURUSD 最良年2015除外6年計 | 955 | 59.8953% / +0.1081 | +0.048585 (+3.57) | 58.8482% (+0.0292) | >BE | — | 単一年依存ゼロ |
| └ EURUSD `w_twap_5m_ratio` Q1–Q3 / Q4 | 845 / 282 | 65.6/63.8/60.1% / **53.55%** | Q1-3正 / **Q4 -0.1200** | Q4 52.84% | Q4 51.42% | — | **Aegis摘発リスク②** |
| **Scheme 4: 日次クラスタ 2通貨リスク平価** | **1,530日** | EV **+0.114232** | **+0.073083** (+5.45) | EV +0.0997 (+0.0585) | EV +0.0755 (+0.0342) | — | **事前登録副次枠（PASS）** |
| └ 同時発火754日相関（全体 / 同方向626日） | 754 / 626 | $ho=+0.2322$ / $+0.3713$ | 両勝 41.11% / 45.69% | 両敗 22.41% / 24.76% | 両敗 23.08% / 25.40% | — | 同方向両敗24.28%(+0.1p) |
| Scheme 2: `GBPUSD ALL_POOLED` | 1,157 | 59.2913% / +0.0969 | +0.043155 (+3.54) | 58.7727% (+0.0338) | 58.0812% (+0.0207) | +1.30p | **DD 43.15%〜43.35%で失格** |

## 2. 確定11資産 SHA256照合表（4段階確認区分）

| ファイル名 | 確認区分 | 確定SHA256 | 備考 |
| :--- | :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | **現行版確認済み** | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | ガバナンス正本 |
| `profile_market_structure_gsr_2026w50_v1_0.py` | **実行確認済み** | `3112339fe5a0d04bd2abc2ee4140eb920ed2a6adba6f4ffeffe99c7a3227f213` | 第1工程スクリプト |
| `stage1_to_stage2_handover_manifest_gsr_2026w50.json` | **現行版確認済み** | `30c5b0e24c26030ffcd4ca81bcb2c80dd88f02d46d386b0a4020cd987e05bc4f` | 第1工程マニフェスト |
| `exclusions_log_gsr_2026w50.csv` | **実行確認済み** | `f1074bf6fe179230ee82fe3fd0218f1ddd31ca8ebeb1666abf96ff0d1faab04b` | 除外監査ログ（23行） |
| `gsr_2026w50_stage2_ldnfix002_verifier_v1_0.py` | **実行確認済み** | `265ac6ff23d0cb6e2af1be04b38c74521d43c8e04097d3773de86071ab0865b4` | 第2工程スクリプト |
| `is_ldnfix002_standalone_and_portfolio_gsr_2026w50.csv` | **実行確認済み** | `1c4fc0f0a73141d8a32548113962082c43a1b8627a1d60f2be9bf8c677ce1f34` | 第2工程 集計CSV |
| `is_ldnfix002_disjoint_slices_gsr_2026w50.csv` | **実行確認済み** | `413cd216dfbf38e80bb23904f0183d74a5848decd42a408606886c923dbfcca1` | 第2工程 非累積分解CSV |
| `is_ldnfix002_yearly_and_bst_gmt_matrix_gsr_2026w50.csv` | **実行確認済み** | `6df5cfd707b73ba96a910d744c0fe538861c3eab69db2d927f9cf8e580c5db4e` | 第2工程 年次×DST CSV |
| `spark_audit_handover_manifest_gsr_2026w50.json` | **現行版確認済み** | `53f05d245acfc11f54f257262e13f7deea64a8bacc5067833cf289500d7d557b` | `18,671 B` 単一正本 |
| `GSR_LDNFIX_002.mq4` / Antigravity実装 | **未作成（仕様凍結）** | — | W51 One-Shot OOS 合格後に実装GO |

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】

- **ちゃぶ台返し①：WMR 5分窓（15:57:30–16:02:30 London）と `w_twap_5m_ratio` Q4 崩壊の物理的正体**:
  - 2015年2月のWM/Reuters（現WMR）計算方式改定以降、ロンドン16:00フィキシングの計測窓は「前後30秒（1分窓）」から **「15:57:30〜16:02:30 の5分TWAP窓」** へ拡大された。にもかかわらず我々のエントリーは `16:00:00`（窓のど真ん中）である。`w_twap_5m_ratio` が高い Q4（`> 0.470`: 15:55–15:59 の終盤5分に値動きが集中、勝率 `53.55%` へ急落）とは、**「15:57:30 開始のWMR TWAP実需執行が16:00:00時点でも未完了のまま 16:02:30 まで残存し、前半2分間（16:00–16:02）に逆張りポジションを踏み上げる（位相ズレ）」** 現象に他ならない。W51 OOSで事前登録した「前半2分（16:00–16:02）vs 後半3分（16:02–16:05）の分足経路分解」で、もし「16:00–16:02が逆行し16:02–16:05で初めて反転する」構造が観測されれば、次世代モデル（`GSR-LDNFIX-003`）では **「16:00参入ではなく16:02または16:03参入（WMR窓終了直後の純粋リバランス解放）」** という時間位相シフト仮説が劇的な優位性を生む可能性がある。
- **ちゃぶ台返し②：ピーク比 DD 8.95% の錯覚と「序盤破産リスク（Sequence-of-Returns Risk）」**:
  - Scheme 1 のピーク比最大DD `8.95%`（12,900円）は、IS期間2015年（勝率 `65.70%`）という「最初に大勝ちした幸運な順序」に強く依存している。同じ損益系列でも最悪期が運用初月に来れば、初期5万円に対して **`25.8%〜35.8%`** のドローダウン（最大7〜8連敗）を即座に被る。したがってW51 OOSを通過し実運用へ進む際は、「5万円・1,000円固定（1回2%リスク）」ではなく、**初期資本8〜10万円（または1回500円＝1%リスク）へリスク単位を落とすか、ブロックブートストラップ $	ext{MDD}_{95\%}$ に基づくケリー分数（Half/Quarter Kelly）制御** を必須とすべきである。

<!-- RESEARCH_TRACE_END -->
