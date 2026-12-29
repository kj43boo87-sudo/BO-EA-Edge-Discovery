# GSR-2027W05 週次統合総括書（`GSR-FXREG-001 [AUDJPY 単独 M=1]` 厳格 One-Shot OOS 最終審判：`OOS_FAIL_PERMANENT_FREEZE` 確定・KC01 実運用更新・W06 パラダイム転換）

🏷️ [TRACE: GSR-202701-W1-TUE | 最終裁定（OOS_FAIL_PERMANENT_FREEZE 確定・AUDJPY 永久凍結・Aegis W4-SPARK 編入・KC01 初回実運用更新・W06 パラダイム転換） | GSR-2027W05 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W05; GSR-FXREG-001; GSR-2027W05-S1-FXREG001-AUDJPY-OOS; GSR-2027W05-S2-FXREG001-AUDJPY-OOS; GSR-202701-W4-SPARK; GSR-2027W05_decision.md; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0
record_id: GSR-202701-W1-TUE
session_title: GSR-2027W05 週次統合総括書（2026-12-29）
case_id: GSR-202701-W1-TUE
parent_case_id: GSR-2027W05
decision: OOS_FAIL_PERMANENT_FREEZE (GSR-FXREG-001 AUDJPY permanently frozen; AUDJPY 2022-2026 London M30 CONSUMED_VIEWED_EVAL_LOCKED; KC01 updated; W06 paradigm shift mandated)
oos_locked: true (Stage 3 re-locked; USDJPY/EURUSD untouched)
-->

- **作成日**: `2026-12-29 JST`
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **参照公式裁定書**: `GSR-2027W05_decision.md`（SHA-256: `41115737d419acfd56d35543b217c1daecaa13b4e1979ec0a8a271f451396c9d`）
- **参照独立監査**: `GSR-202701-W4-SPARK.md`（Aegis / Spark, `audit_verdict: FAIL`, SHA-256: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`）
- **ローカルGit正本（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w05-stage3-close`・`main be538ef` 非改変・未 Push）
- **OOS 統治状態**: `AUDJPY` 2022–2026 ロンドン M30 帯域 → **`CONSUMED_VIEWED_EVAL_LOCKED`**（不可逆遷移完了）／ `USDJPY`・`EURUSD` OOS → **`UNTOUCHED_LOCKED`**（非接触）

---

## 1. `GSR-2027W05` 全工程総括（厳格 `M = 1` One-Shot OOS 2022–2026）

`GSR-2027W05` は、W04 でオーナー方針A承認（`POLICY_A_APPROVED_2026-12-29_JST`）を得た唯一候補 **`GSR-FXREG-001 [AUDJPY 単独 / PRIMARY_PASS / CONTINUATION / EXIT_B_BE_TRAIL]`** に対し、100% 未開封であった `AUDJPY 2022–2026` ティック・M1 データを用いた **厳格 `M = 1` One-Shot OOS 最終審判** を実施した。

### 1.1 第1工程（Pure Label-Free OOS 構造プロファイリング・コミット `1f2a18e`）要約
- **完全隔離 OOS Parquet 構築**: `C:\GSR_EdgeDiscovery\data\oos_oneshot_audjpy_w05\parquet_oos` へ `AUDJPY` 単独 2022–2026（M1 `1,782,526` 行、Ticks `172,426,814` 行、30 行抽出ビット一致誤差 `0.0`）を構築。既存 IS Parquet 42本および他通貨 OOS（`USDJPY / EURUSD`）は 0 バイト非接触。
- **W04 2021 IS 特徴量再現パリティ**: 全 `154 行 × 67 列` 誤差 **`0.00e+00`**（完全一致）。
- **OOS 機会台帳確定（Pure Label-Free, 禁止ラベル列 `[]`, 2021 ウォームアップ混入 `0` 件）**:
  - `ALL_ACCEPTED = 743` / `BASE_CORE = 734` / `EXCESS_SL_GT_45P = 9` / **`PRIMARY_PASS = 130`** / `SENS10_PASS = 65` / `OUTSIDE_PRIMARY_CORE = 604`。
- **IS vs OOS 共変量シフト**: OOS 期は高ボラ・高金利差レジームへ大きく移行（逆算 SL 調和平均 `16.79p -> 20.28p`, `1.21x`、`ATR14_H1` 支配比率上昇）。

### 1.2 第2工程（フルティック厳密 Bid/Ask 最終審判・コミット `80d0651`）要約
全 `743` 機会 × 2 出口 = **`1,486`** 厳密ティック Bid/Ask 走査（`172,426,814` OOS ティック、`7.966 s`, ピーク合算 RSS `2.6617 GiB`, 最小空き RAM `47.8785 GiB`, 欠損参入 `0`, `breached=False`）を実行した。

| 評価系列 (`AUDJPY` OOS 2022–2026) | `n` | WR (`+0.1p`) | PF | 粗 Mid `E[R]` | `+0.1p E[R]` | `+0.2p E[R]` | `CLB_97.5%(t)` | Mode 1 残高 / DD% | Mode 2-A 残高 / DD% |
|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| **`PRIMARY_PASS` × `EXIT_B`（公式 `M=1`）** | **130** | **34.62%** | **0.902** | `+0.0080` | **`-0.0484`** | **`-0.0533`** | **`-0.2424`** | `46,854円 / 18.15%` | `50,153円 / 6.63%` |
| `SENS10_PASS` × `EXIT_B`（参考） | 65 | 30.77% | 0.676 | `-0.1238` | `-0.1782` | `-0.1829` | `-0.4801` | `44,209円 / 20.13%` | `47,890円 / 9.30%` |
| `BASE_CORE` × `EXIT_B`（参考） | 734 | 34.33% | 0.865 | `-0.0041` | `-0.0703` | `-0.0759` | `-0.1659` | `24,185円 / 61.73%` | `42,291円 / 22.96%` |
| `OUTSIDE_PRIMARY_CORE` × `EXIT_B`（補集合） | 604 | 34.27% | 0.858 | `-0.0067` | `-0.0751` | `-0.0808` | `-0.1779` | `27,331円 / 52.58%` | `42,138円 / 19.51%` |
| `PRIMARY_PASS` × `EXIT_A`（参考） | 130 | 32.31% | 0.886 | `-0.0205` | `-0.0730` | `-0.0779` | `-0.2972` | `45,256円 / 18.98%` | `48,006円 / 8.11%` |

- **W04 2021 IS 実行エンジン再現パリティ**: `BASE_CORE (n=154)` 差 `3.15e-07`、`PRIMARY (n=28)` 差 `2.34e-07`（許容 `<= 1e-5`）→ **PASS**。
- **事前登録 4 条件判定**: 条件 1 (`-0.0484 R`) FAIL / 条件 2 (`-0.2424 R`) FAIL / 条件 3 (`-0.0533 R`) FAIL / 条件 4 (`Mode 1 DD 18.15%, Mode 2-A +153円`) PASS → **`1 / 4` 不合格・`OOS_FAIL_PERMANENT_FREEZE`**。
- **年次・ベイズ・補集合・介入日診断**:
  - 黒字年 **`1 / 5`**（`2022 +0.3428 R` のみ黒字、`2023–2026` は 4 年連続赤字、`2023-03-24` 以降 3年半未回復 DD）。
  - ベイズ事後確率 `P(mu_OOS > 0 | OOS)`: Flat Student-t `31.12%`、`N(0, 0.5^2)` `31.41%`。
  - 補集合 Welch 検定: `delta_er = +0.0267 R`（`Welch t = +0.211`, 片側 `p = 0.4166`）。
  - 日銀介入・円ショック 8 営業日一致: **`0` 件**。

### 1.3 Aegis（Spark）独立性能監査 `GSR-202701-W4-SPARK` の確定所見
1. **偽棄却の完全否定**: 確定 CSV 3 本の全行独立再計算により、母数・損益・逆算 SL 調和平均・実スプレッド税・HAC `t` 値・Mode 1 最終残高が完全一致し、実装バグによる偽棄却の可能性は **ゼロ** と確定。
2. **IS → OOS 崩壊の物理診断**: IS で利益の `85.44%` を稼いだ `SENS10 (z > 0.10)` が `-0.1782 R`（`z = -2.971, p = 0.00297`）へ真っ先に大崩壊しており、W04 `USDJPY` と完全に同一の「H4 伸長 × H1 高ボラでの高値掴み・安値叩き反転」が低金利 IS レジームの終焉とともに `AUDJPY` でも顕在化したと断定。
3. **事後救済抜け道の完全封鎖**: 金曜単独（`+0.4068 R, CLB -0.3709`）、`MID_60_90M`（`+0.1589 R, CLB -0.2318`）、`z in (0.00, 0.10]`（`+0.0814 R, CLB -0.3028`）、Mode 2-A 固定ロット（`+153円`, 年率 `+0.064%`）のすべてについて事後救済を永久禁止。

---

## 2. KC01 知識ベース初回実運用更新 ＆ 全回帰・SHA-256 監査

- **Append-Only 実運用更新（既存 25 枚は 0 バイト不変；オーナー案A承認 `2026-12-29 09:06 JST` により `BO-EUR-005.json` / `FAIL-BO5M-BE-WALL.json` の可変ローリング文書参照 `evidence_refs[1]` のみ削除し、W06 以降の再発を永久防止）**:
  - `knowledge/cards/cases/GSR-FXREG-001-AUDJPY_V2.json`（`supersedes: "GSR-FXREG-001-AUDJPY"`, `OOS_FAIL_PERMANENT_FREEZE`, `CONSUMED_VIEWED_EVAL_LOCKED`）
  - `knowledge/cards/failures/FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT.json`
  - `compile_knowledge.py` 再実行により `knowledge/compiled/` 5 成果物を決定論的に再生成（戦略カード `20` 枚［現役 `17` 枚／世代交代履歴 `3` 枚］＋敗因カード `9` 枚）、`lint_knowledge.py` **5 / 5 PASS (`total_errors = 0`)**。
- **Spark 透明性要件の充足**: `GSR-2027W05_SHA256_MANIFEST.json` / `.txt` に全 W05 正本・KC01 更新・SSD 専用 OOS 4 成果物・凍結コア 8 ファイルの実測 SHA-256 を完全固定。
- **全回帰テスト**: **`91 / 91 PASS`**（Warning 0）＋凍結コア・既存 27 KC01 カード 0 バイト差分確認。

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「W46〜W05（全 19+1 戦・3 度の一発 OOS 全敗）が暴いた『イントラデイ固定時刻帯』の物理的限界」**:
  - 3 度の一発 OOS 敗退（W49 `TKYFIX-002`・W51 `LDNFIX-002`・W05 `FXREG-001`）には共通する 2 つの構造的病因がある：(1) **既閲覧 IS 上での第 2 世代フィルター洗練**、および (2) **数時間以内の単一通貨・単一固定時刻パターンへの依存**。これらは市場レジーム変化に対して構造的耐性がゼロである。
- **ちゃぶ台返し②：「次週 `GSR-2027W06` へのパラダイム転換（Frontier A vs Frontier B）」**:
  - 次週以降は 5分 BO・定時フィキシング・ロンドン M30 ブレイクから完全撤退し、**Frontier A（H4/D1 マルチデイ・スイング経済リスクプレミアム：20:30 UTC 強制決済離脱＆コスト税 `<= 2%R`）** または **Frontier B（AUDJPY/USDJPY/EURUSD 3通貨クロスセクショナル相対強度・レジーム中立）** のいずれかをオーナー選定し、完全ゼロベース事前登録（`M = 1..2`）で挑む。

<!-- RESEARCH_TRACE_END -->
