# GSR-2027W05 Decision Record — `GSR-FXREG-001 [AUDJPY 単独 M=1]` 厳格 One-Shot OOS（2022–2026）最終裁定（`OOS_FAIL_PERMANENT_FREEZE`・永久凍結確定）

- **Pipeline Case ID**: `GSR-2027W05`（第3工程レコードID: `GSR-202701-W1-TUE` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W05-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`FX_EXPANSION_ONESHOT_OOS`)**: **`GSR-FXREG-001 [AUDJPY 単独]`**（オーナー方針A `POLICY_A_APPROVED_2026-12-29_JST` 承認に基づく厳格 `M = 1` 一発 OOS 審判 — `PRIMARY_PASS`［`CORE_SL_LE_45P` & `signed_z_trend_h4 > 0.0` & `v_regime_h1 >= 1.0`］× `CONTINUATION` × `EXIT_B_BE_TRAIL` 固定、OOS 期間: `2022-01-03 〜 2026-10-15 UTC`、`ALL_ACCEPTED = 743`, `BASE_CORE = 734`, `EXCESS_SL_GT_45P = 9`, `PRIMARY_PASS = 130`, `SENS10_PASS = 65`, `OUTSIDE_PRIMARY_CORE = 604`, `warmup_2021_rows = 0`、全 `1,486` フルティック厳密 Bid/Ask 走査・`172,426,814` ティック・欠損参入 `0`）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Aegis（Spark）独立性能監査**: **`GSR-202701-W4-SPARK`**（`audit_verdict: FAIL (OOS_FAIL_PERMANENT_FREEZE 確定支持・永久凍結)` — 実装バグによる偽棄却を数理的に完全否定［母数・損益・逆算SL調和平均 `20.2841p`・スプレッド税 `0.051436 R`・HAC `t=-0.4935`・Mode 1 残高 `46,854.02円` 完全再計算一致］、IS→OOS 断絶 `z = -2.287 (p = 0.0222)` および `SENS10 -0.1782 R` 崩壊［`z = -2.971, p = 0.00297`］により W04 `USDJPY` と同一の「既閲覧 IS 過適合＋行き過ぎ反転」構造を確定、SHA-256: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`）
- **Spark 透明性注記（ローカル実機 SHA-256 検証）**: M1 Pro ローカル実機にて W05 全確定正本・KC01 更新カード＆コンパイル済み 5 成果物・ローカル SSD 専用 OOS 4 成果物・凍結コア 8 ファイルを全件実測固定済（詳細は `GSR-2027W05_SHA256_MANIFEST.json` / `.txt` 参照）。
- **Decision Date**: `2026-12-29 JST`
- **Final Status**: **`OOS_FAIL_PERMANENT_FREEZE`**（**`GSR-FXREG-001 [AUDJPY]` 正式棄却・永久凍結確定** — これにより `GSR-FXREG-001` 全通貨系統およびロンドン M30 アジアレンジブレイク順張り領域は完全終了・永久凍結）
- **OOS Consumption & Protection**:
  - **`AUDJPY` 2022–2026 OOS × ロンドン M30 アジアレンジブレイク帯域**: **`CONSUMED_VIEWED_EVAL_LOCKED`**（不可逆遷移完了・今後いかなる変種でも未使用 OOS 主張を永久禁止）
  - **`USDJPY` / `EURUSD` 2022–2026 OOS（非フィキシング帯域）**: **`UNTOUCHED_LOCKED`**（W05 全工程を通じて非接触・汚染ゼロ）
  - **第3工程再ロック**: `oos_locked = True` / `oos_outcomes_locked = True`（データ再走査ゼロ）
- **MQL4 / EA 工学ステータス**: `GSR_FXREG_001.mq4` は **未作成・実装永久中止**（GO ステージング移行せず）
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W05_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W1-TUE | 最終裁定（OOS_FAIL_PERMANENT_FREEZE 確定・GSR-FXREG-001 AUDJPY 永久凍結・AUDJPY 2022-2026 ロンドンM30帯 CONSUMED_VIEWED_EVAL_LOCKED・KC01知識カード実運用更新） | GSR-2027W05 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W05; GSR-FXREG-001; GSR-2027W05-S1-FXREG001-AUDJPY-OOS; GSR-2027W05-S2-FXREG001-AUDJPY-OOS; GSR-202701-W4-SPARK; GSR-2027W04_decision.md; POLICY_A_APPROVED_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W05_SHA256_MANIFEST.json
record_id: GSR-202701-W1-TUE
session_title: GSR-2027W05 総監督最終裁定書（GSR-2027W05_decision.md）
case_id: GSR-202701-W1-TUE
parent_case_id: GSR-2027W05
decision: OOS_FAIL_PERMANENT_FREEZE (GSR-FXREG-001 AUDJPY permanently frozen; AUDJPY 2022-2026 London M30 band CONSUMED_VIEWED_EVAL_LOCKED; USDJPY & EURUSD OOS untouched; KC01 V2 + new failure card updated; W06 paradigm shift mandated)
oos_locked: true (Stage 3 re-locked; AUDJPY M30 band irreversibly marked CONSUMED_VIEWED_EVAL_LOCKED; USDJPY/EURUSD untouched)
-->
```

---

## 1. 事前登録 厳格 `M=1` One-Shot OOS 4条件 最終審判表（`AUDJPY / PRIMARY_PASS n=130 / EXIT_B_BE_TRAIL`）

| 条件 | 事前登録 合格基準 | OOS (2022–2026) 実測値 | 判定 | 根拠（M1 Pro 実測 ＋ Aegis 独立監査 `GSR-202701-W4-SPARK`） |
| :--- | :--- | :--- | :---: | :--- |
| **前提パリティ** | W04 凍結実行エンジン 2021 IS 再現（誤差 `<= 1e-5`） | `BASE_CORE (n=154)`: `+0.160423`（差 `3.15e-07`） / `PRIMARY (n=28)`: `+0.198942`（差 `2.34e-07`） | **PASS** | Stage 1 特徴量 `154行×67列` 誤差 `0.00e+00`、Stage 2 実行差 `<= 3.15e-07`。実装バグによる偽棄却は数理的に **ゼロ**。 |
| **条件 1** | 主摩擦 `+0.1p E[R] > 0.0` | **`-0.048400 R`**（WR `34.62%`, PF `0.902`, `sumR = -6.2920 R`, 粗 Mid `+0.0080 R`, 実スプレッド税 `0.0514 R`） | **FAIL** | 粗 Mid 段階からドリフトほぼゼロ（`+0.0080 R`）であり、実スプレッド税控除後にマイナス転落。IS (`+0.2463 R`) 比 減衰率 `+119.65%`（`z = -2.287, p = 0.0222`）。 |
| **条件 2** | 主摩擦 `+0.1p Newey-West HAC CLB_97.5%(t) > 0.0` | **`-0.242430 R`**（SE `0.098068`, `t = -0.4935`, `p1 = 0.6888`, Bootstrap `CI_97.5% = -0.2535 R`） | **FAIL** | ベイズ事後確率 `P(mu_OOS > 0 | OOS)` は Flat Student-t `31.12%`、`N(0, 0.5^2)` 事前分布 `31.41%`（事後平均 `-0.0466 R`）。 |
| **条件 3** | ストレス摩擦 `+0.2p E[R] > 0.0` | **`-0.053330 R`**（WR `34.62%`, PF `0.893`） | **FAIL** | 主摩擦・ストレス摩擦とも一貫して赤字圏。 |
| **条件 4** | 5万円国内25倍安全性（`OFFICIAL_AUDIT`） | Mode 1: `46,854円`（`-3,146円`）/ DD **`18.15%`**（`ruin=False`）；Mode 2-A: `50,153円`（`+153円`）/ DD **`6.63%`**（`ruin=False`） | **PASS** | 数値上のみ通過したが、Mode 1 は `2023-03-24` 以降 3年半未回復 DD（Bootstrap MDD `p95 = 31.88%`）、Mode 2-A `+153円`（年率 `+0.064%`）は固定ロット SL 幅偶然偏りに過ぎず、リスク正規化 Mode 2-B は `-4,181円`（`-8.36%`）の赤字。 |

- **総合裁定**: 事前登録 4 条件中 **`1 / 4`**（条件 1・2・3 すべて不合格）により、Fail-Closed 規約に従い **`OOS_FAIL_PERMANENT_FREEZE`** を確定する。

---

## 2. 構造的崩壊の実測根拠・事後救済抜け道の永久封鎖

1. **全コホート・両出口・4年連続の全面崩壊（局所劣化ではない）**:
   - `PRIMARY_PASS`（`-0.0484 R`）だけでなく、`SENS10_PASS`（`n=65, -0.1782 R`, PF `0.676`, `CLB -0.4801`）、`BASE_CORE`（`n=734, -0.0703 R`）、`GATE_A_T00_CORE`（`n=363, -0.0433 R`）、`GATE_B_CORE`（`n=272, -0.0523 R`）、`OUTSIDE_PRIMARY_CORE`（`n=604, -0.0751 R`）、`EXIT_A_TIMESTOP PRIMARY`（`-0.0730 R`）の **全コホート・両出口がすべて負値** となった。
   - 補集合 Welch 検定（`PRIMARY` vs `OUTSIDE`）も `delta_er = +0.0267 R`（`Welch t = +0.211`, 片側 `p = 0.4166`）と統計的分離が完全消滅した。
   - 年次では `2022年`（`n=23, +0.3428 R`）のみ黒字で、`2023年`（`-0.1624 R`）・`2024年`（`-0.2067 R`）・`2025年`（`-0.0299 R`）・`2026年`（`-0.1385 R`）と **4 年連続赤字（黒字年 `1/5`・最良年除外 `-0.1325 R`）**。日銀介入・円ショック 8 営業日への一致は **`0` 件** であり、突発介入ノイズではなく通常市場レジーム変化による構造崩壊である。
2. **`SENS10`（`-0.1782 R`）崩壊が示した W04 `USDJPY` と同一の過適合メカニズム**:
   - IS で総利益の `85.44%`（`+0.4452 R`）を生んだ `z > 0.10`（`SENS10`）が OOS では真っ先に `-0.1782 R`（2標本差 `z = -2.971, p = 0.00297`）へ崩壊し、W04 `USDJPY` で露呈した「H4 伸長 × H1 高ボラでのロンドン順張り追いかけ失速（行き過ぎ反転）」と完全に同一の現象が高ボラ・高金利差レジームの `AUDJPY` にも再現した。
3. **永久禁止とする事後救済抜け道（Goodhart 防止）**:
   - 金曜日単独切り出し（`n=26, +0.4068 R`, `CLB = -0.3709 < 0`）
   - `MID_60_90M` 切り出し（`n=45, +0.1589 R`, `CLB = -0.2318 < 0`）
   - `z in (0.00, 0.10]` 切り出し（`n=65, +0.0814 R`, `CLB = -0.3028 < 0`、IS と理論整合反転）
   - Mode 2-A（`0.01 lot` 固定 `+153円`）を理由とする採用主張
   - SL / BE / Trailing / 時間窓 / ゲート閾値の微修正、または `AUDJPY 2022–2026` ロンドン M30 帯域の OOS 再利用

---

## 3. KC01 知識ベース実運用更新 ＆ W06 パラダイム転換指令

- **KC01 初回実運用更新（Append-Only 厳守）**: 既存 27 枚（戦略 19 枚＋敗因 8 枚）を 0 バイト不変のまま、`knowledge/cards/cases/GSR-FXREG-001-AUDJPY_V2.json`（`supersedes: "GSR-FXREG-001-AUDJPY"`, `OOS_FAIL_PERMANENT_FREEZE`, `CONSUMED_VIEWED_EVAL_LOCKED`）および `knowledge/cards/failures/FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT.json` を純増追加し、`compile_knowledge.py` 再生成と `lint_knowledge.py` 5/5 PASS を確定する。
- **W06 パラダイム転換**: 5分 BO 全般・定時フィキシング逆張り・ロンドン M30 アジアレンジブレイク順張りの 3 領域から完全撤退し、次週 `GSR-2027W06` はオーナー選定のもと **Frontier A（H4/D1 マルチデイ経済リスクプレミアム）** または **Frontier B（3通貨クロスセクショナル相対強度・レジーム中立）** へゼロベース事前登録で移行する（詳細は `GSR-2027W05_Stage3_to_W06_Stage1_Handover.md` 参照）。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「IS 全7年黒字・PF 1.63・Max DD 4.47% の最強候補が、なぜ OOS で粗 Mid `+0.0080 R` の完全ランダムウォークに消えたのか？」**:
  - 最大の盲点は「既閲覧 IS（W03 で既に観察済みの 2015–2021 ロンドンブレイク）の上で、2 通貨から生き残った 1 通貨（`AUDJPY`）を抽出した」という構造的選択バイアスと、2022 年以降の金利差・ボラティリティレジーム激変（逆算 SL 調和平均 `16.79p -> 20.28p`, `1.21x`）の同時発生にある。2022 年だけは円安トレンド初期の追随が効いて `+0.3428 R` が出たが、2023–2026 年の高ボラ往復相場では `z > 0.10` の追いかけが真っ先に踏み潰された。
- **ちゃぶ台返し②：「3度の一発 OOS 全敗（W49 / W51 / W05）は、敗北ではなく『実弾1円も失わずに過剰適合を撃ち落とす防弾性能』の実証である」**:
  - 一般のバックテスト開発なら Mode 2-A `+153円` や金曜単独 `+0.41 R` で延命して実弾口座を溶かすところを、本パイプラインは 100% 事前登録・厳格 Fail-Closed・Aegis 独立監査で完璧に遮断した。今後は「同じイントラデイ固定時刻帯の焼き直し」を完全に断ち、マルチデイ時間軸またはクロスセクショナル相対価値という構造的に別次元の経済プレミアムへ進む時が来た。

---

## 5. W05 Stage 1 / Stage 2 / Spark 確定資産 SHA-256 参照（完全一覧は `GSR-2027W05_SHA256_MANIFEST.json`）

- `GSR-202701-W4-SPARK.md`（Aegis 独立監査正本）: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`
- `stage1_profile_oos_gsr_fxreg_001_audjpy.py`: `8a5ef6a9e7d972d2aaff2525baa87f536ec9a4f2b18064dda9eaad5a2ad4f041`
- `stage1_oos_to_stage2_handover_manifest_gsr_fxreg_001_audjpy.json`: `18d17af73eaf2c3dbc0ab1422de831a2e5e4d676f82b414039fbc1ec5c773d15`
- `GSR-2027W05_Stage1_OOS_AUDJPY_Profile_Report.md`: `34435bb2e9f037085615a9eb9a6e71ad64d9a4dd20c69018fbe512b77120db3f`
- `stage2_evaluate_oos_gsr_fxreg_001_audjpy.py`: `da9c00a7043a0e5080e41f492196a521a58118183128663dcb4142bda37e9ed5`
- `stage2_oos_results_summary_gsr_fxreg_001_audjpy.json`: `675d3515ef4195fe999a580b86fef165ddc5dcd99cd65ddb7967db058a8f9801`
- `spark_audit_handover_manifest_gsr_fxreg_001_audjpy_oos.json`: `520faa8ed8e8d7edabb75236003ef2e29c0262a8d2104bc89321d8ce17609a2f`
- `GSR-2027W05_Stage2_OOS_AUDJPY_Report.md`: `ecd643f5e9041a93e3cc92fcc91d665c2423bdd9def87e5e8d371412d3058e4a`
- `stage2_oos_ablation_and_capital_gsr_2027w05.csv`: `f02a67bc826f16b571539e8c81ddb834ed543b759ceb975648f9dbcd9a5e975a`
- `stage2_oos_9cell_yearly_dow_gsr_2027w05.csv`: `6d16e2b663559e8ef3f7d1423332e7c9a40cc1b0af9b6194fe09b8b50e23bb09`
- `stage2_oos_monthly_streaks_dd_gsr_2027w05.csv`: `a6b5cd57b8fb0243ca2032e7bbb6712a0670188e69bbd8213b3044a809ba435a`
- `test_stage1_oos_gsr_fxreg_001_audjpy.py`: `2d2c94492d75aa389a5d4eeb034c31dea177ec9d414a4a3042179a9a82bfa0c5`
- `test_stage2_oos_gsr_fxreg_001_audjpy.py`: `46ee596b76cd5c5257639149ef62fa40a85efa625545e1aced1284a1aa88d909`
- ローカル SSD 専用 OOS 4 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `oos_audjpy_parquet_manifest.json`: `06c05d4fb3608e157cc587d7b242feb5dd9dd658a6d1b57139509f69901a6876`
  - `oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.parquet`: `389ce965b15fe992dd7e4c453170e11f95e7ee868a48e6b39a924eb943b7676f`
  - `oos_2022_2026_opportunity_ledger_gsr_fxreg_001_audjpy.csv`: `98bd8496877376829ecedb81216440ed50e04059c950e17617ade55224052309`
  - `oos_2022_2026_stage2_trade_outcomes_gsr_fxreg_001_audjpy.parquet`: `1f7015d4749d20addb4914f51e3e14c7223e4ed7403e98fd3909f43032f60b77`

<!-- RESEARCH_TRACE_END -->
