# GSR-2027W01 Decision Record — Track A (`GSR-CROSSLL-001`) ＆ Track B (`GSR-FXVOL-001`) 両トラック正式棄却・永久凍結確定（REJECTED）

- **Pipeline Case ID**: `GSR-2027W01`（第3工程レコードID: `GSR-202612-W4-FRI` / 親ライン: `Gemini側必勝調査報告`）
- **Evaluated Candidate IDs**:
  - **Track A (`BO_STANDARD`)**: **`GSR-CROSSLL-001`**（AUDJPY 5分BO・3通貨同時フルティック クロス通貨リード・ラグ乖離、IS: `2015-01-01 〜 2021-12-31 UTC`, $n=148,944$, Payoff `1.85` / BE `54.0541%` / 同値LOSE / `EPS=1e-9`）
  - **Track B (`FX_EXPANSION`)**: **`GSR-FXVOL-001`**（AUDJPY / EURUSD / USDJPY M15 Parkinson圧縮ブレイクアウト・RR `1:2.0`・50,000円資金統一、IS: `2015-01-01 〜 2021-12-31 UTC`, $n=10,371$, 同一バーSL先行 / `EPS=1e-9`）
- **Governance**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）および凍結済み共通監査コア基盤（`origin/main` `d55aff6` / `gsr_audit_core` v1.0 / GAS司令塔秘書 v1.0.1）
- **Aegis（Spark）最終独立性能監査**: **`GSR-202612-W4-THU-SPARK`（`audit_verdict: FAIL` — 両トラック完全棄却・恒久凍結を全面支持）**
- **Decision Date**: `2026-12-24 JST`
- **Final Status**: **Track A (`GSR-CROSSLL-001`) ＆ Track B (`GSR-FXVOL-001`) ともに `REJECTED`（正式棄却・永久凍結確定）**
- **OOS Protection**: **`oos_locked=True` / `oos_physically_blocked=True` / `oos_rows_inspected=0`**（**AUDJPY 2022–2026 100%未開封 OOS** を含む全2022年以降OOSデータの完全ロック維持）
- **MQL4 / EA 工学ステータス**: `GSR_CROSSLL_001.mq4` / `GSR_FXVOL_001.mq4` は **未作成（実装中止・永久凍結）**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W01_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W4-FRI | 正式棄却・永久凍結確定（REJECTED：GSR-CROSSLL-001 ＆ GSR-FXVOL-001 両トラックIS全滅・OOS完全ロック維持） | GSR-2027W01 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W01; GSR-CROSSLL-001; GSR-FXVOL-001; GSR-202612-W4-THU-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; stage1_to_stage2_handover_manifest_gsr_2027w01.json; stage2_results_summary_gsr_2027w01.json; spark_audit_handover_manifest_gsr_2027w01.json
record_id: GSR-202612-W4-FRI
session_title: GSR-2027W01 総監督最終裁定書（GSR-2027W01_decision.md）
case_id: GSR-202612-W4-FRI
decision: REJECTED (GSR-CROSSLL-001 & GSR-FXVOL-001 Both Permanently Frozen; Simple Sign-Inversion Retry Prohibited)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched)
-->
```

---

## 1. 最終5ゲート審査結果（IS 2015–2021 ➔ 両トラック `REJECTED`）

| ゲート | 審査項目 | Track A (`GSR-CROSSLL-001`, AUDJPY 5m BO) | Track B (`GSR-FXVOL-001`, 3通貨 M15 FX) | 根拠（`2026-12-23T08:50:42Z` M1 Pro実測 ＋ Spark監査） |
| :--- | :--- | :---: | :---: | :--- |
| **Gate 1** | 機会台帳一致・母数保存則・OOS遮断 | **PASS** | **PASS** | 全8入力SHA-256 `MATCH`、`oos_locked=True` / `oos_rows_inspected=0`、`EPS=1e-9` 準拠。Track A `148,944 = 69,413 + 77,068 + 2,463`。Track B `11,285 = 10,371 (実行) + 776 (重複スキップ) + 138 (skipped_missing_entry_m1: AUDJPY 51 / EURUSD 31 / USDJPY 56) + 0 (invalid_sl)` 完全一致。 |
| **Gate 2** | HAC統計下限（$	ext{CLB}_{97.5\%,t} > 0$） | **FAIL** | **FAIL** | Track A (`+0.1p`): WR `46.603%`, EV `-0.13784`, CLB **`-0.14258`**（`sign=+1`: `-0.15484` / `sign=-1`: `-0.14172`）。Track B (`spread+0.1p`): WR `30.065%`, E[R] `-0.26031 R`, CLB **`-0.28840 R`**（AUDJPY `-0.44303` / EURUSD `-0.28991` / USDJPY `-0.23555`）。 |
| **Gate 3** | 非累積3D Plateau・年次/スライス安定性 | **FAIL** | **FAIL** | Track A 非累積3D Plateau: ALL **`0/64`**・`sign=+1` **`0/64`**・`sign=-1` **`0/64`**（`+0.0p` でも `EV > 0` は `0/64`）。Track B 全7年間・全4特徴量四分位・全5セッション・両方向すべて赤字（最良 `LONDON_OPEN` でも E[R] `-0.08373 R` / CLB `-0.16231 R`）。 |
| **Gate 4** | Aegis（Spark）独立監査・偽陰性反証 | **FAIL支持** | **FAIL支持** | `GSR-202612-W4-THU-SPARK` にて全4CSV完全再計算一致・符号反転偽陰性を数理的に完全否定（Track A 逆方向 `+0.0p` 勝率 `49.963%` ≪ BE `54.054%`）。Track B 残余 `138` 件も総監督一次JSON精査で `skipped_missing_entry_m1` 完全解明（仮に全勝 `+2.0R` でも E[R] `-0.2306 R` で判定不変）。 |
| **Gate 5** | 摩擦耐性・5万円資金リアリティ | **FAIL** | **FAIL** | Track A: `+0.2p` `44.872%` / `+0.3p` `43.255%` / `real_half_spread` `41.926%`（EV `-0.22437`）。Track B: 方式2（0.01 lot固定）純損益 `-124,333.5円` / Max DD `249.02%`、SL幅調和平均 `4.017p` による「圧縮-SLパラドックス」確認。同一バーSL先行 `5` 件（`0.048%`）は規定準拠。 |

---

## 2. 構造的敗因の確定と永久凍結・禁止事項

1. **Track A（`GSR-CROSSLL-001`）の敗因と永久凍結**:
   - 全時間帯（24時間）における3通貨（USDJPY / EURUSD / AUDJPY）の短期価格乖離は、`+0.0p` 時点で平均純獲得値幅 `-0.01511 pips`・勝率 `48.257%` と完全なランダムウォークであり、5分満期BOのペイアウト壁（BE `54.0541%`）およびスプレッドに完敗した。
   - **単純符号反転による再挑戦および局所セル切り出しによる事後救済を永久禁止**する（完全反転でも `+0.0p` 勝率 `49.9631%`・EV `-0.07568`）。
2. **Track B（`GSR-FXVOL-001`）の敗因（「圧縮-SLパラドックス」）と永久凍結**:
   - M15 Parkinson 圧縮条件（`c_vol <= 0.65`）でエントリーを絞り込んだ結果、SL幅（`1.0 * ATR14_M15`）の調和平均が **`4.017 pips`**（AUDJPY `5.034p` / EURUSD `3.697p` / USDJPY `3.989p`）まで極小化し、`+0.1p` 当たり `-0.02489 R`、実スプレッド込みで `-0.137 R`〜`-0.238 R` の巨大なコスト税を自ら招く構造的欠陥（圧縮-SLパラドックス）が確認された。
   - さらにコストゼロ近似の素の E[R] 自体も `-0.098 R`（勝率 `30.065%` ＜ RR 1:2.0 のBE `33.333%`）と負であり、M15短期ブレイクのダマシ（Stop Hunt）に刈られ続ける構造が立証されたため、**永久凍結**とする。
3. **次週以降の強制運用規約（新基盤 `gsr_audit_core` v1.0 完全移行）**:
   - `GSR-2027W01` は旧ライン実行スクリプト（`evaluate_stage2_gsr_2027w01_v1_0.py`）による最終週次であり、破産後負エクイティ加算による `max_dd_pct > 100%` 表記が残存した。
   - **`GSR-2027W02` 以降は、Step 1（`origin/main` `d55aff6`）で凍結した `gsr_audit_core` v1.0（`ruin_flag` 併記・残高不足自動停止・Max DD 100%上限の公式審査モード、`EPS=1e-9`、RAM監視Fail-Closed）および 42本 IS専用 `float64` Parquet ＋ Step 2（`00_Command_Bus` × Antigravity × GAS司令塔秘書 v1.0.1）を100%必須採用する。**

---

## 3. 確定正本 SHA-256 資産台帳（`GSR-2027W01`）

- `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`
- `GSR-2026W52_decision.md`: `94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170`
- `stage1_to_stage2_handover_manifest_gsr_2027w01.json`: `1e8fe4e357a8a83e94cc22d9aaba7aebc64e582cfc396236fc5958aae1e72cfd`
- `GSR-2027W01_Stage1_Profile_Report.md`: `814546b78fab1885369845c41e562d4677487d4977c263ccb50dd6235e05c7ae`
- `evaluate_stage2_gsr_2027w01_v1_0.py`: `d2bec9f5b6c8336761911492ff92648fab8b15dc84d78408c2ca8b52c2c694db`
- `stage2_results_summary_gsr_2027w01.json`: `e4f3b505a911fd989417d50d5923abe340857ce50e89cc85873c85b68574ea06`
- `GSR-2027W01_Stage2_DualTrack_Report.md`: `8340e15b13b222a42557d4d20e1d9564d2e71cdeb7cea8f85fda26f1ddc93425`
- `stage2_track_a_plateau_gsr_2027w01.csv`: `3d9157b7fc17ebbeccc3161080c5eabaa67448de29bae13f0e2955d792dad677`
- `stage2_track_a_marginals_wf_gsr_2027w01.csv`: `6ae9309bce716461c65b4d4375403c7b04be1513ce703657c2a1503a656507e3`
- `stage2_track_b_fx_summary_wf_gsr_2027w01.csv`: `db898d71645fb429a6dec3c73121d1e737522eca7a5274e591fd02767cb8cea9`
- `stage2_track_b_fx_marginals_wf_gsr_2027w01.csv`: `b76a71372415f95b4561b832499d4e84ad359b5ecc4e32fbc02fb8ed3e6cc159`
- `GSR-2027W01_Stage2_Spark_Audit_Report.md`: `e628857eaa8803dc0d2097fa421123b420a66fdfac3c51c253da6e2ba9b39dcc`
- ローカルSSD専用機会台帳（Git除外・記録のみ）：
  - Track A (`is_2015_2021_opportunity_ledger_gsr_crossll001_gsr_2027w01.csv`, `40,551,331 B`): `d84d1869779e32fb9b815c86f8e5a33e1097b8ec55fad4f02ef2dc54b381c28c`
  - Track B (`is_2015_2021_opportunity_ledger_gsr_fxvol001_gsr_2027w01.csv`, `2,558,403 B`): `cf4977f654d8ea6d5745faca0668834ca48e51054977bf1ab8b50a2750cad4c7`
