# GSR-202612-W5-TUE 第3工程 → 次週（GSR-2027W05 `FX_EXPANSION`：`GSR-FXREG-001 [AUDJPY 単独 M=1 One-Shot OOS]`）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202612-W5-TUE | 次週引き継ぎ（GSR-2027W05 `GSR-FXREG-001` AUDJPY 単独 `M=1` 厳格 One-Shot OOS 2022–2026 契約） | `USDJPY` 永久凍結・オーナー方針A承認・W04内OOS接触ゼロ厳守]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W04; GSR-FXREG-001; GSR-2027W04-S1-FXREG-001; GSR-2027W04-S2-FXREG-001; GSR-202701-W3-SPARK; POLICY_A_APPROVED_2026-12-29_JST; GSR-2027W04_decision.md; GSR-2027W04_SHA256_MANIFEST.json; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202612-W5-TUE
session_title: 第3工程から次週（GSR-2027W05 `GSR-FXREG-001` AUDJPY 単独 M=1 One-Shot OOS）第1工程への引き継ぎ指示書
case_id: GSR-202612-W5-TUE
parent_case_id: GSR-2027W04
decision: SPLIT_RULING (USDJPY Permanently Frozen / AUDJPY CONDITIONAL_PASS_CANDIDATE) -> GSR-2027W05 AUDJPY ONLY M=1 STRICT ONE-SHOT OOS (2022-2026)
oos_locked: true (W04 Stage 3 Zero OOS Touch; AUDJPY 2022-2026 100% Untouched Until Dedicated W05 Order Post-Main-Merge)
-->

- **発行日**: `2026-12-29 JST`
- **オーナー承認方針**: **`POLICY_A_APPROVED_2026-12-29_JST`**
- **配布原則**: 本書は M1 Pro `00_Project_Control`・Repo 第3工程ミラー・Repo 第1工程ミラー・Google Drive 第3工程フォルダ（`執行監査・週次総括・Git資産整理`）・Google Drive 第1工程フォルダ（`トレード手法の市場調査＆データ点検`）の **3 拠点計 5 コピーすべてにバイト完全同一・単一 SHA-256** で同期する。
- **参照裁定書**: `GSR-2027W04_decision.md`（SHA-256: `ac22047bf10fdd03383f7e4bf49a18b69ba20db83e418b39ef92bcfba4453f7c`）
- **参照週次総括書**: `GSR-2027W04_Executive_Audit_and_Weekly_Summary_2026-12-29.md`（SHA-256: `14cc2fcedcb314e1744ed1776881a9bb5852ff19209c245006f2c3a745084c42`）
- **参照独立監査**: `GSR-202701-W3-SPARK.md`（Aegis / Spark, `audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`, SHA-256: `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64`）
- **参照 SHA-256 マニフェスト**: `GSR-2027W04_SHA256_MANIFEST.json`（SHA-256: `cbe08077734a1d3946d4a9dbdcea34c07d0d876572189417e8c4fbb9e57ca6e1`）

---

## 1. 永久除外・開発凍結リスト（単純反転・事後フィルター・`OUTSIDE` 救済・局所スパイク／多重検定ノイズ救済厳禁）

- `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`（W46–W47）
- `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了・W49–W51／EURUSD・GBPUSD 2022–2026 ロンドン16:00帯および USDJPY 東京09:55帯は既閲覧ロック）
- `GSR-VOLBRK-001`（非定時Parkinson圧縮ブレイク順張り 5分BO、全3通貨・W52）
- `GSR-CROSSLL-001`（全時間帯3通貨同時フルティック・クロス通貨リード・ラグ乖離 5分BO、AUDJPY・`GSR-2027W01` Track A）
- `GSR-FXVOL-001`（M15 Parkinson圧縮ブレイクアウト・固定RR 1:2.0・SL `1.0*ATR14_M15`、3通貨・`GSR-2027W01` Track B：圧縮-SLパラドックス確定）
- `GSR-LIQSHIFT-001`（流動性レジーム切替・ストップ掃討吸収 5分BO、全3通貨・`GSR-2027W02` 候補1）：IS `REJECTED`・永久凍結（36対策効率比 `0.919〜1.078`、符号反転・事後フィルター救済禁止）。
- `GSR-EVTOPEN-001`（未踏4大実需イベント境界 × 3通貨 × 2方向 × 3コホート＝72系列 5分BO・`GSR-2027W02` 候補2）：IS `REJECTED`・永久凍結（`0/72` 通過、局所スパイク・`M=24` ノイズ救済禁止）。
- `GSR-FXSES-001`（50,000円国内25倍 FX M30アジアレンジブレイク 12系統対称評価・`GSR-2027W03` 本命）：IS `REJECTED`・永久凍結（`0/12`、`MID_60_90M / ATR14_H1 / 月曜` 事後フィルター救済禁止）。
- **`GSR-FXREG-001 [USDJPY 系統]`**（`GSR-2027W04` 円クロス2通貨集中検証のうち `USDJPY` 系統）：IS **`REJECTED`・永久凍結**（`PRIMARY_PASS n=187`, `E[R] = -0.0955 R`, `PF = 0.810`, `CLB = -0.2671`, `Bonf(2) = -0.2920`, 補集合 `OUTSIDE` 比 `delta_er = -0.1745 R`, `Mode 1 DD = 26.48%`；Aegis 異質性検定 `Cochran Q = 8.027 / I^2 = 87.5%` により円クロス共通法則仮説を正式反証。ゲート条件反転・`OUTSIDE` 救済・方向反転を永久禁止）。

---

## 2. 次週 `GSR-2027W05` 本命ミッション：`GSR-FXREG-001 [AUDJPY 単独]` 厳格 `M=1` One-Shot OOS（2022–2026）不変契約

**対象戦略**: **`GSR-FXREG-001 (AUDJPY ONLY / PRIMARY_PASS / EXIT_B_BE_TRAIL — 50,000 JPY Domestic 25x FX_EXPANSION) Strict M=1 One-Shot OOS (2022-2026) Contract`**

### 2.1 フライング開封絶対禁止規約（No Early Opening Rule）
- W04 第3工程は **`oos_locked = True` / `oos_rows_inspected = 0`**（OOS 接触ゼロ）のまま完全クローズする。
- **`AUDJPY 2022–2026` OOS の初回開封は、`GSR-2027W04` が `origin/main` へ統合完了した後、次週 `GSR-2027W05` の専用 One-Shot OOS 総監督オーダー（Stage 1/2）が正式発令された時点でのみ許可される**。

### 2.2 評価系列の事前完全固定（`M = 1` ONLY）
- **評価対象（単一系列固定）**:
  - **`AUDJPY / PRIMARY_PASS (CORE_SL_LE_45P & signed_z_trend_h4 > 0.0 & v_regime_h1 >= 1.0) / CONTINUATION / EXIT_B_BE_TRAIL`**
  - 多重検定数 **`M = 1` 固定**（`USDJPY`・`EURUSD`・`SENS10`・`EXIT_A` 等の並列評価や合否代替を一切認めない）。
- **W04 凍結仕様との 100% 特徴量・実行パリティ**:
  - W04 凍結コード `research/gsr_2027w04/stage1_profile_gsr_fxreg_001.py`（SHA-256: `ea083d98...7ed6`）および `research/gsr_2027w04/stage2_evaluate_gsr_fxreg_001.py`（SHA-256: `24472b13...186b`）と **100% 同一** の定義をそのまま適用する：
    1. アジア 6 時間レンジ ➔ ロンドン M30 確定足 7 本ブレイクアウト窓
    2. Gate A: 厳密 `< decision_ts_ms` 完了 H4 30 本終値 OLS 回帰傾き正規化値 `signed_z_trend_h4 > 0.0`
    3. Gate B: 厳密 `< decision_ts_ms` 完了 H1 `ATR14_H1` 対 過去 480 本（20 営業日）中央値比 `v_regime_h1 >= 1.0`
    4. SL 幅: `planned_sl_pips = max(15.0, 15.0 * median_spread_60s_pips, 1.0 * atr14_h1_pips) <= 45.0 pips`（`CORE_SL_LE_45P`）
    5. 実行エンジン: フルティック厳密 Bid/Ask 逐次走査（同一ティック SL 最優先）、`+1.0R` 実スプレッド込み BE 移動、`1.5 * ATR14_H1` 単調トレーリング SL、`min(15:30 America/New_York, 20:30 UTC)` 強制時間決済
  - **2021年12月因果ウォームアップ規約**: `2022-01-01 00:00:00 UTC` 直前の `2021-12` M1 バー履歴は、`2022-01` エントリーの因果ローリング H4（30本）/ H1（480本）ウォームアップ専用としてのみ参照を許可する。**2021年のトレードは OOS 集計指標から厳格に 0 件除外する**こと。

### 2.3 絶対禁止の事後抜け穴・チューニング一覧（Strictly Prohibited Post-Hoc Loopholes）
以下のいずれの変更も **OOS 汚染・契約違反** として全面禁止する：
1. 一次対象を `SENS10`（`signed_z_trend_h4 > 0.10`）へ差し替えること
2. 金曜日限定（Friday-only）または火曜日除外（excluding Tuesday）へ制限すること
3. `SELL` 方向限定（SELL-only）へ制限すること
4. `LATE_120_210M` 時間窓を除外すること
5. SL 下限／上限（`15.0p` / `45.0p`）、BE トリガー（`+1.0R`）、トレーリング倍率（`1.5 * ATR14_H1`）、または強制決済時刻（`min(15:30 NY, 20:30 UTC)`）を変更すること

### 2.4 事前登録 One-Shot OOS 合格基準（全項目必須・Fail-Closed）
以下の **全項目を同時に満たした場合のみ `OOS_PASS`** と判定する：
1. **主摩擦 `+0.1p`**: **`E[R] > 0.0`** かつ **`Newey-West HAC CLB_97.5%(t) > 0.0`**
2. **ストレス摩擦 `+0.2p`**: **`E[R] > 0.0`**
3. **50,000円 国内 25 倍資金安全性（`gsr_audit_core v1.0.0` `OFFICIAL_AUDIT`）**:
   - **Mode 1（`1R = 500 JPY`）**: **`Max DD <= 25.0%`** かつ **`ruin_flag = False`**
   - **Mode 2-A（`0.01 lot` 固定・国内 25 倍）**: **純利益 `> 0 JPY`** かつ **`ruin_flag = False`** かつ **`Max DD <= 25.0%`**
4. **Fail-Closed 規約**:
   - 上記項目の **いずれか 1 件でも未達** の場合、即座に **`OOS_FAIL`** を宣言し、**`GSR-FXREG-001 (AUDJPY)` を永久凍結** する（事後救済・再調整ゼロ）。
   - 同時に、`AUDJPY 2022–2026` ロンドンブレイク窓を **`VIEWED_EVAL` として永久ロック** 記録する。

### 2.5 事前登録 読み取り専用診断項目（合否判定の上書き厳禁）
合否判定（2.4）を一切上書きしない前提で、以下の診断を完全透明出力する：
1. **IS vs OOS 共変量シフト比較（Covariate Shift）**: `atr14_h1_pips`、`median_spread_60s_pips`、`planned_sl_pips`、`spread_to_sl_ratio`、`BUY / SELL` 比率、`signed_z_trend_h4`、`v_regime_h1`、および **日銀為替介入・極端高ボラティリティレジーム発生日** との照合
2. **ベイズ事後確率 ＆ 経験的シュリンケージ診断**: 事後確率 $P(\mu_{\text{OOS}} > 0 \mid \text{OOS})$ および想定検出力（$n_{\text{OOS}} \approx 151$）に対する実測期待値の減衰率評価
3. **非重複サブグループ分解（読み取り専用）**: 年次（`2022–2026`）、曜日別（`Mon..Fri`, 金曜シェア, 火曜）、`BUY vs SELL`、`offset_window_bin`（`EARLY / MID / LATE`）、ロンドン夏冬時間（`BST vs GMT`）、および内部 2×2 グリッド（`signed_z_trend_h4 × v_regime_h1`）
4. **資金 3 モード ＆ Stationary Block Bootstrap MDD**: Mode 1（`1R = 500円`）・Mode 2-A（`0.01 lot` 固定 25x）・Mode 2-B（`0.01..0.03 lot` 動的 25x）＋ Stationary Block Bootstrap（`b = 5`, `n = 10,000`）による `MDD p50 / p95 / p99`

---

## 3. OOS 合格後の次段ステージング ＆ 不変実行基盤 ＆ 保留インフラ案件

- **GO ステージング移行条件（Post-OOS Pass Staging Note）**:
  - 次週 `GSR-2027W05` One-Shot OOS が 2.4 の **全事前登録基準を通過** し、かつ **Aegis（Spark）独立監査が `PASS`** を発出した場合に限り、将来の EA 実装に向けた凍結仕様パッケージ `EA_SPEC_CONTRACT` を **`Gemini側必勝調査報告` 外の専用 GO ステージングフォルダ** へ配備する。
- **不変実行基盤 ＆ リソース共存規約**:
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（`main fe0008d` 0バイト非改変）を全スクリプトで直接 import すること。
  - `max_workers <= 4`・内部スレッド全 `"1"` 固定（`OMP / OPENBLAS / MKL / NUMEXPR / PYARROW`）、親・子合算 RSS 警戒 `22.0 GiB` / 上限 `24.0 GiB`、システム空き RAM 下限 `10.0 GiB`。
- **保留インフラ案件注記（Deferred Infra Note）**:
  - Knowledge Compiler Phase 1 MVP（**`GSR-INFRA-2027W04-KC01`**、作業ブランチ `gsr/infra-knowledge-compiler-mvp`）は現在保留中であり、W04 クローズ後〜W05 OOS 実行前に着手するか、W05 OOS 決着後に着手するかはオーナー指示待ちとする。

<!-- RESEARCH_TRACE_END -->
