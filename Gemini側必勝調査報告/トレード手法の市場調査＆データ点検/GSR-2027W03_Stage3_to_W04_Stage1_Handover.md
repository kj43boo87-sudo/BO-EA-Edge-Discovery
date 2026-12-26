# GSR-202612-W5-SAT 第3工程 → 次週（GSR-2027W04 `FX_EXPANSION`：`GSR-FXREG-001`）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202612-W5-SAT | 次週引き継ぎ（GSR-2027W04 `FX_EXPANSION` 本命 `GSR-FXREG-001`） | `GSR-FXSES-001` 永久凍結・円クロス集中M=2・H4トレンド整合×H1ボラ拡張レジーム転換]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W03; GSR-FXSES-001; GSR-2027W03-S1-FXSES-001; GSR-2027W03-S2-FXSES-001; GSR-202701-W2-SPARK; GSR-2027W03_decision.md; GSR-2027W03_SHA256_MANIFEST.json; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202612-W5-SAT
session_title: 第3工程から次週（GSR-2027W04 `GSR-FXREG-001`）第1工程への引き継ぎ指示書
case_id: GSR-202612-W5-SAT
parent_case_id: GSR-2027W03
decision: REJECTED (GSR-FXSES-001 Permanently Frozen) -> GSR-2027W04 FX_EXPANSION (GSR-FXREG-001)
oos_locked: true (AUDJPY 2022-2026 100% Untouched; All OOS Intact)
-->

- **発行日**: `2026-12-26 JST`
- **配布原則**: 本書は M1 Pro `00_Project_Control`・Repo 第3工程ミラー・Repo 第1工程ミラー・Google Drive 第3工程フォルダ（`執行監査・週次総括・Git資産整理`）・Google Drive 第1工程フォルダ（`トレード手法の市場調査＆データ点検`）の **3 拠点計 5 コピーすべてにバイト完全同一・単一 SHA-256** で同期する。
- **参照裁定書**: `GSR-2027W03_decision.md`（SHA-256: `7ca2108cc0012f6619f9d258c3c5b5a8441c9ff6029f043827bab70aa64b96c8`）
- **参照週次総括書**: `GSR-2027W03_Executive_Audit_and_Weekly_Summary_2026-12-26.md`（SHA-256: `58a84d6ab4c125412ee19ab5fbb248ab3346396782d14c4b21c9b91541f45930`）
- **参照独立監査**: `GSR-202701-W2-SPARK.md`（Aegis / Spark, `audit_verdict: FAIL`, SHA-256: `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`）
- **参照 SHA-256 マニフェスト**: `GSR-2027W03_SHA256_MANIFEST.json`（SHA-256: `8de9f987c03b3b91a724e80e843e400d4bdbbae632ee8d7e68e1f1ee29a7b74c`）

---

## 1. 永久除外・開発凍結リスト（単純反転・事後フィルター・局所スパイク／多重検定ノイズ救済厳禁）

- `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`（W46–W47）
- `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了・W49–W51／EURUSD・GBPUSD 2022–2026 ロンドン16:00帯および USDJPY 東京09:55帯は既閲覧ロック）
- `GSR-VOLBRK-001`（非定時Parkinson圧縮ブレイク順張り 5分BO、全3通貨・W52）
- `GSR-CROSSLL-001`（全時間帯3通貨同時フルティック・クロス通貨リード・ラグ乖離 5分BO、AUDJPY・`GSR-2027W01` Track A）
- `GSR-FXVOL-001`（M15 Parkinson圧縮ブレイクアウト・固定RR 1:2.0・SL `1.0*ATR14_M15`、3通貨・`GSR-2027W01` Track B：圧縮-SLパラドックス確定）
- `GSR-LIQSHIFT-001`（流動性レジーム切替・ストップ掃討吸収 5分BO、全3通貨・`GSR-2027W02` 候補1）：IS `REJECTED`・永久凍結（36対策効率比 `0.919〜1.078`、符号反転・事後フィルター救済禁止）。
- `GSR-EVTOPEN-001`（未踏4大実需イベント境界 × 3通貨 × 2方向 × 3コホート＝72系列 5分BO・`GSR-2027W02` 候補2）：IS `REJECTED`・永久凍結（`0/72` 通過、局所スパイク・`M=24` ノイズ救済禁止）。
- **`GSR-FXSES-001`**（50,000円国内25倍 FX M30アジアレンジブレイク 12系統対称評価・`GSR-2027W03` 本命）：IS `REJECTED`・**永久凍結**（全ゲート通過 `0/12`、`AUDJPY/USDJPY CONT` は `+0.05〜+0.08 R` だが全件 `CLB_97.5% < 0` かつ月曜 `65.7%`・2020年 `48.9%` 偏在、`EURUSD CONT` は `99.64%` 公式破産。**`MID_60_90M`・`ATR14_H1`・月曜日等の事後フィルター追加による救済を永久禁止**）。

---

## 2. 次週 `GSR-2027W04` の不変実行基盤 ＆ OOS 保護規約

- **データ正本**: M1 Pro ローカル IS専用 `float64` Parquet 42ファイル（`562,788,410` 行・`parquet_is_manifest.json` v1.3 SHA-256 `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）— 2022年以降 OOS 完全物理遮断（`max(ts_ms) < 1640995200000`, `oos_rows_inspected = 0`）。**`AUDJPY` 2022–2026 OOS 100% 未開封ロック維持**。
- **共通監査コア正本**: 凍結済み **`gsr_audit_core v1.0.0`**（`main d17dd12` 0バイト非改変）を全スクリプトで直接 import すること（`EPS = 1e-9`・公式審査モード `OFFICIAL_AUDIT` による `ruin_flag` ＆ `negative_balance_protection = True` ＆ Max DD 100% 上限・RAM 監視 Fail-Closed・HAC 97.5% CLB・Stationary Block Bootstrap）。
- **リソース共存規約**: `max_workers <= 4`・内部スレッド全 `"1"` 固定（`OMP / OPENBLAS / MKL / NUMEXPR / PYARROW`）、親・子合算 RSS 警戒 `22.0 GiB` / 上限 `24.0 GiB`、システム空き RAM 下限 `10.0 GiB`。

---

## 3. 次週 `GSR-2027W04` 本命戦略契約：`GSR-FXREG-001`（`FX_EXPANSION`）

W03 にて「スプレッド税の `1.93%〜4.42% R` 圧縮」と「円クロス順張り（アジア＝JPY ホームマーケット均衡破壊）vs `EURUSD` 逆選択（ロンドン＝EUR ホームマーケット流動性掃討）」の経済構造差が実証されたことを受け、次週 **`GSR-2027W04`** は新規独立仮説 **`GSR-FXREG-001`（Cross-Session Regime-Aligned Expansion — 50,000円・国内25倍 `FX_EXPANSION`）** を事前登録・検証する。

### 3.1 対象通貨ペア・方向・出口の事前固定（多重検定自由度 `M = 2` 最小化）
- **対象通貨ペア（2 通貨のみ）**:
  - **`USDJPY`**
  - **`AUDJPY`**（OOS 2022–2026 100% 未開封保護対象）
- **`EURUSD` 除外の経済的根拠**: ロンドン時間帯は EUR 自国ホームマーケットであり、W03 にて `CONT 99.64%` 公式破産および `EARLY_30M 41.60%` 先着逆選択（ポートフォリオ DD を `68.2% -> 74.8%` へ悪化）が確認されたため事前除外とする。
- **方向モード**: **`CONTINUATION` のみ（1 方向）**
- **出口モード**: **`EXIT_B_BE_TRAIL` のみ（1 出口）**
  - `+1.0R` 実スプレッド／コスト込み建値（BE）移動 ＋ `1.5 * ATR14_H1` 単調トレーリング SL
  - フルティック厳密 Bid/Ask 逐次走査（同一ティック SL 最優先・Look-ahead ゼロ）
  - **Spark ガード①**: `min(15:30 America/New_York, 20:30 UTC)` 強制時間決済（NY ロールオーバー完全回避）
- **多重検定数**: **`bonferroni_m = 2`**（2 通貨 × 1 方向 × 1 出口）
- **SL 定義**: `planned_sl_pips = max(15.0, 15.0 * median_spread_60s_pips, 1.0 * atr14_h1_pips)`、`CORE_SL_LE_45P` を主評価コホートとし `EXCESS_SL_GT_45P` を分離追跡する。

### 3.2 2 つの因果レジームゲート（厳密に `ts_ms < decision_ts_ms` の完了バーのみ使用）

1. **Gate A（H4 Trend-Alignment Filter / 上位時間軸トレンド整合）**:
   - 厳密に `< decision_ts_ms` で完了した直近 `30` 本の H4 終値から OLS 線形回帰傾き $\beta_{H4}(t)$ を算出し、直近完了 H4 の `ATR14_H4(t)` で無次元化した正規化ドリフトを定義する：
     $$Z_{\text{trend}}(t) = \frac{\beta_{H4}(t)}{\text{ATR}_{14, H4}(t)}$$
   - ブレイク方向 $d_t \in \{+1, -1\}$ が上位トレンドと一致する条件 $d_t \cdot Z_{\text{trend}}(t) > \theta_0$ を課す。
   - **事前登録閾値（厳格分離）**: 主登録 **`theta_0 = 0.0`**、単一感度確認 **`theta_0 = 0.10`**（その他の閾値探索は禁止）。
2. **Gate B（H1 Volatility-Expansion Filter / ボラティリティ拡張確認）**:
   - 厳密に `< decision_ts_ms` の直近完了 H1 の `ATR14_H1(t)` が過去 20 営業日中央値を上回るボラティリティ拡張レジームのみを参入対象とし、低ボラ `FLOOR_15P` ノイズ日を排除する：
     $$\mathcal{V}_{\text{regime}}(t) = \frac{\text{ATR}_{14, H1}(t)}{\text{Med}_{20d}(\text{ATR}_{14, H1})} \ge 1.0$$

### 3.3 50,000円・国内25倍レバレッジ資金管理契約（Spark ガード③）
| 項目 | 契約仕様 |
| :--- | :--- |
| 初期資金 / 国内レバレッジ | **`50,000 JPY`** / **国内 25 倍** |
| Mode 1（統計検証主軸） | **`1R = 500 JPY`**（初期資金 `50,000 JPY` の `1.0%`） |
| Mode 2（実戦マイクロロット） | **`0.01 lot` 固定（1,000通貨）** ＆ **動的マイクロロット `0.01..0.03 lot`** |
| 最大ドローダウン上限 | **`Max DD <= 25.0%`**（`ruin = False`） |
| 2 通貨同時保有リスク上限（Spark ガード③） | **`<= 2.0%`（`1,000 JPY`）**（2通貨同時発火時の合算リスクおよび証拠金維持率を厳格拘束） |
| 公式審査モード | `gsr_audit_core v1.0.0` `OFFICIAL_AUDIT` |

### 3.4 既閲覧 IS セッション向け強化ハードル（Anti-Snooping 厳格審査）
`GSR-FXREG-001` は W03 で既閲覧となったロンドン開場セッションを対象とするため、通常基準より一段厳しい強化ハードルを事前契約する：

1. **Primary Gate 2（統計的有意性強化）**:
   - **`s01 (+0.1p) CLB_97.5%(t) > +0.05 R`**（通常の `> 0` から `+0.05 R` へ引き上げ）
   - かつ **`Bonf(2) CLB > 0`** かつ **`Boot CI 下限 > 0`**
2. **Robustness Gate 3（年次・曜日偏在耐性）**:
   - WF `EARLY (2015–18)` および `LATE (2019–21)` ともに **`E[R] > 0`**
   - 全 7 年次安定性確認
   - **Best-Year-Excluded（例：2020 年除外）`E[R] > 0`**
   - **Monday-Excluded（火〜金）ストレステスト `E[R] > 0`**（注：月曜日はトレード対象から除外しない。火〜金チェックは純粋に W03 型月曜偏在を防ぐ監査ガードレールである）
3. **Execution Gate 5（摩擦・資金耐性）**:
   - **`s02 (+0.2p) E[R] > 0`**
   - かつ **Mode 1 ＆ Mode 2-A の双方で `Max DD <= 25.0%`（`ruin = False`）**

### 3.5 運用ワークフロー注記（ガバナンス）
- 月曜第 1 工程チャットは恒久除外せず、ゼロベースの新規市場調査が必要な局面では引き続きオンコール活用する。
- 標準化された高速検証サイクル（Stage 1 ➔ Stage 2 ➔ Spark 監査 ➔ Stage 3 クローズ）は `00_Command_Bus × Antigravity × Spark` 連携で運用する。

<!-- RESEARCH_TRACE_END -->
