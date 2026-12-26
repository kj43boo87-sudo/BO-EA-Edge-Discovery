# GSR-202612-W5-FRI 第3工程 → 次週（GSR-2027W03 `FX_EXPANSION`：`GSR-FXSES-001`）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202612-W5-FRI | 次週引き継ぎ（GSR-2027W03 `FX_EXPANSION` 本命 `GSR-FXSES-001`） | `GSR-LIQSHIFT-001` ＆ `GSR-EVTOPEN-001` 永久凍結・5分BO撤退・M30セッション跨ぎFX転換]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W02; GSR-LIQSHIFT-001; GSR-EVTOPEN-001; GSR-LIQSHIFT-001_LOSS_FORENSICS; GSR-202701-W1-SPARK; GSR-2027W02_decision.md; GSR-2027W02_SHA256_MANIFEST.json; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202612-W5-FRI
session_title: 第3工程から次週（GSR-2027W03 `GSR-FXSES-001`）第1工程への引き継ぎ指示書
case_id: GSR-202612-W5-FRI
parent_case_id: GSR-2027W02
decision: REJECTED (GSR-LIQSHIFT-001 & GSR-EVTOPEN-001 Permanently Frozen) -> GSR-2027W03 FX_EXPANSION (GSR-FXSES-001)
oos_locked: true (AUDJPY 2022-2026 100% Untouched; All OOS Intact)
-->

- **発行日**: `2026-12-25 JST`（ローカル確定同期: `2026-12-26 JST`）
- **配布原則**: 本書は M1 Pro `00_Project_Control`・第3工程フォルダ（`執行監査・週次総括・Git資産整理`）・第1工程フォルダ（`トレード手法の市場調査＆データ点検`）の **3拠点すべてにバイト完全同一・単一 SHA-256** で同期する。
- **参照裁定書**: `GSR-2027W02_decision.md`（SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`）
- **参照独立監査**: `GSR-202701-W1-SPARK.md`（Aegis / Spark, `audit_verdict: FAIL`, SHA-256: `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d`）
- **参照 SHA-256 マニフェスト**: `GSR-2027W02_SHA256_MANIFEST.json`（SHA-256: `dc0e63140f968ae7bbf9f575a95e7b5bfc7a61b0f0ce7554fae6f560a4262e1a`）

---

## 1. 永久除外・開発凍結リスト（単純反転・事後フィルター・局所スパイク／多重検定ノイズ救済厳禁）

- `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`（W46–W47）
- `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了・W49–W51／EURUSD・GBPUSD 2022–2026 ロンドン16:00帯および USDJPY 東京09:55帯は既閲覧ロック）
- `GSR-VOLBRK-001`（非定時Parkinson圧縮ブレイク順張り 5分BO、全3通貨・W52）
- `GSR-CROSSLL-001`（全時間帯3通貨同時フルティック・クロス通貨リード・ラグ乖離 5分BO、AUDJPY・`GSR-2027W01` Track A）
- `GSR-FXVOL-001`（M15 Parkinson圧縮ブレイクアウト・固定RR 1:2.0・SL `1.0*ATR14_M15`、3通貨・`GSR-2027W01` Track B：圧縮-SLパラドックス確定）
- **`GSR-LIQSHIFT-001`**（流動性レジーム切替・ストップ掃討吸収 5分BO、全3通貨・`GSR-2027W02` 候補1）：IS `REJECTED`・永久凍結（`0/192` セル・全3通貨5万円公式破産・36対策効率比 `0.919〜1.078` により、**単純符号反転および事後フィルター追加による救済を永久禁止**）。
- **`GSR-EVTOPEN-001`**（未踏4大実需イベント境界 × 3通貨 × 反転/順張り × 3コホート 5分BO・`GSR-2027W02` 候補2）：IS `REJECTED`・永久凍結（`0/72` 通過・Top-1 も `CLB -0.0438 / Bonf(24) p=1.0000`・9セル孤立スパイク2件も `Bonf(216) CLB < 0` により、**局所スパイクおよび `M=24` 多重検定ノイズの事後切り出し救済を永久禁止**）。

---

## 2. 次週 `GSR-2027W03` の不変実行基盤 ＆ OOS 保護規約

- **データ正本**: M1 Pro ローカル IS専用 `float64` Parquet 42ファイル（`562,788,410` 行・`parquet_is_manifest.json` v1.3 SHA-256 `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）— 2022年以降 OOS 完全物理遮断（`max(ts_ms) < 1640995200000`, `oos_rows_inspected = 0`）。**`AUDJPY` 2022–2026 OOS 100% 未開封ロック維持**。
- **共通監査コア正本**: 凍結済み **`gsr_audit_core v1.0.0`**（`main 2b7302a` 0バイト非改変）を全スクリプトで直接 import すること（`EPS = 1e-9`・公式審査モード `OFFICIAL_AUDIT` による `ruin_flag` ＆ `negative_balance_protection = True` ＆ Max DD 100% 上限・RAM 監視 Fail-Closed・HAC 97.5% CLB・Stationary Block Bootstrap）。
- **リソース共存規約**: `max_workers <= 4`・内部スレッド全 `"1"` 固定（`OMP / OPENBLAS / MKL / NUMEXPR / PYARROW`）、親・子合算 RSS 警戒 `22.0 GiB` / 上限 `24.0 GiB`、システム空き RAM 下限 `10.0 GiB`。

---

## 3. 次週 `GSR-2027W03` 本命戦略契約：`GSR-FXSES-001`（`FX_EXPANSION`）

W46〜`GSR-2027W02` により「5分BO（ペイアウト `1.85` / BE `54.0541%`・右裾切り捨て）」の限界が数理的に確定したことを受け、次週 **`GSR-2027W03`** は右裾リターンを解放できる非対称ペイオフ戦略 **`GSR-FXSES-001`（`FX_EXPANSION`）** へ正式転換する。

### 3.1 対象通貨ペア
- **`AUDJPY`**（PRIMARY / OOS 2022–2026 100% 未開封保護対象）
- **`EURUSD`**
- **`USDJPY`**

### 3.2 50,000円・国内25倍レバレッジ資金管理契約（Spark ガード③ 組込済）
| 項目 | 契約仕様 |
| :--- | :--- |
| 初期資金 / 国内レバレッジ | **`50,000 JPY`** / **国内 25 倍** |
| Mode 1（統計検証主軸） | **`1R = 500 JPY`**（初期資金 `50,000 JPY` の `1.0%`） |
| Mode 2（実戦マイクロロット） | **`0.01 lot` 固定（1,000通貨）** ＆ **動的マイクロロット上限 `0.03 lot`** |
| 最大ドローダウン上限 | **`Max DD <= 25.0%`** |
| 同時3通貨リスク合算上限（Spark ガード③） | **`<= 2.0%`**（3通貨同時発火時の合算リスクおよび必要証拠金維持率を事前契約で厳格拘束） |
| 公式審査モード | `gsr_audit_core v1.0` `OFFICIAL_AUDIT`（`ruin_flag`, `negative_balance_protection = True`） |

### 3.3 執行ルール・エグジット対比・絶対防壁（Spark ガード①② 組込済）
1. **時間軸・エントリー時刻**:
   - **M30 確定足** エントリートリガー（1通貨 1日 1エントリー上限）。
   - アジアレンジ定義：`00:00..06:59 UTC` または London-DST 整合の `08:00 Europe/London` 直前 6 時間レンジ。
   - ブレイク監視窓：`08:00..11:30 Europe/London`（DST 自動整合）。
2. **圧縮-SL パラドックス防止 SL 定義**:
   - `SL_pips = max(15.0, 15.0 * median_spread_60s, 1.0 * ATR14_H1)`
   - コア評価コホートは `sl_pips <= 45.0` とし、`sl_pips > 45.0` は破棄せず排他スライスとして別途追跡する。
3. **Exit A（主軸：強制時間決済 Time-Stop — Spark ガード①）**:
   - **`min(15:30 America/New_York, 20:30 UTC)`** にて強制クローズし、NY ロールオーバー帯（`21:00–22:00 UTC`）のスプレッド急拡大・ギャップ貫通リスクを完全遮断する。
4. **Exit B（副軸：建値移動＋ATR トレーリング比較 — Spark ガード②）**:
   - **`+1.0R` 到達時に実スプレッド／コスト込みで建値（BE）移動** ＋ **`1.5 * ATR14_H1` トレーリング SL**。
   - **M30 OHLC 内順序仮定（Look-ahead）厳禁**: 保有中の M1 / ティック IS Parquet を時系列逐次走査し、同一バー内での SL と BE/トレーリング衝突時は **厳格に SL 先行（SL-first）** で保守判定する。
5. **方向対称テスト（事前登録・多重検定補正必須）**:
   - Stage 2 において **Breakout Continuation（順張りブレイク）** と **Judas Swing Reversion（ロンドン・フェイクアウト逆張り）** の両方向を事前登録で対称評価し、多重検定補正（Bonferroni 等）を併記する。
6. **厳密 Bid / Ask 約定モデル**:
   - `BUY` は **Ask でエントリー / Bid でエグジット**、`SELL` は **Bid でエントリー / Ask でエグジット** とし、`pre_signal_spread_pips` に追加スリッページ（`+0.0p / +0.1p / +0.2p`）を重畳して摩擦耐性を評価する。

### 3.4 第1工程（Stage 1）ラベルフリー・マイクロ構造特徴量 5 指標（Spark Judas Swing 提言 2 特徴量組込済）

第1工程では勝敗ラベルを一切結合せず（`label-free`）、M30 確定足 `t` 以前の情報のみ（Look-ahead ゼロ）から以下の 5 特徴量を IS 機会台帳へ算出・プロファイルする：

1. **`eta_break_2h`**: 直前 2 時間の M1 パス効率比（Path Efficiency Ratio）。
2. **`lambda_surge_m30`**: M30 ティック件数急増比（Tick Count Surge Ratio）およびスプレッド拡大比。
3. **`z_brk_atr_h1`**: `(Close_t - boundary) / ATR14_H1`（ブレイク確定足のレンジ境界からの H1-ATR 正規化貫通度）。
4. **`asia_compression_dwell_idx`**（**Spark 提言①**）：アジアレンジ幅の過去 20 日 ATR に対する圧縮度 × レンジ上限／下限帯域への境界滞留非対称性（ストップ密集による Judas Swing 標的度の事前識別）。
5. **`break_bar_out_of_range_dwell_ratio_15s`**（**Spark 提言②**）：M30 ブレイク確定足内部の 15 秒サブバー（120 本）における境界外滞留比率およびスプレッド回復度（瞬間スパイク型フェイクアウトと持続的本ブレイクのマイクロ構造分離）。

<!-- RESEARCH_TRACE_END -->
