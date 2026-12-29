# GSR-2027W08 Stage 3 ➔ GSR-2027W09 Stage 1 公式引き継ぎ書（主要 3 通貨 FX 全探索正式卒業 ＆ Phase 3 Step 3-A『金スポット `XAUUSD` 防弾検証工場横展開』着手契約）

- **作成日**: `2026-12-30 JST`
- **発出元 / レコードID**: `GSR-2027W08-S3-CLOSE` / `GSR-202701-W4-WED`
- **引き継ぎ先**: `GSR-2027W09` Stage 1（**`PHASE3_STEP3A_GOLD_SPOT_XAUUSD`** — 非FX非ゼロサム資産クラス第1陣）
- **承認根拠**: **`OWNER_OPTION_A_APPROVED_2026-12-30_JST`**（オーナー案 A 承認：W08 ファストクローズ・主要 3 通貨 FX 全探索正式卒業・Phase 3 Step 3-A 金スポット `XAUUSD` への横展開承認）
- **Spark 独立監査ステータス（W08）**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`（ゼロ捏造原則厳守・総監督 Python 独立検算で全 12 系列 ＆ 10,671 明細行一致確認済）
- **参照公式裁定書 / 週次総括**: `GSR-2027W08_decision.md`（SHA-256: `badc2bb844ed90ab1093686dd20c5b5d3cfb9b6d03ce08ba74fb16ee16fe4bf3`） / `GSR-2027W08_Executive_Audit_and_Weekly_Summary_2026-12-30.md`（SHA-256: `a9f2affd0636fa37a0f5e5d2c0a4b4af265c757b110d63d944d6eca18eb03ffd`）
- **配布同期契約**: **3拠点 5コピー単一 SHA-256**（Repo `00_Project_Control` / Repo S3 ミラー / Repo S1 ミラー / Google Drive S3 / Google Drive S1）

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W4-WED | 次期引き継ぎ（主要3通貨FX全探索正式卒業［W46-W08: 23戦略・12敗因］➔ Phase 3 Step 3-A 金スポット XAUUSD 工場横展開＋W08一次公式 US2Y/VIX/SP500 ISマクロキャッシュ再利用 ➔ Step 3-B US500/JP225 ➔ Step 3-C 株・暗号資産） | W08 Stage 3 ➔ W09 Stage 1 引き継ぎ]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W08; GSR-FXCARRY-001; GSR-2027W08_decision.md; GSR-2027W08_Executive_Audit_and_Weekly_Summary_2026-12-30.md; OWNER_OPTION_A_APPROVED_2026-12-30_JST; macro_is_manifest_gsr_2027w08.json; knowledge/compiled/stage1_label_free_brief.md
record_id: GSR-202701-W4-WED
session_title: GSR-2027W08 Stage 3 ➔ GSR-2027W09 Stage 1 公式引き継ぎ書
case_id: GSR-202701-W4-WED
parent_case_id: GSR-2027W08
decision: GRADUATED_FROM_FX_TO_PHASE3_STEP3A_XAUUSD (Major 3-pair FX exploration permanently graduated after 23 cases / 12 failures across price-only 5 domains + Phase 2 macro carry; W09 launches Phase 3 Step 3-A Gold spot XAUUSD reusing gsr_audit_core v1.0.0 + KC01 + W08 primary US2Y/VIX/SP500 IS macro cache)
oos_locked: true (IS 2015-2021 only; USDJPY/EURUSD FX OOS untouched; XAUUSD OOS >=2022-01-01 must be physically isolated from Day 1)
-->
```

---

## 1. 主要 3 通貨 FX 全探索の正式卒業宣言（W46–W08：23 戦略・12 敗因）

1. **W08 `GSR-FXCARRY-001`（Phase 2 初戦）確定結果**:
   - 一次公式日次 2 年国債利回り差 4 本＋CBOE VIX＋Yahoo `^GSPC` S&P500 を厳格因果ラグ（観測日 `D` ➔ `D 22:00Z` ➔ `D+1 02:00Z`）で結合し、スワップを `+0.0414 R`（50bp/年控除後）の追い風へ反転させることには成功。
   - しかし Stage 2 フルティック厳密 Bid/Ask 監査（`554,954,088` ティック・`10,671` 明細行）で公式 `M=2`（`EXIT_A`）は **`0 / 2` 不通過**（Track A `1/4`: `+0.0260 R, CLB -0.1075, Mode 1 DD 32.72%, Mode 2-A DD 55.92%, Reverse A +0.0241 R`；Track B `2/4`: `+0.0170 R, CLB -0.3358, WF後半 -0.1254, BYE -0.0825`）、副次 `EXIT_B`（`0/2`）・2通貨JPY（`-0.0377 R`）・合成 A+B（`+0.0266 R / CLB -0.1008`）も全不通過となり **`IS_FAIL_PERMANENT_FREEZE`** 確定。
2. **正式卒業・永久禁止領域**:
   - **W46–W08（23 戦略・12 敗因）を経て、主要 3 通貨 FX（`AUDJPY / EURUSD / USDJPY`）における価格オンリー 5 領域および Phase 2 短期・中期金利差キャリー/VIX ヘッジの全探索を正式卒業する。**
   - 今後、主要 3 通貨 FX での `EURUSD` 単独・`EXIT_B` 単独・`2020–2021` 単独・`EST` 単独・`n=4` 孤立セル・`50/100bp` 閾値変更などの事後救済および追加スライシングを永久に禁止する。
3. **OOS 保護資産の引き継ぎ状態**:
   - W08 は価格・マクロとも完全 IS 限定（`oos_rows_inspected = 0`, OOS マクロ `5,566` 行物理破棄）。`USDJPY / EURUSD` 2022–2026 非フィキシング帯域は依然 100% 無傷（`UNTOUCHED_LOCKED`）のまま保全されている。

---

## 2. Phase 3 ロードマップ：Priority 1 — Step 3-A 金スポット（`XAUUSD`）着手順（開始週: `GSR-2027W09`）

完成済みの防弾検証工場（`gsr_audit_core v1.0.0` ＋ `KC01 (23+12)` ＋ Command Bus ＋ IS/OOS 物理分離 Parquet ビルダー）および **W08 で構築済みの一次公式日次マクロ IS キャッシュ（US 2Y Treasury / CBOE VIX / S&P500 — `2014H2–2021` IS 限定、`is_2014h2_2021_macro_long_gsr_2027w08.parquet`, SHA-256: `da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05`）** をそのまま流用し、非ゼロサム・インフレ／実質金利・安全資産ドリフトを持つ **金スポット（`XAUUSD`）** へ横展開する。

### 2.1 W09 Stage 1 必須チェックリスト（Pure Label-Free ＆ IS/OOS 物理分離）
1. **`XAUUSD` データ調達 ＆ IS/OOS 物理分離確認**:
   - ローカル M1 Pro（`C:\GSR_EdgeDiscovery\data\...`）および Google Drive 上における `XAUUSD` M1・Tick CSV の保有有無をまず点検する。
   - 未保有の場合は Dukascopy 等の無料一次データ取得手順を設計し、既存 `tools/build_is_parquet_cache.py` の物理分離規律（**IS `2015-01-01..2021-12-31` のみ読取・2022年以降価格 `0` 行読取・`float64` Parquet 化・SHA-256 マニフェスト固定**）と 100% 同一基準で独立 `XAUUSD` IS Parquet キャッシュを構築する（既存の FX 42 本番 IS Parquet および `tools/build_is_parquet_cache.py` 自体は 0 バイト非改変とし、専用ラッパーまたは新規ビルダーで隔離管理すること）。
2. **50,000円口座・最小取引単位 / 国内 CFD 証拠金制約の事前確認**:
   - 国内 20〜25 倍 CFD / FX 口座における `XAUUSD` 最小ロット（`1 oz = 0.01 lot`、または業者最小単位）の必要証拠金（例：金 `$1,800/oz × 110 JPY/USD ÷ 20 = 約 9,900円`）、実測 Bid/Ask スプレッド税（`% R`）、およびロング／ショート別スワップ（ファンディングコスト）特性を Stage 1 Label-Free で必ず事前監査する。
3. **W08 一次公式マクロ IS キャッシュの再利用（＋ 実質金利拡張検討）**:
   - W08 構築済みの **US 2Y 国債利回り（`r_usd_2y_pct`）・CBOE VIX（`vix_close`）・S&P500（`sp500_close`）**（`macro_is_manifest_gsr_2027w08.json` SHA-256 `ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737`、IS `<= 2021-12-31` 厳格切断済）をそのまま再利用する。
   - 必要に応じて、金の最重要ファンダメンタル駆動因である **米国 10 年実質金利（FRED `DFII10` 等・無料一次日次系列・IS `<= 2021-12-31` 厳格切断・`>= 2022-01-01` 物理破棄）** の追加導入を Stage 1 で検討・因果ラグ固定する。
4. **ゼロベース `M = 2` 事前登録（Label-Free 設計）**:
   - 例：**Track A（マクロ順張り／実質金利低下・安全資産トレンド継続）** vs **Track B（ボラ非対称性・安全資産押し目／リスクオフ初動ドリフト）** のように、金の非ゼロサム経済リスクプレミアムに根差した直交 2 仮説を Label-Free で事前数値凍結する（勝敗・PnL・R・EV・MFE/MAE・未来値 0 bit 厳守）。

### 2.2 後続 Phase 3 ロードマップ
- **Step 3-B**: 株価指数 CFD（`US500` / `JP225` — 長期正ドリフト・オーバーナイトプレミアム・月末/週次リバランス・高 VIX 平均回帰）
- **Step 3-C**: 個別株 / 暗号資産等（ファンディングレート裁定・構造的モメンタム等）

---

## 3. W09 Stage 1 起動時の必読入力契約（KC01 Label-Free 準拠）

1. `00_Project_Control/MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`
2. `00_Project_Control/GSR-2027W08_Stage3_to_W09_Stage1_Handover.md`（本書・5コピー単一 SHA-256）
3. `knowledge/compiled/stage1_label_free_brief.md`（KC01 23 戦略・12 敗因 最新コンパイル済 Label-Free 要約）
4. `knowledge/compiled/explored_space_matrix.md`（KC01 最新探索済み空間マトリクス）
5. `research/gsr_2027w08/macro_is_manifest_gsr_2027w08.json`（再利用する W08 一次公式 US2Y/VIX/SP500 IS マクロマニフェスト）
6. 不変実行基盤：`gsr_audit_core v1.0.0`（0バイト非改変）、`max_workers <= 4`・内部スレッド全 `"1"` 固定・RSS 上限 `24.0 GiB`・空き RAM 下限 `10.0 GiB`。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『金（`XAUUSD`）の“ロング・スワップコスト”はキャリー以上に厳しい落とし穴になり得るか？』**:
  - 極めて重要な先回り点検ポイントである！ 金は法定通貨と異なり利息を生まないため、レバレッジ CFD / スポット証拠金取引で `XAUUSD` ロングを数週間保有すると、米金利水準に連動したマイナス・スワップ（ファンディング・コスト）が発生する。したがって W09 でも W08 と同じく「純スポットドリフト（`s01_noswap`）」「米2Y金利連動の現実的ファンディング控除（`s01_base`）」「厳格ストレス（`s02_stress`）」を分離監査し、スワップコストに負けない保有期間とリスクプレミアム設計を行うことが不可欠である。
- **ちゃぶ台返し②：『50,000円口座で `XAUUSD` 0.01 lot（1 oz）はボラティリティ過大で破産しないか？』**:
  - 金価格が `$1,200〜$2,000/oz`（IS 2015–2021）のとき、`1 oz` の 1% 変動は `$12〜$20`（約 `1,300〜2,200円` ＝ 5万円口座の `2.6%〜4.4%`）。つまり D1 ATR（約 `$15〜$25`）を 1.0x SL に置くと 1 トレード損失が `2,000〜3,000円`（`4〜6%`）になり得る。だからこそ W09 Stage 1 では **Label-Free 段階で 1 oz 固定時の 1R 実効円額・必要証拠金・最大同時保有上限（基本 1 ポジション単独）を厳密計算し、5万円口座の物理的耐性を先に証明してから Stage 2 に進む** 規律が命綱となる。

<!-- RESEARCH_TRACE_END -->
