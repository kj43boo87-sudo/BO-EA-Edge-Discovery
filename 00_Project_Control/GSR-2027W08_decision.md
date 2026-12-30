# GSR-2027W08 Decision Record — `GSR-FXCARRY-001` Phase 2 初戦（一次公式 2 年国債金利差キャリー × VIX/S&P500 リスクオフ統合 `M=2`）最終裁定（`IS_FAIL_PERMANENT_FREEZE` ＆ 主要 3 通貨 FX 全探索正式卒業 ➔ Phase 3 Step 3-A 金スポット `XAUUSD` 移行確定）

- **Pipeline Case ID**: `GSR-2027W08`（第3工程レコードID: `GSR-202701-W4-WED` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W08-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`PHASE2_EXTERNAL_MACRO_CARRY_AND_CROSS_ASSET`)**: **`GSR-FXCARRY-001`**（オーナー一任ロードマップ第1陣 Phase 2 初戦・完全ゼロベース事前登録 `M = 2` — 一次公式発行体 6 日次外部マクロ系列［米国財務省 2Y / 日本財務省 2Y / 豪 RBA Table F2 2Y / ドイツ連銀 2Y / CBOE VIX / Yahoo `^GSPC` S&P500；月次フォールバック `0` 件・合成データ `0` 件・IS `2014-07-01..2021-12-31` 限定・`>= 2022-01-01` 計 `5,566` 行物理破棄］を厳格因果ラグ［観測日 `D` ➔ `D 22:00Z` ➔ 翌営業日 `D+1 02:00Z` 後方 `merge_asof`、bfill 禁止］で 3 通貨 IS フルティック Parquet［`554,954,088` ティック・`missing_entries=0`・全 `10,671` 明細行］へ結合し、`EXIT_A_TIMESTOP`・1ポジ/通貨ライブスロット解放ポートフォリオで **Track A（3通貨 10営業日プラスキャリー順張り `n=543`）** vs **Track B（2通貨 JPY 5営業日リスクオフ巻き戻しヘッジ `n=131`）** を評価＋事前登録二次診断 `EXIT_B`［`n=692 / 153`］・2通貨JPY参考・合成 A+B 参考・逆方向反証を完遂）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Owner Authorization**: **`OWNER_OPTION_A_APPROVED_2026-12-30_JST`**（オーナー案 A 承認：W08 `GSR-FXCARRY-001` をファストクローズし、主要 3 通貨 FX 全探索［価格オンリー 5 領域＋Phase 2 外部マクロキャリー］から正式卒業して、完成済みの防弾検証工場および W08 構築済み一次公式 `US 2Y / VIX / S&P500` IS マクロキャッシュを流用し **Phase 3 Step 3-A: 金スポット `XAUUSD`** へ移行）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: Spark 独立監査はオーナー承認ファストクローズにより省略（IS `0/2` 不通過［Track A `1/4`・Track B `2/4`］・OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全 12 系列の `spot + swap` 分解、Newey-West HAC `CLB / Bonf(2) / Bonf(4)`、`Cochran Q / I^2`、`WF / COVID / BYE`、9セル＋SP500保存則、Mode 1 資金曲線［ruin 停止含む］、およびローカル SSD 全 `10,671` 明細行の一致を確認済）。虚偽の Spark 監査レポートは一切生成していない。
- **Decision Date**: `2026-12-30 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-FXCARRY-001` Track A / Track B × `EXIT_A` / `EXIT_B`・2通貨JPYキャリー・A+B合成の全系統を永久凍結確定 ＆ 主要 3 通貨 FX 全探索［W46–W08：23 戦略・12 敗因］を正式卒業**）
- **W09 Graduation Gate Verdict**: **`GRADUATED_FROM_FX_TO_PHASE3_STEP3A_XAUUSD`**
- **OOS Protection**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0`**（価格 Parquet・外部マクロキャッシュの双方とも IS `<= 2021-12-31` 限定、OOS マクロ `5,566` 行物理破棄、2022年以降 OOS へ 1 バイトも非接触。`USDJPY / EURUSD` 非フィキシング帯域および D1 OOS 帯域は完全無傷維持）
- **MQL4 / EA 工学ステータス**: `GSR_FXCARRY_001.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W08_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W4-WED | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE 確定・主要3通貨FX全探索正式卒業・OOS完全未開封維持・オーナー案A承認ファストクローズ［Spark省略・総監督Python独立検算全10,671明細行一致］・KC01 23+12 Append-Only更新・W09 Phase 3 Step 3-A 金スポット XAUUSD 工場横展開確定） | GSR-2027W08 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W08; GSR-FXCARRY-001; GSR-2027W08-S1-FXCARRY-001; GSR-2027W08-S2-FXCARRY-001; GSR-2027W08-S3-CLOSE; OWNER_OPTION_A_APPROVED_2026-12-30_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W08_SHA256_MANIFEST.json
record_id: GSR-202701-W4-WED
session_title: GSR-2027W08 総監督最終裁定書（GSR-2027W08_decision.md）
case_id: GSR-202701-W4-WED
parent_case_id: GSR-2027W08
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-FXCARRY-001 Track A [1/4] & Track B [2/4] under EXIT_A and EXIT_B [0/2], 2-pair JPY carry, and A+B combined permanently frozen; zero OOS touched; Spark waived by owner fast-close with Director 100% independent Python reconciliation of all 12 series and 10,671 outcome rows; Major 3-Pair FX Exploration formally graduated after 23 cases / 12 failures; KC01 updated to 23 cases + 12 failures; W09 pivots to Phase 3 Step 3-A Gold spot XAUUSD reusing W08 US2Y/VIX/SP500 IS macro cache)
oos_locked: true (IS 2015-2021 only for both price and macro; oos_rows_inspected=0; 5,566 OOS macro rows discarded)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（`EXIT_A_TIMESTOP`・1ポジ/通貨ライブスロット解放）

| 公式系列 (`EXIT_A_TIMESTOP`) | `n` | 条件 1: `s01_base_50bp` 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress_100bp` `E[R]>0` | 条件 3: 頑健性（WF前後半`>0` & 最良年除`>0` & 黒字通貨） | 条件 4: 5万円国内25倍安全性（Mode 1 DD`<=25%` & Mode 2-A 損益`>0`, DD`<=25%`, `minMMR>=100%`） | 通過数 | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (`TRACK_A_EXIT_A_LSR_3PAIR`)**: 3通貨 10d プラスキャリー順張り | 543 | **FAIL** (`E[R]=+0.0260 R`, `CLB=-0.1075`, `Bonf(2)=-0.1267`, WR `34.8%`, PF `1.042`; 純スポット `-0.0155 R` + 実現スワップ `+0.0414 R` [`8.01d, +3.05p`]) | **PASS** (`+0.0098 R`) | **FAIL** (WF前半 **`-0.0017`** / 後半 `+0.0874`, 最良年(`2021`)除 `+0.0060`, 黒字通貨 `2/3` [`AUDJPY -0.0888, USDJPY +0.0191, EURUSD +0.1223`]) | **FAIL** (Mode 1: `57,054円`, DD **`32.72%`**; Mode 2-A: `59,382円` [`+9,382円`], DD **`55.92%`**, `minMMR 226.6%`) | **`1 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (`TRACK_B_EXIT_A_LSR_2PAIR`)**: 2通貨 JPY 5d リスクオフ巻き戻しヘッジ | 131 | **FAIL** (`E[R]=+0.0170 R`, `CLB=-0.3358`, `Bonf(2)=-0.3873`, WR `38.2%`, PF `1.031`; 純スポット `+0.0453 R` + 実現スワップ `-0.0283 R` [`4.69d, -2.17p`]) | **PASS** (`+0.0076 R`) | **FAIL** (WF前半 `+0.1708` / 後半 **`-0.1254`**, 最良年(`2018`)除 **`-0.0825`**, 黒字通貨 `2/2` [`AUDJPY +0.0232, USDJPY +0.0113`]) | **PASS** (Mode 1: `51,116円`, DD **`17.03%`**; Mode 2-A: `55,613円` [`+5,613円`], DD **`21.05%`**, `minMMR 521.9%`) | **`2 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |

### 1.1 事前登録二次診断・参考系列・逆方向反証（すべて `CLB < 0` 不通過）
- **`EXIT_B` 二次診断 (`0 / 2` FAIL)**:
  - `TRACK_A_EXIT_B_LSR_3PAIR` (`n=692`): `s01_base_50bp = +0.0205 R` (`CLB -0.0870`, `Bonf(4) -0.1166`, Mode 1 DD `38.12%`, Mode 2-A `+2,695円 / DD 67.22% / minMMR 146.5%`) → **FAIL**。
  - `TRACK_B_EXIT_B_LSR_2PAIR` (`n=153`): `s01_base_50bp = +0.1217 R` (`CLB -0.2187`, `Bonf(4) -0.3138`, Mode 1 DD `13.07%`, Mode 2-A `+16,676円 / DD 16.19%`) → **FAIL**。
- **`TRACK_A_2PAIR_JPY_CARRY`（2通貨JPY参考, `n=327`）**: 純スポット `-0.0741 R` + スワップ `+0.0364 R` = **`-0.0377 R`**（`CLB -0.2022`, Mode 2-A `-9,604円 / DD 58.71%`）→ **FAIL**。
- **`COMBINED_TRACK_A_PLUS_B_PORTFOLIO`（合成 A+B 参考, `n=642`, 相互排他率 `98.81%`）**: 純スポット `-0.0033 R` + スワップ `+0.0298 R` = **`+0.0266 R`**（`CLB -0.1008`, Mode 1 DD `28.33%`, Mode 2-A `+15,691円 / DD 48.32%`）→ **FAIL**。
- **逆方向反証（符号反転＋スワップ符号正直反転, `EXIT_A`）**:
  - **Reverse Track A (`n=559`)**: 純スポット **`+0.0964 R`** + マイナススワップ `-0.0724 R` = **`+0.0241 R`**（`CLB -0.1292`）— 正方向 Track A (`+0.0260 R`) と **ほぼ完全対称**！キャリーの方向性エッジがスポット変動に完全に呑み込まれている決定打。
  - **Reverse Track B (`n=152`)**: `s01_noswap -0.1027 R` / `s01_base_50bp = -0.0922 R`（`CLB -0.3235`）。

---

## 2. 構造的敗因の定量確定 ＆ 永久禁止とする事後救済抜け道

1. **『スワップ追い風反転の成功』と『スポット分散支配による超低 S/N』の同時実証**:
   - W08 は一次公式日次 2 年債利回り差の因果結合により、W06/W07 の負スワップ（`-0.032〜-0.034 R`）を **`+0.0414 R`（50bp/年控除後、`8.01` 実現スワップ日、`+3.05 pips`）のプラススワップ追い風へ反転させることには物理的に成功** した。
   - しかし、主要 G10 通貨の 5〜10 営業日スポット変動（SE `0.068〜0.178 R`）が微小なキャリー積立を完全に圧倒した結果、純スポット期待値は `-0.0155 R`、スワップ合算後でも `+0.0260 R`（`CLB -0.1075`, 9セル正CLB `0/9`）、5万円口座では **Mode 1 DD `32.72%` / Mode 2-A DD `55.92%`**（Bootstrap MDD `p95 = 63.4%`）の致命的ドローダウンを露呈した。さらに逆方向 Reverse Track A でも `+0.0241 R`（純スポット `+0.0964 R`）と同水準となり、金利差順張り自体の有意な超過収益（UIP 逸脱）は 50,000円・10営業日枠内で統計的に成立しなかった。
2. **Track B（VIX/S&P500 危機ヘッジ）の低頻度・レジーム脆弱性**:
   - 2017年は発火 `0` 件、2019年 `-0.4698 R`、2021年 `-0.3904 R`、最良年（2018年）除外 `-0.0825 R`、WF 後半 `-0.1254 R`、9セル正CLB は `n=4` の孤立セル 1 件のみ（`PSEUDO_PLATEAU_WARNING=True`）と統計的頑健性が欠如した。
3. **永久禁止とする事後救済抜け道（Goodhart 厳禁）**:
   - `EURUSD` 単独切り出し（`+0.1223 R`, `CLB -0.0836 < 0`）、`EXIT_B` 単独切替（Track B `+0.1217 R`, `CLB -0.2187 < 0`）、COVID `2020–2021` 単独（`+0.1469 R`）、`EST` 冬時間単独（Track B `+0.6117 R`）、`n=4` 孤立セル（`[3.0,inf)|[26,35)`）、金利差閾値 `50/100bp` 事後変更、および主要 3 通貨 FX における一切の追加スライシング・派生再探索を永久に禁止する。

---

## 3. 主要 3 通貨 FX 全探索の正式卒業 ＆ Phase 3 Step 3-A（金スポット `XAUUSD`）移行確定

オーナー案 A 承認（`OWNER_OPTION_A_APPROVED_2026-12-30_JST`）に基づき、以下を確定する（詳細は `GSR-2027W08_Stage3_to_W09_Stage1_Handover.md` 参照）：

1. **主要 3 通貨 FX 全探索（W46–W08：23 戦略・12 敗因）の正式卒業**:
   - 価格オンリー 5 領域（5分BO・定時フィキシング・イントラデイFX・単一D1 TSMOM・2脚クロスセクショナル相対強度）＋ Phase 2（一次公式日次 2Y 国債金利差キャリー＆VIX/S&P500 リスクオフヘッジ）の全 6 領域を完全網羅検証し、主要 3 通貨 FX の探索から潔く卒業する。
2. **Phase 3 Step 3-A（開始週 `GSR-2027W09`）：金スポット（`XAUUSD`）への防弾検証工場横展開**:
   - 完成済みの `gsr_audit_core v1.0.0` + `KC01 (23+12)` + Command Bus + IS/OOS 物理分離 Parquet ビルダーに加え、**W08 で構築・SHA-256 固定済みの一次公式日次マクロ IS キャッシュ（US 2Y Treasury / CBOE VIX / S&P500 — `2014H2–2021` IS 限定、`is_2014h2_2021_macro_long_gsr_2027w08.parquet` SHA-256 `da6ebe42...e05`）をそのまま流用** し、非ゼロサム・インフレ/実質金利・安全資産ドリフトを持つ金スポット（`XAUUSD`）へ横展開する。
   - 後続ロードマップ：`Step 3-B: 株価指数 CFD（US500 / JP225）` ➔ `Step 3-C: 個別株 / 暗号資産等`。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『なぜ Track A 正方向（`+0.0260 R`）と Reverse Track A 逆方向（`+0.0241 R`）がほぼ同じプラスになったのか？』**:
  - 一見パラドックスに見えるが答えは単純かつ残酷だ。正方向は「純スポット `-0.0155 R` + スワップ `+0.0414 R` = `+0.0260 R`」、逆方向は「純スポット `+0.0964 R` + スワップ `-0.0724 R` = `+0.0241 R`」（※ライブスロット解放のタイミング差とSL非対称でスポット符号が完全反転しない）であり、**どちらも `CLB -0.10〜-0.13` の純粋なゼロ近傍ノイズ帯**にある。つまり「主要 G10 通貨の為替レートは、10 営業日スケールでは 2 年債利回り差の方向へも逆方向へも有意には動かず、せいぜいスワップとノイズが相殺し合うだけ」という金融経済学の教科書的現実（高効率・低 S/N のゼロサム市場）を 5.5 億ティックで実証したのである。
- **ちゃぶ台返し②：『W08 のマクロ取得基盤は“失敗作”ではなく、Phase 3 金（`XAUUSD`）攻略の最強インフラになった』**:
  - W08 で「FRED SP500 の 10 年制限」や「月次金利フォールバックの罠」を突破して一次公式発行体から構築した **US 2Y 国債利回り・CBOE VIX・S&P500 の IS 限定日次キャッシュ（`2014-07-01..2021-12-31`・ゼロ欠損・ゼロOOSリーク）** は、実は FX よりも **金（`XAUUSD`）の三大ファンダメンタル駆動因（米金利・株式恐怖指数・リスク資産動向）** に直結する一級資産である。FX 卒業の瞬間に、次の戦場（`XAUUSD`）の弾薬がすでに手元に揃っている状態を作り上げた意義は極めて大きい。

---

## 5. W08 確定資産 SHA-256 参照（完全一覧は `GSR-2027W08_SHA256_MANIFEST.json`）

- `fetch_is_macro_gsr_2027w08.py`: `cec5864c6d245bac27bc459d1c9fd2f2bf02fb5fc4e040232f5592e0570b019d`
- `macro_is_manifest_gsr_2027w08.json`: `ff7516047b156e7edfa441cb00ab40e1103b3ab388b2dca8387a54651a9fc737`
- `stage1_profile_gsr_fxcarry_001.py`: `13dbbc5ed628e64feec98002eb7020d2c8f19387aca8019731efd3c5e190884b`
- `stage1_to_stage2_handover_manifest_gsr_fxcarry_001.json`: `8e9c7750f24c7749b45e115bef9d6ba19480202f9cf76b7bda38cac1fcf9ed1e`
- `GSR-2027W08_Stage1_FXCARRY001_Profile_Report.md`: `0501e84e56dc570a726a8b6f6a2a52717daf94e26a1210de01b927a3eb0aa085`
- `stage2_evaluate_gsr_fxcarry_001.py`: `5e02942e5fb31906217457f25b6ce4ef1a007cbe10353378b424afec45233916`
- `stage2_results_summary_gsr_fxcarry_001.json`: `f29e0f615b993ff5bda7a61fb395b82aebb1f1b4b5facc2a27c48ee0d72f606c`
- `spark_audit_handover_manifest_gsr_fxcarry_001.json`: `00def30656e9e7f0ccf1d4d79bbee5171eaf0193cc7ae75edb778bd818fde1e9`
- `GSR-2027W08_Stage2_FXCARRY001_Report.md`: `81a991206d416ab101db09b56e9ce0d4102ee5de0f2c5acf01c2d91b0318faf0`
- `stage2_fxcarry001_summary_and_swap_stress_gsr_2027w08.csv`: `3412e16d02a90d2848b78fc67d5e50f37c1b75393e039de7704e85bfd342f0bd`
- `stage2_fxcarry001_9cell_yearly_symbol_gsr_2027w08.csv`: `7acdb7f1c41e697f0c6e8a51996d30469ece69c9e6bc5f683653e1489dbfed9c`
- `stage2_fxcarry001_portfolio_streaks_dd_gsr_2027w08.csv`: `25e8764e9b20b2f9924ef43f643581fd4d9edfb6191af98e0fa1361a16f06ae2`
- `test_stage1_gsr_fxcarry_001.py`: `5d067502148cb8fab65e4664dba3b494d22d0d5da72d121d08b10bbc5c6c78ea`
- `test_stage2_gsr_fxcarry_001.py`: `9ecde72c799611093d4d0bf21d0310faadc794dd669c52ccd7d0f97f61e4b501`
- ローカル SSD 専用 IS 4 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `is_2014h2_2021_macro_long_gsr_2027w08.parquet`: `da6ebe42012eb0a6c64b2ac070f53f551bdc15ef1a30a476df4ef78064827e05`
  - `is_2015_2021_opportunity_ledger_gsr_fxcarry_001.parquet`: `c0559009b26bf45c9932b668a40d2b18c6f3c02a6df0def4d4eaa1b23588834c`
  - `is_2015_2021_opportunity_ledger_gsr_fxcarry_001.csv`: `f7b97ace1fc26da35684e2df3b5aab1b7305700122f1027088b2e2dd6e6fcccb`
  - `is_2015_2021_stage2_trade_outcomes_gsr_fxcarry_001.parquet`: `ad7a615b95480a59f89fc65f25c41ae842e4274616312b080832dbaa9cb3991a`

<!-- RESEARCH_TRACE_END -->
