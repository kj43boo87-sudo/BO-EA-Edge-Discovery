# GSR-2027W09 Decision Record — `GSR-XAUUSD-001` Phase 3 Step 3-A 初戦（金スポット `XAUUSD` 独立 IS Parquet 14本 × 米 10Y 実質金利・VIX/S&P500 `M=2` LONG ONLY）最終裁定（`IS_FAIL_PERMANENT_FREEZE` 確定 ➔ W10『`GSR-XAUUSD-002`』H1/H4 ステップアップ ＆ 診断バックログ `DIAG-POSTLOSS-RETRY-001` 登録）

- **Pipeline Case ID**: `GSR-2027W09`（第3工程レコードID: `GSR-202701-W5-THU` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W09-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`PHASE3_STEP3A_GOLD_SPOT_XAUUSD_NON_FX_EXPANSION`)**: **`GSR-XAUUSD-001`**（主要 3 通貨 FX 全探索卒業後の非 FX 資産クラス第1陣・完全ゼロベース事前登録 `M = 2` LONG ONLY — Dukascopy `XAUUSD` 生 CSV 3本から 4 段階 OOS 物理隔離＋CR-02 クロス重複除去（`228,166`行）で独立 IS Parquet 14本［`raw_m1 2,478,151`行＋`ticks 299,428,528`行・420/420 bit-exact・`oos_price_parse_attempted_count=0`］を構築し、一次公式 **米国財務省 10Y 実質金利（Daily Treasury Real Yield Curve `10 YR`, `1,878`行）**＋W08 既存一次公式 `US 2Y / VIX / S&P500`（`7,538`行・`oos_macro_rows_saved=0`）を因果結合（`D 22:00Z -> D+1 02:00Z`）して、IS 2015–2021 2.99億 `XAUUSD` ティック＋1.60億 `USDJPY` ティック厳密 Bid/Ask ＆ 日次米 2Y 金利連動ロングファンディング監査［全 `5,258` 明細行］を完遂。公式主契約 `EXIT_A_TIMESTOP`・1ポジライブスロット解放で **Track A（10d 実質金利低下×金トレンド LONG `n=80`）** vs **Track B（5d 安全資産フロー LONG `n=87`）** を審判し、二次診断 `EXIT_B`［`n=95/99`］・無条件金ロング基準 10d/5d［`n=270/399`］・合成 A+B［`n=148`］・逆方向 SHORT 反証［`n=107/98`］まで完全監査）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import）＋ 既存 FX 42 Parquet（v1.3 `de7655d2...9f7` 無傷）＋ W09 新規独立 `XAUUSD` IS Parquet 14本（`xauusd_parquet_is_manifest.json` SHA-256 `c9e12681...033`）＋ W09 IS マクロキャッシュ（`macro_is_manifest_gsr_2027w09.json` SHA-256 `eff81ce2...987`）
- **Owner Authorization**: **`OWNER_W09_CLOSE_AND_W10_STEPUP_APPROVED_2026-12-30_JST`**（オーナー承認：W09 `GSR-XAUUSD-001` をファストクローズし、W10 本命 **`GSR-XAUUSD-002`**［`XAUUSD` H1/H4 高頻度マクロ順応による 2 壁突破設計］へステップアップするとともに、オーナー発案の **`DIAG-POSTLOSS-RETRY-001`** を総監督バックログへ正式登録）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: Spark 独立監査はオーナー承認ファストクローズにより省略（IS `0/2` 不通過［Track A `2/4`・Track B `1/4`］・OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全 13 系列の `spot + funding` 分解、Newey-West HAC `CLB / Bonf(2) / Bonf(4)`、無条件金ロング基準に対する Welch 超過アルファ、`WF / BYE`、9セル＋SP500保存則、Mode 1 資金曲線、20倍/25倍 MMR スケーリング、および全 `5,258` 明細行の完全一致を確認済）。虚偽の Spark 監査レポートは一切生成していない。
- **Decision Date**: `2026-12-30 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-XAUUSD-001` Track A / Track B × `EXIT_A` / `EXIT_B`・合成 A+B・逆方向 SHORT の全系統を永久凍結確定**）
- **W10 Handover Verdict**: **`STEPUP_TO_W10_GSR_XAUUSD_002_H1H4_PLUS_DIAG_BACKLOG`**
- **OOS Protection**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0`**（`XAUUSD` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`**、`oos_price_parse_attempted_count = 0`、`oos_macro_rows_saved = 0`、`USDJPY / EURUSD` 非フィキシング帯域および D1 OOS 帯域も完全無傷維持）
- **MQL4 / EA 工学ステータス**: `GSR_XAUUSD_001.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W09_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W5-THU | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE 確定・XAUUSD OOS 100% 未開封維持・オーナー承認ファストクローズ［Spark省略・総監督Python独立検算全13系列＆5,258明細行一致］・KC01 24+13 Append-Only更新・W10 GSR-XAUUSD-002 H1/H4ステップアップ＆DIAG-POSTLOSS-RETRY-001バックログ登録確定） | GSR-2027W09 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W09; GSR-XAUUSD-001; GSR-2027W09-S1-XAUUSD-001; GSR-2027W09-S2-XAUUSD-001; GSR-2027W09-S3-CLOSE; OWNER_W09_CLOSE_AND_W10_STEPUP_APPROVED_2026-12-30_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W09_SHA256_MANIFEST.json
record_id: GSR-202701-W5-THU
session_title: GSR-2027W09 総監督最終裁定書（GSR-2027W09_decision.md）
case_id: GSR-202701-W5-THU
parent_case_id: GSR-2027W09
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-XAUUSD-001 Track A [2/4] & Track B [1/4] under EXIT_A and EXIT_B [0/2], Combined A+B, and Reverse SHORT permanently frozen; zero OOS touched; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark waived by owner fast-close with Director 100% independent Python reconciliation of all 13 series and 5,258 outcome rows; KC01 Append-Only updated to 24 cases + 13 failures; W10 steps up to GSR-XAUUSD-002 H1/H4 macro-aligned Gold strategy plus DIAG-POSTLOSS-RETRY-001 registered in Director backlog)
oos_locked: true (IS 2015-2021 only for XAUUSD, FX, and external macro; oos_rows_inspected=0; oos_price_parse_attempted_count=0; oos_macro_rows_saved=0)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（`EXIT_A_TIMESTOP`・1ポジライブスロット解放）

| 公式系列 (`EXIT_A_TIMESTOP`, LONG ONLY) | `n` | 条件 1: `s01_base_fund_150bp` 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress_250bp` `E[R]>0` | 条件 3: 頑健性（WF前後半`>0` & 最良年除`>0` & 黒字年`>=4`） | 条件 4: 5万円国内20倍CFD安全（Mode 1 DD`<=25%` & Mode 2-A 20x 1oz 損益`>0`, DD`<=25%`, `minMMR>=100%`） | 通過数 | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (`TRACK_A_EXIT_A_LSR`)**: 10d 実質金利低下×金トレンド LONG | 80 | **FAIL** (`E[R]=+0.2719 R`, `CLB=-0.1578`, `Bonf(2)=-0.2214`, `Sharpe/t=0.133`, 歪度 `+1.907`; 純スポット `+0.3174 R` + 実現ファンディング `-0.0455 R` [`7.55d, -$0.731/oz`]) | **PASS** (`+0.2487 R`) | **PASS** (WF前半 `+0.1886` / 後半 `+0.3435`, 最良年(`2020`)除 `+0.2063`, 黒字 **`6/7`** 年) | **FAIL** (Mode 1: `+10,875円`, DD **`6.21%`**; Mode 2-A 20x: **`+35,658円`**, DD **`29.68% > 25.0%`** [4.78倍増幅], `minMMR 515.9%`, 最大連敗 `7`) | **`2 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (`TRACK_B_EXIT_A_LSR`)**: 5d 安全資産フロー LONG | 87 | **FAIL** (`E[R]=+0.0180 R`, `CLB=-0.2759`, `Bonf(2)=-0.3192`, `Sharpe/t=0.013`; 純スポット `+0.0446 R` + 実現ファンディング `-0.0266 R` [`4.44d, -$0.440/oz`]) | **PASS** (`+0.0029 R`) | **FAIL** (WF前半 **`-0.0679`** / 後半 `+0.1020`, 最良年(`2019`)除 **`-0.0539`**, 黒字 `4/6` 年・2017発火0) | **FAIL** (Mode 1: `+783円`, DD `11.78%`; Mode 2-A 20x: **`-1,732円`**, DD **`45.56%`**, `minMMR 423.4%`, 最大連敗 `6`) | **`1 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |

### 1.1 二次診断・無条件金ロング基準・合成・逆方向反証（すべて `CLB < 0`）
- **無条件金ロング基準（Unconditional Baseline LONG・1ポジライブスロット解放）**:
  - `UNCONDITIONAL_BASELINE_10D_LONG` (`n=270`): `s01_nofund +0.1452 R` ➔ **`s01_base_150bp +0.0948 R`**（`CLB -0.1109`, Mode 1 DD `16.72%`, Mode 2-A 20x `+31,635円 / DD 70.23%`）。Track A 超過アルファ **`ΔE[R] = +0.1771 R`**（Welch `t=+0.709`, 片側 `p=0.2400`）。
  - `UNCONDITIONAL_BASELINE_5D_LONG` (`n=399`): `s01_nofund +0.0723 R` ➔ **`s01_base_150bp +0.0407 R`**（`CLB -0.0841`, Mode 1 DD `16.79%`, Mode 2-A 20x `+28,426円 / DD 56.57%`）。Track B 超過アルファ **`ΔE[R] = -0.0227 R`**（無条件 5d に劣後、Welch `t=-0.143`, `p=0.5566`）。
- **`EXIT_B_BE_TRAIL` 二次診断 (`0/2` FAIL, Bonf(4))**:
  - Track A `EXIT_B` (`n=95`): `+0.2387 R`（`CLB -0.1207`, `Bonf(4) -0.2223`, Mode 1 DD `7.13%`, Mode 2-A 20x `+38,183円 / DD 27.23% > 25%`）→ **FAIL**。
  - Track B `EXIT_B` (`n=99`): `+0.0235 R`（`CLB -0.2444`, `Bonf(4) -0.3200`, Mode 2-A 20x `-706円 / DD 47.28%`）→ **FAIL**。
- **合成 Track A+B (`n=148`)**: `+0.1097 R`（`CLB -0.1540`, Mode 1 DD `15.86%`, Mode 2-A 20x `+29,210円 / DD 64.93%`）→ Track B のノイズ混入で Track A 単独より大幅悪化。
- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**:
  - Reverse Track A (`n=107`): `s01_nofund -0.1365 R` / **`s01_base_150bp -0.1399 R`**（`CLB -0.4507`）。
  - Reverse Track B (`n=98`): `s01_nofund -0.1212 R` / **`s01_base_150bp -0.1238 R`**（`CLB -0.3884`）。
  - FX キャリー（W08）の対称ノイズと異なり、金の方向性自体は明確に非対称（ロング優位・ショート大幅マイナス）であることが立証された。

---

## 2. 構造的敗因の定量確定 ＆ 永久禁止とする事後救済抜け道

1. **壁①：D1 10営業日保有によるサンプル不足・検定力の壁（Power Wall）**:
   - Track A は 7 年間で **`n=80`**、歪度 `+1.907`・`Sharpe/t = 0.1333` と方向性・頑健性（黒字 `6/7` 年・WF 前後半正・最良年除外 `+0.2063 R`・ストレス `+250bp` 正）でこれまでの主要 FX 23 戦略とは質的に異なる手応えを示した。
   - しかし、1 取引あたりの分散が大きく HAC SE が広いため、`Sharpe/t ≈ 0.133` で片側 97.5% CLB を正にするには理論上 **`n >= 216`**（Bonf(2) ならさらに大）が必須であり、D1 10 営業日保有（`n=80`）では構造的に統計的有意性へ届かない。
2. **壁②：D1 ATR SL（`$15〜$25`）× 1 oz 離散ロット制約による 5 万円口座 DD 4.78 倍増幅**:
   - 国内 20 倍 CFD 証拠金維持率自体は `minMMR 515.9%` と全く問題なかった一方、D1 軸の広い SL を最小取引単位 `0.01 lot = 1 troy oz` で保有したため 1 トレード実効円リスクが約 `2,000 円`（5 万円の約 `4%`）へ膨張し、Mode 1 DD **`6.21%`** が Mode 2-A 20x DD **`29.68%`**（`> 25.0%` 上限超過）へ 4.78 倍増幅された。
3. **Track B（VIX/S&P500 安全資産フロー）の構造的否定**:
   - `VIX_ONLY (-0.1634 R)`・`BOTH (-0.0158 R)` ともマイナスで、危機初動のキャッシュ化（マージンコール売り）に巻き込まれ無条件 5d LONG 基準（`+0.0407 R`）にすら劣後した。
4. **永久禁止とする事後救済抜け道（Goodhart 厳禁）**:
   - `GSR-XAUUSD-001` D1 10d/5d 枠内での `EXIT_B` 単独切替、`2019–2021` マイナス実質金利期限定、実質金利変化閾値 `-5 / -15 bp` 事後変更、Track A 9 セルの局所切り出し（`PSEUDO_PLATEAU_WARNING=True`）、Track B `SP500_ONLY` 単独救済、および 5 万円口座上限の事後緩和を永久に禁止する。

---

## 3. W10 ステップアップ方針 ＆ 総監督バックログ登録

オーナー承認（`OWNER_W09_CLOSE_AND_W10_STEPUP_APPROVED_2026-12-30_JST`）に基づき以下を確定する（詳細は `GSR-2027W09_Stage3_to_W10_Stage1_Handover.md` 参照）：

1. **W10 Priority 1 本命：`GSR-XAUUSD-002`（Phase 3 Step 3-A Round 2 — `XAUUSD` H1/H4 マクロ順応・高頻度ブレイク／押し目戦略）**:
   - W09 構築済みの `XAUUSD` 14 本 IS Parquet（299.43M ティック）＋ W09 IS マクロキャッシュ（US 10Y Real Yield / US 2Y / VIX / S&P500）を秒速再利用し、日次実質金利レジームを追い風フィルターとしつつエントリー・SL を **H1/H4 軸**（SL `$5〜$8` ≒ 1 oz 1R `600〜900 円`［5 万円の `1.2〜1.8%`］、保有 `1〜2` 営業日、7 年 `n ≈ 250〜400`）へ引き締めることで、W09 の 2 つの物理壁を正面突破するゼロベース `M=2` を Pure Label-Free で設計・検証する。
   - **W10 卒業ゲート（事前固定）**: W10 `GSR-XAUUSD-002` でも IS `0/2` 敗退となれば金スポット（`XAUUSD`）探索を正式卒業し、W11 より Phase 3 Step 3-B 株価指数 CFD（`US500 / JP225`）へ移行する。
2. **総監督管理・研究バックログ正式登録：`DIAG-POSTLOSS-RETRY-001`（診断専用・IS 限定・OOS 非接触）**:
   - オーナー発案の「負け確定直後の単純同方向リピート（Step 2/3/4）vs 即時逆張りドテン（Step 2/3/4）」を均等 1 単位ベット固定（マーチンゲール・セット勝率錯覚厳禁）で BO（`GSR-LIQSHIFT-001`）・FX（`GSR-FXREG-001`）・金（`GSR-XAUUSD-001`）の 3 領域横断診断として登録する。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『W09 Track A（`+0.2719 R`）の敗退は“エッジ否定”ではなく“時間軸・ロット粒度の物理不適合”である』**:
  - 主要 3 通貨 FX 23 戦略（特に W07 粗 Mid 全負・W08 正逆対称ノイズ）と決定的に異なり、W09 `GSR-XAUUSD-001` Track A は「純スポット `+0.3174 R`・コスト/ファンディング控除後 `+0.2719 R`・WF 前後半とも正・黒字 `6/7` 年・最良年除外 `+0.2063 R`・逆方向 SHORT `-0.1399 R`（完全非対称）・無条件基準比 Mode 1 DD を `16.72% -> 6.21%` へ大幅圧縮」という初めての一貫した構造信号を示した。にもかかわらず不合格となった真因は「D1 10d の低頻度（`n=80`）」と「D1 SL 広すぎによる 1 oz 固定 DD 増幅（`29.68%`）」の 2 点に完全に局在している。ゆえに W10 の H1/H4 圧縮設計は、闇雲な再試行ではなく数理的に唯一残された必然の一手である。
- **ちゃぶ台返し②：『なぜ W09 Track B（VIX 急騰ロング）は無条件金ロングに負けたのか？』**:
  - 「株暴落・VIX 急騰＝金が上がる」という通説は、**流動性危機初動（2015・2018・2020年3月）における『換金売り（Dash for Cash）』** を忘れている。実際 Track B の `VIX_ONLY` は `-0.1634 R`・`BOTH` は `-0.0158 R` であり、パニック初動で飛び乗るより「危機後の金融緩和＝米 10Y 実質金利低下（Track A）」を確認してから乗る方が圧倒的に高効率であることを 2.99 億ティックが証明した。

---

## 5. W09 確定資産 SHA-256 参照（完全一覧は `GSR-2027W09_SHA256_MANIFEST.json`）

- `build_xauusd_is_parquet_cache.py`: `480b01a92adabcc551f6109f7e45ade5083fc250fe2efcf39e8833cafe644366`
- `xauusd_parquet_is_manifest.json`: `c9e1268191913318c9312fb1c332d56f83ff49c5b90e3771e3b73f36a4185033`
- `fetch_is_real_yield_gsr_2027w09.py`: `61fc408465e279add2bd4f874ccc1cba84cef9d8df2a0fc5112deb55e42075b6`
- `macro_is_manifest_gsr_2027w09.json`: `eff81ce2fab8897b2cf7578d71446b4bf02f51f216c9734362359269bffdd987`
- `stage1_profile_gsr_xauusd_001.py`: `7fd7afdf7a24a1148e9c032e8a0fec46c126540232bb6cd1f69bae3427de534b`
- `stage1_to_stage2_handover_manifest_gsr_xauusd_001.json`: `d29843d6ef5b9d6212da5c7fb7f8be6d77acb1246ea09a55b9cfa1b65b750e2d`
- `GSR-2027W09_Stage1_XAUUSD001_Profile_Report.md`: `8289d9f1f0168fdb27be8503bbe314e45b40d521398d0cde480154d555f5c134`
- `stage2_evaluate_gsr_xauusd_001.py`: `2e8c3da8c5995ee35aa942c1b1b2b5e6adf8f0ae030c0ed240926820e997a576`
- `stage2_results_summary_gsr_xauusd_001.json`: `96e044be35dadec022105b4177c9b88769371875a2c03991ba0f40c0792083c6`
- `spark_audit_handover_manifest_gsr_xauusd_001.json`: `0678ee72b98aca3385b1ad2888676530db1874a1651ff22d26e48f83d64dad76`
- `GSR-2027W09_Stage2_XAUUSD001_Report.md`: `b327fa51c257140f2cc4b2a9a7ff4be6f6b6150bfbf1ac6fd7fd736eb339715a`
- `stage2_xauusd001_summary_and_funding_stress_gsr_2027w09.csv`: `6a5cbeaecb3e2927176ff88e7496a5709cf65cf7bfc687dd7bb6b887acb8f152`
- `stage2_xauusd001_9cell_yearly_regime_gsr_2027w09.csv`: `3c4dcf5bb20b8ba644a4e9d0bb8fe49b34a7ae8628e6d146c8dbfe666c37e58e`
- `stage2_xauusd001_portfolio_streaks_dd_gsr_2027w09.csv`: `c3a774066edbbda6ac5067b272baea872b1a5f74ab5cfe082e9aa331a8ba8ed0`
- `tests/test_stage1_gsr_xauusd_001.py`: `1e55ad15f308edad6e3cea3eeaf137376a09cf4f8e118113988977ace3da5a11`
- `tests/test_stage2_gsr_xauusd_001.py`: `b6246999c40d559dbe9855a411e7075a5106dea09ba113656342dcca30579c54`
- ローカル SSD 専用 IS 4 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `is_2014h2_2021_macro_xauusd_gsr_2027w09.parquet`: `b96770d711be0083a2c97081c44dcd0cd55911f008843e212681cc6db72b3a08`
  - `is_2015_2021_opportunity_ledger_gsr_xauusd_001.parquet`: `5dc3871719fed8b7fe701de3c41a9f17378654d43e4ff18dbd6a0d9921366de3`
  - `is_2015_2021_opportunity_ledger_gsr_xauusd_001.csv`: `2f861df2940cf0640cca4770424c998b5e2b3a7c14ce125a700747ade71e1ec1`
  - `is_2015_2021_stage2_trade_outcomes_gsr_xauusd_001.parquet`: `5ce6a00f3664cfcee934465a1d21e932dc01436f8bde1d48384b6d8d27f8433f`

<!-- RESEARCH_TRACE_END -->
