# GSR-2027W11 Decision Record — `GSR-EQIDX-001` Phase 3 Step 3-B 初戦（株価指数 CFD `US500 / JP225`・IS 2015–2021 日次 OHLC 厳格 SL 先行＆因果ファンディング監査 `M=2` LONG ONLY）最終裁定（`IS_FAIL_PERMANENT_FREEZE` ＆ 国内 10 倍 MICRO CFD 口座適合性実証 ➔ オーナー承認 2 段階ロードマップ：Step 1 `DIAG-TECH-SWING-001`［EMA20/80/300 事前固定・5 トラック］➔ Step 2 W12 別市場＆外部データ融合転換）

- **Pipeline Case ID**: `GSR-2027W11`（第3工程レコードID: `GSR-202701-W7-FRI` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W11-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`PHASE3_STEP3B_EQUITY_INDEX_CFD_US500_JP225`)**: **`GSR-EQIDX-001`**（株価指数 `US500 [^GSPC]` ＆ `JP225 [^N225]` の IS 専用日次 OHLC Parquet［2014 ウォームアップ＋2015–2021 IS・`>=2022-01-01` パース時即破棄 `oos_rows_saved=0`・W08 `sp500_close` 1,891/1,891 完全一致 `max_abs_diff=0.0`］＋ W08 凍結済み一次公式 `US2Y / JP2Y / VIX` マクロキャッシュ＋凍結 `USDJPY` IS M1 Parquet を結合し、完全保守前提［配当クレジット `0.0 pt`・同一バー SL 先行・翌日寄りギャップ貫通 `Open[k]` 誠実約定・EXIT_B 翌営業日 `k+1` BE 有効化］下でゼロベース `M=2` LONG ONLY［**Track A: 上昇トレンド内短期急落リバーサル `Close>SMA200 & RSI(2)<=15 & Down & VIX<35` 5d LONG, LSR `n=191`** vs **Track B: 月末機関フロー純暦 `TOM (day>=dim-3 初営業日) & VIX<30` 4d LONG, LSR `n=155`** × `EXIT_A_TIMESTOP` × 1 ポジ/指数ライブスロット解放］を審判。二次診断 `EXIT_B`［`n=191/155`］・無条件 5d/4d 指数ロング基準［`n=791/945`］・合成 A+B［`n=294`］・固定非重複［`n=161/155`］・無制限［`n=287`］・逆方向 SHORT 反証［`n=162/155`］まで全 `12` 系列・`8,252` トレードを完全監査）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import）＋ 既存 FX 42 Parquet（v1.3 `de7655d2...9f7` 無傷）＋ W08 IS マクロキャッシュ（`ff751604...737` 無傷）＋ 新規 W11 独立株価指数 IS Parquet 2本（`fa1f0063...1c6`）
- **Owner Authorization**: **`OWNER_W11_FAST_CLOSE_AND_2STEP_ROADMAP_APPROVED_2027-01-01_JST`**（オーナー承認：①W11 `GSR-EQIDX-001` をファストクローズ先行、②直近次手の王道テクニカル納得診断 `DIAG-TECH-SWING-001` の MA 種別を **EMA（EMA20 / EMA80 / EMA300）** へ事前固定し 5 トラック一発検証、③`DIAG-TECH-SWING-001` 完了後に探索本線を別市場［株価指数 Round 2 / 暗号資産 BTCUSD］＆外部データ融合へ完全転換）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: Spark 独立監査はオーナー承認ファストクローズにより省略（IS `0/2` 不通過［Track A `1/4`・Track B `2/4`］・`US500 / JP225` OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全 `12` 系列・6 コストシナリオ・粗➔摩擦➔金利分解・Newey-West HAC `CLB / Bonf(2) / Bonf(4)`・無条件 5d/4d LONG 比 Welch 超過アルファ・`US500 vs JP225` Cochran Q/$I^2$・`WF / BYE`・9 セル保存則・Mode 1 vs MICRO 10x vs STANDARD 10x 資金曲線＆MMR・保守的 0 配当前提および全 `8,252` トレード明細の 100% 一致を確認済）。虚偽の Spark 監査レポートは一切生成していない。
- **Decision Date**: `2027-01-01 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-EQIDX-001` Track A / Track B × `EXIT_A` / `EXIT_B`・合成 A+B・逆方向 SHORT の全系統を永久凍結確定**）
- **W12 Handover Verdict**: **`W11_CLOSED_EXECUTE_DIAG_TECH_SWING_001_EMA_5TRACK_THEN_PIVOT_W12_ALT_MARKET_AND_EXTERNAL_DATA`**
- **OOS Protection**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0` / `external_network_calls = 0`**（`US500 / JP225` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`**、`XAUUSD` および FX 未消費帯域も完全無傷維持）
- **MQL4 / EA 工学ステータス**: `GSR_EQIDX_001.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W11_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W7-FRI | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE・US500/JP225 OOS 100% 未開封維持・5万円国内10倍MICRO CFD適合性実証［DD乖離0.85x-0.88x］・オーナー承認ファストクローズ［Spark省略・総監督Python独立検算全12系列＆8,252トレード一致］・KC01 26+15 Append-Only更新・直近次手 DIAG-TECH-SWING-001［EMA20/80/300 5トラック］➔ W12 別市場＆外部データ融合本線転換確定） | GSR-2027W11 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W11; GSR-EQIDX-001; GSR-2027W11-S1-EQIDX-001; GSR-2027W11-S2-EQIDX-001; GSR-2027W11-S3-CLOSE; OWNER_W11_FAST_CLOSE_AND_2STEP_ROADMAP_APPROVED_2027-01-01_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W11_SHA256_MANIFEST.json
record_id: GSR-202701-W7-FRI
session_title: GSR-2027W11 総監督最終裁定書（GSR-2027W11_decision.md）
case_id: GSR-202701-W7-FRI
parent_case_id: GSR-2027W11
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-EQIDX-001 Track A [1/4] & Track B [2/4] under EXIT_A and EXIT_B [0/2], Combined A+B, and Reverse SHORT permanently frozen; zero OOS touched; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; 50k JPY domestic 10x MICRO CFD account viability empirically validated with DD amp ratio 0.85x-0.88x and minMMR 633.9%-706.1%; Spark waived by owner fast-close with Director 100% independent Python reconciliation of all 12 series and 8,252 trade rows; KC01 Append-Only updated to 26 cases + 15 failures; Owner 2-step sequence locked: DIAG-TECH-SWING-001 [EMA20/80/300 5-track] next -> W12 pivot to alternative markets & external data fusion)
oos_locked: true (IS 2015-2021 only for US500, JP225, XAUUSD, FX, and external macro; oos_rows_inspected=0; external_network_calls=0)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（`EXIT_A_TIMESTOP`・1ポジ/指数ライブスロット解放・配当 `0.0 pt` 保守前提）

| 公式系列 (`EXIT_A_TIMESTOP`, 2指数 `US500 + JP225`, LONG ONLY) | `n` | 条件 1: `s01_base_fund_200bp` 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress_300bp` `E[R]>0` | 条件 3: 頑健性（WF前後半`>0` & 最良年除`>0` & 黒字`>=5/7`年 & 両指数`>0`） | 条件 4: 5万円国内10倍 MICRO CFD 安全（Mode 1 DD`<=25%` & M2A MICRO 損益`>0`, DD`<=25%`, `minMMR>=100%`） | 通過数 | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (`TRACK_A_EXIT_A_LSR`)**: `Close>SMA200 & RSI2<=15 & Down & VIX<35` 5d LONG | 191 | **FAIL** (`E[R]=+0.0076 R`, `WR=52.4%`, `PF=1.019`, `CLB=-0.1210`, `Bonf(2)=-0.1397`, 歪度 `+0.391`; 粗 `+0.0541` ➔ 摩擦 `-0.0266` ➔ `s01_nofund +0.0275` ➔ 金利 `-0.0199` [`4.77d`]) | **FAIL** (`-0.0266 R`) | **FAIL** (WF前半 `+0.0205` / 後半 `-0.0107`, 最良年(`2021`)除 `-0.0166`, 黒字 `4/7`年, `US500 +0.1015` vs `JP225 -0.1023`, Cochran `Q=2.3033, p=0.1291, I²=56.6%`) | **PASS** (Mode 1: `+729円`, DD **`12.69%`**; M2A MICRO 10x: **`+6,040円`**, DD **`10.81%`** [乖離 **`0.85x`**], `minMMR 633.9%`, 破産 `False`) | **`1 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (`TRACK_B_EXIT_A_LSR`)**: 純暦 `TOM (day>=dim-3 初営業日) & VIX<30` 4d LONG | 155 | **FAIL** (`E[R]=+0.0832 R`, `WR=55.5%`, `PF=1.242`, `CLB=-0.0894`, `Bonf(2)=-0.1146`, 歪度 `+0.447`; 粗 `+0.1242` ➔ 摩擦 `-0.0260` ➔ `s01_nofund +0.0982` ➔ 金利 `-0.0150` [`3.73d`]) | **PASS** (`+0.0514 R`, `s04_harsh +0.0196 R`) | **FAIL** (WF前半 `+0.1318` / 後半 `+0.0041`, 両指数黒字 `US500 +0.1323 & JP225 +0.0335` [`Q=0.4200, p=0.5169, I²=0.0%`] だが、2017年 `+15.21R` 集中により 最良年(`2017`)除 **`-0.0177`** ＆ 黒字 **`4/7 < 5/7`**年) | **PASS** (Mode 1: `+6,450円`, DD **`8.69%`**; M2A MICRO 10x: **`+7,675円`**, DD **`7.67%`** [乖離 **`0.88x`**], `minMMR 706.1%`, 破産 `False`) | **`2 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |

### 1.1 無条件指数ロング超過アルファ・二次診断・コンパニオン・逆方向反証（全系列 `CLB < 0`）
- **無条件指数ロング基準に対する超過アルファ Welch 検定 (`s01_base_fund_200bp`)**:
  - `UNCONDITIONAL_BASELINE_5D_LONG` (`n=791`): 粗 `+0.0991 R` ➔ ネット **`+0.0552 R`**（`CLB -0.0205`, US500 `+0.0556` / JP225 `+0.0549`, Cochran `Q=0.0001, I²=0.0%`, M1 DD `17.81%`, MICRO `+25,000円 / DD 21.99%`）。Track A (`+0.0076 R`) は無条件 5d LONG を **`-0.0476 R` 下回る**（Welch `t=-0.612, p=0.7297`）。
  - `UNCONDITIONAL_BASELINE_4D_LONG` (`n=945`): 粗 `+0.0899 R` ➔ ネット **`+0.0502 R`**（`CLB -0.0149`, US500 `+0.0512` / JP225 `+0.0491`, Cochran `Q=0.0015, I²=0.0%`, M1 DD `15.33%`, MICRO `+30,096円 / DD 19.18%`）。Track B (`+0.0832 R`) の超過アルファは `+0.0331 R`（Welch `t=+0.409, p=0.3416`, 非有意）。
- **二次診断 `EXIT_B_BE_TRAIL` (`0/2` FAIL, Bonf(4))**: Track A `EXIT_B` (`n=191`): `+0.0140 R` (`Bonf(4) -0.1508`, MICRO `+5,078円 / DD 9.52%`)；Track B `EXIT_B` (`n=155`): `+0.0903 R` (`Bonf(4) -0.1312`, MICRO `+8,545円 / DD 7.73%`)。
- **合成 Track A+B 1pos/指数 (`n=294`, Read-Only)**: `+0.0916 R` (`CLB -0.0209`, `Bonf(2) -0.0372`, MICRO `+21,137円 / DD 6.92% / minMMR 813.3%`, 統計的有意未達)。
- **固定非重複・無制限診断**: `STRICT_FIXED_NONOVERLAP_TRACK_A` (`n=161`, `+0.0013 R`)、`STRICT_FIXED_NONOVERLAP_TRACK_B` (`n=155`, `+0.0832 R`)、`UNRESTRICTED_ALL_TRACK_A` (`n=287`, `+0.0020 R`)。
- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**: `REVERSE_TRACK_A_EXIT_A` (`n=162`, **`-0.0081 R`**, `CLB -0.2274`)、`REVERSE_TRACK_B_EXIT_A` (`n=155`, **`-0.1095 R`**, `CLB -0.2732`) — 株式の正の長期リスクプレミアムを逆側から裏付け。
- **9 セル・ギャップ貫通 SL・STANDARD 10x 破綻**: 正 CLB 9 セルは Track A `0/9`・Track B `1/9`（双方 `PSEUDO_PLATEAU_WARNING=True`）。ギャップ貫通 SL は Track A `8` 件（max `0.4614 R`）・Track B `6` 件（max `0.3915 R`）を全件実始値 `Open[k]` で誠実約定。Mode 2-A STANDARD 10x は Track A `DD 49.44%`（`12` スキップ）・Track B `-32,884円 / DD 68.31%`（`125` スキップ）・無条件 4d `-42,335円 / DD 93.22%` と 5 万円口座で実行不能であることを完全実証。

---

## 2. W11 構造的発見 ＆ 永久禁止とする事後救済抜け道

1. **最大の構造的ブレイクスルー（口座器の壁を完全突破）**: W09/W10 の金スポット 1 oz（`DD 増幅 4.78x`）と対照的に、**国内法定 10 倍 MICRO 株価指数 CFD（`US500 = 0.1倍 / JP225 = 1.0倍`）** は 50,000 円口座で `1R ≒ 407〜492円 (0.81%〜0.98%)`・Mode 2-A / Mode 1 DD 乖離 **`0.85x〜0.88x`**・`minMMR 633.9%〜706.1%`・破産ゼロを達成し、**5 万円小口資金にとって理想的な執行ビークル** であることが実証された。
2. **W11 敗因の本質（高回転 4–5 日スイングの摩擦圧縮と受動ドリフト優位）**: 株価指数には正の粗リスクプレミアム（無条件 4d/5d 粗 `s00` で両指数一致）が存在するが、4–5 営業日回転の CFD スイングでは毎回スプレッド＋スリップ（`-0.025〜-0.027 R`）と `+200bp/yr` 金利（`-0.015〜-0.020 R`）が差し引かれ、短期 RSI(2) や月末 TOM フィルターが無条件ドリフトを有意に上回る超過アルファを生めない。
3. **永久禁止とする事後救済抜け道（Goodhart 厳禁）**:
   - `US500` 単独切り出し（`JP225` 除外による事後救済）
   - Track B の 2017 年集中（`+15.21 R`）に依存したままの事後昇格、または `dist_SMA200 < 0` 単独 1 セル切り出し
   - `RSI(2)` 閾値の事後変更（`<= 5 / 10 / 20`）や `EXIT_B`・合成 A+B（`n=294`, 依然 `CLB -0.0209 < 0`）への事後切替
   - 50,000 円口座での `STANDARD 10x` 採用

---

## 3. オーナー承認 2 段階ロードマップ（詳細は `GSR-2027W11_Stage3_to_W12_Stage1_Handover.md`）

1. **Step 1（直近次手・納得診断・診断専用）：`DIAG-TECH-SWING-001`**
   - オーナー確定仕様として移動平均種別を **EMA（EMA20 / EMA80 / EMA300）** へ事前固定し、既存 FX IS Parquet（H4 主・H1 副・D1 参）＋ W11 株価指数 IS Parquet（D1）を読取専用再利用して **王道テクニカル 5 トラック × 損小利大スイング（固定 RR 1:2.0 ＆ 右裾解放 EXIT_B 並走）** を一発検証する（IS 2015–2021 限定・OOS 非接触・外部通信ゼロ・新戦略カウント外）。全滅なら価格オンリー王道テクニカルを完全納得のうえ永久卒業する。
2. **Step 2（本命次週 `GSR-2027W12`）：別市場 ＆ 外部データ融合へ本線完全転換**
   - 候補① 株価指数 CFD Round 2（`GSR-EQIDX-002`：オーバーナイト vs ザラ場分離・低回転 20d+ トレンド／ボラターゲティング）、候補② Phase 3 Step 3-C 暗号資産（`BTCUSD`：Google Drive 保有済み Dukascopy 生データから 4 段階 OOS 遮断 IS Parquet 構築）、候補③ 外部経済データ／クロスアセット融合。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『なぜ 4–5 日スイングの「RSI(2)<=15 押し目買い」が、何も考えず 5 日間ロングし続ける無条件基準（`+0.0552 R`）に `-0.0476 R` も負けたのか？』**:
  - 古典的な Connors RSI(2) 論文は「無コスト（摩擦 0・金利 0・現物 ETF 配当あり・SL なしのタイムストップのみ）」で計測されていた。これを現実の 10 倍 CFD（`SL = max(1.5*ATR14, 1.5%*Close)`・ギャップ貫通誠実約定・摩擦 `-0.027 R`・金利 `-0.020 R`）へ移すと、急落局面で入った直後のボラティリティ拡大が SL・ギャップ貫通（`SL 59 + GAP 8 = 67` 件 = `35.1%`）を直撃し、特に日本株（`JP225 -0.1023 R`）では米国株ほど強い V 字反発が起きずそのまま損切りに沈んだ。教科書の無コスト論文をそのまま実戦化することの危うさを示す完璧な実証である。
- **ちゃぶ台返し②：『`MICRO 10x` での 5 万円口座適合性（DD 乖離 `0.85x–0.88x`）が実証された今、株価指数 CFD で次に見るべき「真の非対称性」はどこにあるか？』**:
  - 4–5 日スイングは「高回転で摩擦と金利を払い続けつつ、日中のノイズ（ザラ場のランダムウォーク）を丸ごと浴びる」最も効率の悪い時間軸だった。一方、世界中の実証ファイナンスで最も頑健な株価指数アノマリーは **①「オーバーナイト（引け買い➔翌寄り売り）vs ザラ場（寄り買い➔引け売り）」の明確なリターン分離** と **②低回転（月次〜20 営業日）ボラティリティ・ターゲティング＋トレンド追随** であり、W12 では既存の `US500 / JP225` Parquet で秒速検証しつつ、同時に最もリテール非効率性が残る `BTCUSD` へ打って出るのが最短ルートである。

---

## 5. W11 確定資産 SHA-256 参照（完全一覧は `GSR-2027W11_SHA256_MANIFEST.json`）

- `research/gsr_2027w11/fetch_is_equity_indices_gsr_2027w11.py`: `a253ece14f3290974c35dcb2828839a60409f15f69ebc7c6876193074e7d1290`
- `research/gsr_2027w11/indices_parquet_is_manifest.json`: `fa1f00639a9d93e03e3f2dcfbdc8a26ac52de36b5a7a7fe3d6494eaff220b1c6`
- `research/gsr_2027w11/stage1_profile_gsr_eqidx_001.py`: `e113207ed239cbc9437b0476e5539dd1fd2b46ea565634346cedcf291bece7e9`
- `research/gsr_2027w11/stage1_to_stage2_handover_manifest_gsr_eqidx_001.json`: `2b1e2057b68206a7d3cdb16abbefc20ec52fedef008d7392372f005b3f153cf2`
- `research/gsr_2027w11/GSR-2027W11_Stage1_EQIDX001_Profile_Report.md`: `d6bc10b8246553f396081c44d288e496a494047f1c898294c9fa9b3bfe2fc340`
- `research/gsr_2027w11/stage2_evaluate_gsr_eqidx_001.py`: `ff8fcab4ba0b9348f0c26251fd53a87beccdb03a0421b085a1a35488d5a0098d`
- `research/gsr_2027w11/stage2_results_summary_gsr_eqidx_001.json`: `a7a157e0376ca996a2aafcaa14e1f14473eaac3a1ed80b4fe4216f24a1e69b2d`
- `research/gsr_2027w11/spark_audit_handover_manifest_gsr_eqidx_001.json`: `abf43c7a675283672836f06c5f897fb52d10edec6e3e0991e9e934de8c6cdb53`
- `research/gsr_2027w11/GSR-2027W11_Stage2_EQIDX001_Report.md`: `dcb16baa570f9deafcac943feb812ec75eb4b26095fc6c831f3e940f58d335eb`
- `research/gsr_2027w11/stage2_eqidx001_summary_and_funding_stress_gsr_2027w11.csv`: `6611159c688fb9f75ed04f38fb48cd49fc3a503e90fe64f89d7de7d0cdc9b522`
- `research/gsr_2027w11/stage2_eqidx001_9cell_yearly_symbol_gsr_2027w11.csv`: `1c2dc6e81e15c49f8234e4b9e198357fb7c32c38a1ef9de17a76c64f02ed19ea`
- `research/gsr_2027w11/stage2_eqidx001_portfolio_streaks_dd_gsr_2027w11.csv`: `1893eef0d786e47e7189e267fcb8f72e4a40f423771743c5fe1714c0bda964d3`
- `tests/test_stage1_gsr_eqidx_001.py`: `3a27ba1adc5d97375067bf381a5c8605d9d0eee23202494097d7ba9a52b401da`
- `tests/test_stage2_gsr_eqidx_001.py`: `3e6f3422d55f54456d25dd0269a4d3b834f53b63f85bd5c8957bbacc8ceae7b4`
- ローカル SSD 専用 IS 5 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `US500_d1_is_2014_2021.parquet`: `29de0113ec464daef5932c074acf83a77c70cd6dfc52e85d05e851e702ece438`
  - `JP225_d1_is_2014_2021.parquet`: `5a7c2b15e31a4a45ca6fa6f69dbcaaec38116685c46a08c0920485ce78f8d432`
  - `is_2015_2021_opportunity_ledger_gsr_eqidx_001.parquet`: `5c3ae4e2096fc619206b2436d569f6a58cea6d20d722a5a1e739de3bb1accdb6`
  - `is_2015_2021_opportunity_ledger_gsr_eqidx_001.csv`: `d7cc263d2ebfb0b0c6226a4869bf0df328aec808a50b09496a2b959467725181`
  - `is_2015_2021_stage2_trade_outcomes_gsr_eqidx_001.parquet`: `7fbb7eeb669f09932b639bc2d0e7ceee11310c9bd23b694307cfbc7146d56c20`

<!-- RESEARCH_TRACE_END -->
