# GSR-2027W10 Decision Record — `GSR-XAUUSD-002` Phase 3 Step 3-A 最終決戦（金スポット `XAUUSD` H1/H4 2壁突破設計 × 日次米10Y実質金利追い風 `M=2` LONG ONLY）最終裁定（`IS_FAIL_PERMANENT_FREEZE` ＆ 金スポット `XAUUSD` 正式卒業 ➔ オーナー案A承認：直近次手 `DIAG-POSTLOSS-RETRY-001` ➔ W11 Phase 3 Step 3-B 株価指数 CFD `US500 / JP225` 移行）

- **Pipeline Case ID**: `GSR-2027W10`（第3工程レコードID: `GSR-202701-W6-FRI` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W10-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`PHASE3_STEP3A_GOLD_SPOT_XAUUSD_ROUND2_H1H4_2WALL_RESOLUTION`)**: **`GSR-XAUUSD-002`**（W09 `GSR-XAUUSD-001` で特定された 2 つの物理壁［① D1 10d `n=80` 検定力不足、② D1 SL `$15〜$25` × 1 oz 固定による 5 万円口座 DD 4.78 倍増幅］を同時突破するゼロベース `M=2` LONG ONLY 最終決戦 — W09 凍結済み独立 `XAUUSD` IS Parquet 14 本［`raw_m1 2,478,151`行＋`ticks 299,428,528`行］・W09 一次公式日次マクロ IS キャッシュ［`US10Y Real Yield / US2Y / VIX / S&P500`］・既存 `USDJPY` IS ティック［`159,688,107`ティック］を外部通信ゼロで完全再利用。日次実質金利追い風（`r_usd_10y_real_chg_20d_bps <= -5.0` & `xau_d1_ret_20d_pct > 0` & `vix_close < 30`）＋ CORE 5万円 1oz ゲート（`SL <= $10.00`, `spread <= $0.50`, `spread_tax <= 6.0% R`）下で、**Track A（H1 ロンドン/NY アジアレンジブレイク 24h LONG, Fri 20:30Z 打切, LSR `n=187`）** vs **Track B（H4 EMA20 押し目リクレーム 48h LONG, Thu/Fri 20:30Z 打切, LSR `n=111`）** を 1 ポジライブスロット解放・`EXIT_A_TIMESTOP` で厳格審判し、二次診断 `EXIT_B`［`n=196/121`］・マクロ追い風アブレーション（`OUTSIDE_MACRO` 補集合 `n=447/246` ＆ `UNCOND_CORE` `n=627/352`）・合成 A+B［`n=237`］・逆方向 SHORT 反証［`n=192/112`］まで全 `15` 系列・`1,923` トレードを完全監査）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import）＋ 既存 FX 42 Parquet（v1.3 `de7655d2...9f7` 無傷）＋ W09 独立 `XAUUSD` IS Parquet 14本（`c9e12681...033` 無傷）＋ W09 IS マクロキャッシュ（`eff81ce2...987` 無傷）
- **Owner Authorization**: **`OWNER_OPTION_A_APPROVED_2026-12-31_JST`**（オーナー案A承認：W10 `GSR-XAUUSD-002` をファストクローズし、W09+W10 の 2 連戦実証をもって金スポット `XAUUSD` 探索を正式卒業。直近次手として軽量横断 IS 診断 **`DIAG-POSTLOSS-RETRY-001`** を消化したのち、W11 より Phase 3 Step 3-B 株価指数 CFD（**`US500 / JP225`**）へ工場横展開する）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: Spark 独立監査はオーナー案A承認ファストクローズにより省略（IS `0/2` 不通過［Track A `3/4`・Track B `0/4`］・`XAUUSD` OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全 `15` 系列の `spot + funding` 分解、Newey-West HAC `CLB / Bonf(2) / Bonf(4)`、Welch マクロ追い風アブレーションリフト、`WF / BYE`、9 セル保存則、Mode 1 資金曲線、20倍/25倍 MMR スケーリング、DD 増幅比率、および全 `1,923` トレード明細の 100% 一致を確認済）。虚偽の Spark 監査レポートは一切生成していない。
- **Decision Date**: `2026-12-31 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-XAUUSD-002` Track A / Track B × `EXIT_A` / `EXIT_B`・合成 A+B・逆方向 SHORT の全系統を永久凍結確定 ＆ Phase 3 Step 3-A 金スポット `XAUUSD` 探索を正式卒業**）
- **W11 Handover Verdict**: **`GRADUATED_FROM_GOLD_XAUUSD_EXECUTE_DIAG_POSTLOSS_RETRY_001_THEN_PIVOT_W11_STEP3B_EQUITY_INDICES`**
- **OOS Protection**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0` / `external_network_calls = 0`**（`XAUUSD` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`**、`USDJPY / EURUSD` 非フィキシング帯域および D1 OOS 帯域も完全無傷維持）
- **MQL4 / EA 工学ステータス**: `GSR_XAUUSD_002.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W10_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W6-FRI | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE ＆ 金スポット XAUUSD 正式卒業確定・XAUUSD OOS 100% 未開封維持・オーナー案A承認ファストクローズ［Spark省略・総監督Python独立検算全15系列＆1,923トレード一致］・KC01 25+14 Append-Only更新・直近次手 DIAG-POSTLOSS-RETRY-001 ➔ W11 Phase 3 Step 3-B 株価指数CFD US500/JP225 移行確定） | GSR-2027W10 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W10; GSR-XAUUSD-002; GSR-2027W10-S1-XAUUSD-002; GSR-2027W10-S2-XAUUSD-002; GSR-2027W10-S3-CLOSE; OWNER_OPTION_A_APPROVED_2026-12-31_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W10_SHA256_MANIFEST.json
record_id: GSR-202701-W6-FRI
session_title: GSR-2027W10 総監督最終裁定書（GSR-2027W10_decision.md）
case_id: GSR-202701-W6-FRI
parent_case_id: GSR-2027W10
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-XAUUSD-002 Track A [3/4] & Track B [0/4] under EXIT_A and EXIT_B [0/2], Combined A+B, and Reverse SHORT permanently frozen; zero OOS touched; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark waived by owner Option A fast-close with Director 100% independent Python reconciliation of all 15 series and 1,923 outcome rows; Phase 3 Step 3-A Gold Spot XAUUSD exploration FORMALLY GRADUATED; KC01 Append-Only updated to 25 cases + 14 failures; Option A sequence locked: DIAG-POSTLOSS-RETRY-001 next -> W11 Phase 3 Step 3-B Equity Index CFD US500/JP225)
oos_locked: true (IS 2015-2021 only for XAUUSD, FX, and external macro; oos_rows_inspected=0; external_network_calls=0)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（`EXIT_A_TIMESTOP`・1ポジライブスロット解放）

| 公式系列 (`EXIT_A_TIMESTOP`, LONG ONLY, マクロ `-5bp` ＆ CORE `SL<=$10`) | `n` | 条件 1: `s01_base_fund_150bp` 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress_250bp` `E[R]>0` | 条件 3: 頑健性（WF前後半`>0` & 最良年除`>0` & 黒字年`>=4/7`） | 条件 4: 5万円国内20倍CFD安全（Mode 1 DD`<=25%` & Mode 2-A 20x 1oz 損益`>0`, DD`<=25%`, `minMMR>=100%`） | 通過数 | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (`TRACK_A_EXIT_A_LSR`)**: H1 アジアブレイク 24h LONG | 187 | **FAIL** (`E[R]=+0.0720 R`, `WR=42.78%`, `PF=1.129`, `Sharpe/t=0.0507`, `SE=0.0959`, `CLB=-0.1173`, `Bonf(2)=-0.1448`, 歪度 `+1.058`; 粗Mid `+0.1527` ➔ スプレッド `-0.0500` ➔ スリップ `-0.0170` ➔ ファンディング `-0.0137` [`0.72d, -$0.077/oz`]) | **PASS** (`+0.0502 R`) | **PASS** (WF前半 `+0.0155` / 後半 `+0.1369`, 最良年(`2020`)除 `+0.0359`, 黒字 **`4/7`** 年) | **PASS** (Mode 1: `+6,733円`, DD **`19.31%`**; Mode 2-A 20x: **`+8,969円`**, DD **`24.86% <= 25.0%`** [乖離 **`1.29x`** vs W09 `4.78x`], `minMMR 538.9%`, 最大連敗 `7`) | **`3 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (`TRACK_B_EXIT_A_LSR`)**: H4 EMA20押し目リクレーム 48h LONG | 111 | **FAIL** (`E[R]=-0.3998 R`, `SE=0.1402`, `CLB=-0.6777`, `Bonf(2)=-0.7185`, 歪度 `+2.482`; 純スポット `-0.3772 R` + 実現ファンディング `-0.0226 R` [`1.38d, -$0.144/oz`]) | **FAIL** (`-0.4238 R`) | **FAIL** (WF前半 `-0.4886` / 後半 `-0.3095`, 最良年(`2021`)除 `-0.4863`, 黒字 **`1/7`** 年) | **FAIL** (Mode 1: `-22,190円`, DD `50.17%`; Mode 2-A 20x: **`-28,937円`**, DD **`70.20%`** [乖離 **`1.40x`**], `minMMR 153.7%`, 最大連敗 `12`) | **`0 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |

### 1.1 マクロ追い風アブレーション・二次診断・コンパニオン・逆方向反証（全系列 `CLB < 0`）
- **マクロ追い風アブレーション（CORE 完全保存則: Track A `209+493=702`, Track B `147+362=509`）**:
  - **Track A**: `MACRO_YES` LSR (`n=187`, `+0.0720 R`) vs 補集合 `OUTSIDE_MACRO` LSR (`n=447`, `-0.0164 R`) ➔ マクロリフト **`ΔE[R] = +0.0884 R`**（Welch `t=+0.736`, 片側 `p=0.2311`, 非有意）／ vs `UNCOND_CORE` LSR (`n=627`, `+0.0091 R`) ➔ `ΔE[R] = +0.0629 R`（`p=0.2948`）。
  - **Track B**: `MACRO_YES` LSR (`n=111`, `-0.3998 R`) vs 補集合 `OUTSIDE_MACRO` LSR (`n=246`, `-0.1103 R`) ➔ **`ΔE[R] = -0.2895 R`**（Welch `t=-1.805`, 片側 `p=0.9639`, 逆効果）／ vs `UNCOND_CORE` LSR (`n=352`, `-0.1880 R`) ➔ `ΔE[R] = -0.2118 R`（`p=0.9220`）。
- **`EXIT_B_BE_TRAIL` 二次診断 (`0/2` FAIL, Bonf(4))**:
  - Track A `EXIT_B` (`n=196`): **`-0.0200 R`**（`CLB -0.2067`, `Bonf(4) -0.2586`, Mode 2-A 20x `-2,394円 / DD 34.41%`）→ 早期 BE・タイト追従が勝者の伸びを刈り取り大幅悪化。
  - Track B `EXIT_B` (`n=121`): **`-0.1910 R`**（`CLB -0.4279`, `Bonf(4) -0.4944`, Mode 2-A 20x `-13,415円 / DD 40.87%`）→ 依然大幅赤字。
- **合成 Track A+B 1pos (`n=237`, 同時刻タイ `11` 件)**: **`-0.0396 R`**（`CLB -0.2195`, Mode 2-A 20x `-7,900円 / DD 35.71%`）。
- **固定非重複 ＆ 無制限 CORE 診断**: Track A 固定非重複 (`n=176`, `+0.0471 R, CLB -0.1517`)・無制限 (`n=209`, `+0.0541 R, CLB -0.1245`)／ Track B 固定非重複 (`n=94`, `-0.3291 R`)・無制限 (`n=147`, `-0.2690 R`)。
- **逆方向 SHORT 反証（誠実ショートマークアップ適用）**:
  - Reverse Track A (`n=192`): `s01_nofund -0.1761 R` / **`s01_base_150bp -0.1771 R`**（`CLB -0.3774`）。
  - Reverse Track B (`n=112`): `s01_nofund -0.0163 R` / **`s01_base_150bp -0.0181 R`**（`CLB -0.3299`）。
- **9 セル ＆ 週末ギャップ衛生**: Track A (`187/187`, 正 CLB `0/9`, `PSEUDO_PLATEAU_WARNING=False`)・Track B (`111/111`, 正 CLB `0/9`, `PSEUDO_PLATEAU_WARNING=False`)。週末ギャップ SL 貫通は両系統 **`0 / 0` 件**（Track A 週末跨ぎ `0` 件、Track B は米国祝日金曜早引け/休場 4 件のみ `holiday_fc_fallback=True` で日曜再開ティックへ誠実決済）。

---

## 2. 金スポット `XAUUSD` 2 連戦総括（構造的挟み撃ちの証明）＆ 正式卒業宣言

W09（D1 10d/5d）と W10（H1/H4 24h/48h）の連続実証により、**50,000 円国内 20 倍 CFD（最小取引単位 `0.01 lot = 1 troy oz`）における金スポット `XAUUSD` の構造的挟み撃ち** が数理的に証明された：

| 検証フェーズ | 時間軸・SL 幅 | 50k 1oz DD 乖離壁（Mode 2-A 20x / Mode 1） | 摩擦比率（粗Mid ➔ ネット） | 1取引あたり `Sharpe/t` / `n` | `CLB97.5%>0` 要件 `n` | 結論 |
|---|---|---|---|---|---|---|
| **W09 `GSR-XAUUSD-001` (Track A)** | D1 10d / SL `$15〜$25` | **`4.78x`（`6.21% -> 29.68%` FAIL）** | 低摩擦（粗Mid 温存, ネット `+0.2719 R`） | `0.1333` / `n=80` | `n >= 216`（D1 7年では物理到達不可） | 検定力壁 ＆ 1oz DD 増幅壁で `2/4` FAIL |
| **W10 `GSR-XAUUSD-002` (Track A)** | H1 24h / SL `$5〜$10` | **`1.29x`（`19.31% -> 24.86%` PASS, `-73.1%`圧縮）** | **粗Mid `+0.1527R` の `52.8%` が摩擦消失**（`-0.0807R` ➔ `+0.0720R`） | **`0.0507`** / `n=187` | **`n >= 1,495`**（7年 IS で到達不能） | DD壁は突破したが摩擦圧縮 S/N 崩壊で `3/4` FAIL |

- **正式卒業宣言**: W09 引き継ぎ書で事前固定した **W10 卒業ゲート** が正式に発動したため、**Phase 3 Step 3-A 金スポット（`XAUUSD`）探索を正式卒業** する。`XAUUSD` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`** のまま無傷保全する。
- **永久禁止とする事後救済抜け道（Goodhart 厳禁）**:
  1. Track A の Entry 時間帯（`08Z +0.2862R` / `16Z +0.3892R`）単独切り出し
  2. Track A 9 セルの局所切り出し（`[4.0, inf)` ATR 帯等）
  3. マクロフィルタ `-5bp` の事後変更（`0bp / -10bp`）または無条件 CORE への事後切替
  4. `EXIT_B` 単独切替や Track B 逆方向 SHORT（粗Mid `+0.0488R` / ネット `-0.0181R`）の採用
  5. 5 万円国内 20 倍 CFD（最小 1 oz）の枠内での金スポット追加再探索（再開は `0.1 oz` 相当の小口商品または口座資本 `>= 25万円` への条件変更時のみ許可）

---

## 3. オーナー案A承認に基づく次工程ロードマップ

`OWNER_OPTION_A_APPROVED_2026-12-31_JST` に基づき、以下の順序で進行する（詳細は `GSR-2027W10_Stage3_to_W11_Stage1_Handover.md` 参照）：

1. **Step A-1（直近次手・軽量横断診断）：`DIAG-POSTLOSS-RETRY-001`**
   - **位置づけ**: 診断専用（IS 2015–2021 限定・OOS 接触ゼロ・外部通信ゼロ・新戦略カウント外）。
   - **内容**: ローカル SSD の既存 IS 台帳＆Parquet を用いて、BO（`GSR-LIQSHIFT-001`）・FX（`GSR-FXREG-001`）・金（`GSR-XAUUSD-001`）の 3 領域横断で、負け確定直後の **「単純同方向リピート（Step 2/3/4）」vs「即時逆張りドテン（Step 2/3/4）」** を **均等 1 単位ベット固定**（マーチンゲール／セット勝率錯覚厳禁）で一発測定し、構造エッジの有無または KC01 永久敗因化を確定する。
2. **Step A-2（本命次週 `GSR-2027W11`）：Phase 3 Step 3-B 株価指数 CFD（`US500 / JP225`）へ移行**
   - ローカル／Google Drive 上の `US500 / JP225` 生データ在庫確認（未保有時は一次データ取得＋4段階 OOS 物理遮断 IS Parquet 構築）、国内株価指数 CFD（法定上限 10 倍）における 50,000 円口座の最小取引単位・必要証拠金・1R 実効円額の事前監査、および W08/W09 構築済み一次公式日次マクロ IS キャッシュ再利用によるゼロベース `M=2` Label-Free 設計を行う。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『Track A が「条件②・③・④ すべて PASS、DD 乖離 1.29x、実益 +8,969 円」なのに、なぜ甘く見て OOS へ送ってはならないのか？』**:
  - 一見すると Track A は「WF 前後半とも正・黒字 4/7 年・ストレス耐性正・5 万円口座で DD 24.86% 以内に収まる唯一の金戦略」に見える。しかし数字を分解すると、粗 Mid `+0.1527 R` の過半（`52.8%` = `-0.0807 R`）がスプレッド・スリッページ・短期ファンディングに食われ、残存 `Sharpe/t` は **`0.0507`** まで痩せ細っている。`Sharpe/t = 0.0507` の戦略が片側 97.5% 有意（`CLB > 0`）を主張するには理論上 **`n >= 1,495` トレード**（年間約 27 発のペースで **約 55 年分**）が必要であり、`n=187` での `+0.0720 R` は「ランダムウォークの 0.75σ 揺らぎ（`p ≈ 0.23`）」と統計的に区別できない。ここで基準を緩めて OOS を消費すれば W05 `AUDJPY` の悲劇を再演するだけである。
- **ちゃぶ台返し②：『なぜ H4 EMA20 押し目（Track B）は `-0.3998 R` とここまで大惨敗し、マクロ追い風を掛けるとさらに悪化（`-0.2895 R`）したのか？』**:
  - 金スポットの実質金利低下トレンド相場では、強い上昇は「押し目を作らずブレイクアウトで走る（Track A が正）」一方、「H4 陽線で EMA20 を一旦割ってリクレームした形」は、高ボラ反転やダマシ天井直後のブルトラップを大量に拾っていた（`SL 74` 件 vs `TIME_STOP 37` 件、`WR` 激減）。さらに逆方向 SHORT（`-0.0181 R`, 粗 Mid `+0.0488 R`）がロング（`-0.3998 R`）を大幅に上回った事実は、「EMA20 リクレーム＝教科書的な押し目買い」という裁量常識に対する強力なデータ反証である。

---

## 5. W10 確定資産 SHA-256 参照（完全一覧は `GSR-2027W10_SHA256_MANIFEST.json`）

- `research/gsr_2027w10/stage1_profile_gsr_xauusd_002.py`: `a96b42e061868f03fcc85b64624ff8964cfc37b7091ca9e23cbf215e7b12ac0a`
- `research/gsr_2027w10/stage1_to_stage2_handover_manifest_gsr_xauusd_002.json`: `5e96bd060b6c9dbc38bb60961d9df87ef4db122bf9d80c21815bc25d4c928f78`
- `research/gsr_2027w10/GSR-2027W10_Stage1_XAUUSD002_Profile_Report.md`: `f3717b2ae65180703156ecd0d8dcbeb724ccc606fca0ce5ed89f899ceccb67f6`
- `research/gsr_2027w10/stage2_evaluate_gsr_xauusd_002.py`: `054106754757261b1855a5cc630f01462c298cd21c294ce2b348ea7821eaa8d7`
- `research/gsr_2027w10/stage2_results_summary_gsr_xauusd_002.json`: `e287af42eb962d0683622502da84c4b0016e2acec8c46a38ce19a4e4855877d3`
- `research/gsr_2027w10/spark_audit_handover_manifest_gsr_xauusd_002.json`: `e89fcf8d9d6833d472d07372c8ecf20618e0dafbe0260ef061a6d743efe31f19`
- `research/gsr_2027w10/GSR-2027W10_Stage2_XAUUSD002_Report.md`: `767697a50219de32dfbef2a1807dc1180f23c15c5fddcf228fa17a4f6a6792f2`
- `research/gsr_2027w10/stage2_xauusd002_summary_and_funding_stress_gsr_2027w10.csv`: `6b67f3960051ae3c50d179ce09e903915fe22b32a3b980ba60854cdb37f5b7a1`
- `research/gsr_2027w10/stage2_xauusd002_9cell_yearly_regime_gsr_2027w10.csv`: `cf3f5c00c4bec96c7e373990c84d7d04a3736b7f275f26864ca4ea873f696dbe`
- `research/gsr_2027w10/stage2_xauusd002_portfolio_streaks_dd_gsr_2027w10.csv`: `20192da1e8fce4813f0e8a5fb19af26b9e330e2f184ff1837658318a105548cc`
- `tests/test_stage1_gsr_xauusd_002.py`: `003923469aaaeebbc16072c69294b557e910c30c27f1a1f5dbcd1bc45795f05e`
- `tests/test_stage2_gsr_xauusd_002.py`: `ccbfa83935f4e9f3f6e93d322f6be51433e82d2124b6c91dfa867182af8121b3`
- ローカル SSD 専用 IS 3 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_xauusd_002.parquet`: `bd3c839ceb6943dd3d677b87fb92be6b6ad04c61a04a23c2ad05e21933f9f889`
  - `is_2015_2021_opportunity_ledger_gsr_xauusd_002.csv`: `de6396f4e96e1628ae15003b6e894d352191357a6b9641c6e6828b19d6960568`
  - `is_2015_2021_stage2_trade_outcomes_gsr_xauusd_002.parquet`: `fea7af414ce3b1387d4d26aa0245acac947e3e6d71ba652642c08460c5c09d9c`

<!-- RESEARCH_TRACE_END -->
