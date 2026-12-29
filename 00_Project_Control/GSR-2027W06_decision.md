# GSR-2027W06 Decision Record — `GSR-FXSWG-001` Frontier A 初陣（NYクローズ D1 マルチデイ・スイング TSMOM `M=2`）最終裁定（`IS_FAIL_PERMANENT_FREEZE`・永久凍結確定）

- **Pipeline Case ID**: `GSR-2027W06`（第3工程レコードID: `GSR-202701-W2-TUE` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W06-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`FX_EXPANSION_FRONTIER_A_MULTIDAY_SWING`)**: **`GSR-FXSWG-001`**（オーナー Frontier A 選定 `OWNER_FRONTIER_A_SELECTED_2026-12-29_JST` に基づく完全ゼロベース事前登録 `M = 2` — NY クローズ `17:00 America/New_York` 5日制 D1 確定足 ➔ 翌営業日 `02:00 UTC` 参入 ➔ 最長 10 営業日保有、SL `= max(30p, 20*SP, 0.75*ATR14_D1)` [`CORE_SL_LE_80P`]、3通貨 [`AUDJPY`, `EURUSD`, `USDJPY`] 1ポジ/通貨ライブスロット解放ポートフォリオ × `EXIT_A_TIMESTOP`［Track A: D1 TSMOM ブレイク継続 `n=211` vs Track B: D1 TSMOM 押し目再開 `n=209`］＋ 事前登録二次診断 `EXIT_B_BE_TRAIL`［Track A `n=242`, Track B `n=220`］、IS 2015–2021 全 `5,217` D1 ベースライン・`554,954,088` フルティック厳密 Bid/Ask 走査・欠損参入 `0`）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: オーナー承認ファストクローズ（`OWNER_FAST_CLOSE_AND_DIRECTOR_DISCRETION_APPROVED_2026-12-29_JST`）により省略。IS 公式 `M = 2` が `0 / 2` 不通過・OOS 完全未開封・EA 不採用の単独棄却案件であるため許容され、Spark 監査レポートの捏造は一切行っていない。加えて総監督（Master Director）による独立 Python 数理検算にて、全母数・9セル保存則・Newey-West HAC CLB / Bonferroni(`M=2, 4`)・Cochran `Q / I^2`・WF 前後半・Mode 1 資金曲線の 100% 一致を確認済み。
- **Decision Date**: `2026-12-29 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-FXSWG-001` Track A / Track B × `EXIT_A` / `EXIT_B` 全系統を正式棄却・永久凍結確定**）
- **OOS Consumption & Protection**:
  - **全 3 通貨 2022–2026 OOS**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0`**（W06 全工程を通じて IS 2015–2021 42本 Parquet のみ参照。2022年以降 OOS・生 CSV・W05 ローカル OOS キャッシュへ 1 バイトも非接触。`USDJPY / EURUSD` 非フィキシング帯域は完全未開封 `UNTOUCHED_LOCKED` 維持）
- **MQL4 / EA 工学ステータス**: `GSR_FXSWG_001.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W06_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W2-TUE | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE 確定・GSR-FXSWG-001 Frontier A 永久凍結・OOS完全未開封維持・KC01 21+10 Append-Only更新・W07 Frontier B最終決戦へ移行） | GSR-2027W06 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W06; GSR-FXSWG-001; GSR-2027W06-S1-FXSWG-001; GSR-2027W06-S2-FXSWG-001; GSR-2027W06-S3-CLOSE; OWNER_FAST_CLOSE_AND_DIRECTOR_DISCRETION_APPROVED_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W06_SHA256_MANIFEST.json
record_id: GSR-202701-W2-TUE
session_title: GSR-2027W06 総監督最終裁定書（GSR-2027W06_decision.md）
case_id: GSR-202701-W2-TUE
parent_case_id: GSR-2027W06
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-FXSWG-001 Track A & Track B under EXIT_A and EXIT_B permanently frozen; 0/2 M=2 passed; zero OOS touched; Spark audit waived by owner fast-close with Director independent Python reconciliation; KC01 updated to 21 cases + 10 failures; W07 pivots to Frontier B Cross-Sectional final price-only FX milestone)
oos_locked: true (IS 2015-2021 only; oos_rows_inspected=0; USDJPY/EURUSD untouched)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（3通貨 1ポジ/通貨ライブスロット解放 × `EXIT_A_TIMESTOP`）

| 仮説 (`EXIT_A_TIMESTOP`) | `n` | 条件 1: `s01_base` (`+0.1p / -0.3p/日`) 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress` (`+0.2p / -0.6p/日`) `E[R]>0` | 条件 3: 頑健性（WF前半/後半`>0` & 最良年除`>0` & 正通貨`>=2/3`） | 条件 4: 5万円国内25倍安全性（Mode 1 DD`<=25%` & Mode 2-A 純利益`>0`, DD`<=25%`, `minMMR>=100%`） | 合否 (`4条件`) | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (TSMOM ブレイク継続)** | 211 | **FAIL** (`E[R]=+0.0461 R`, `CLB=-0.2780 R`, `Bonf(2)=-0.3251 R`, `WR 24.64%`, `PF 1.060`) | **PASS** (`+0.0121 R`) | **FAIL** (WF前半 `+0.2267` / 後半 **`-0.1398`**, 最良年除 **`-0.0305`**, 正通貨 **`1/3`** [`AUDJPY +0.4171` のみ]) | **FAIL** (Mode 1: `54,860円`, DD **`27.85%`**, 最大連敗 `23`; Mode 2-A: `56,485円`, DD **`26.42%`**, `minMMR 366.3%`) | `1 / 4` (`F/P/F/F`) | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (TSMOM 押し目再開)** | 209 | **FAIL** (`E[R]=-0.0825 R`, `CLB=-0.3393 R`, `Bonf(2)=-0.3767 R`, `WR 27.27%`, `PF 0.886`) | **FAIL** (`-0.1185 R`) | **FAIL** (WF前半 **`-0.1570`** / 後半 **`-0.0043`**, 最良年除 **`-0.2060`**, 正通貨 `2/3` [`EURUSD +0.0266, USDJPY +0.0689`]) | **FAIL** (Mode 1: `41,382円`, DD **`37.91%`**; Mode 2-A: `39,420円` [`-10,580円`], DD **`40.45%`**, `minMMR 252.8%`) | `0 / 4` (`F/F/F/F`) | **`IS_FAIL_PERMANENT_FREEZE`** |

- **事前登録二次診断 (`EXIT_B_BE_TRAIL` 1.25×ATR14_D1) も `0 / 2` 全滅**:
  - `Track A × EXIT_B` (`n=242`): `s01_base = +0.0264 R` (`CLB = -0.2001`, `Bonf(4) = -0.2630`), `s02_stress = +0.0079 R`, WF 前半 `-0.0103`, 最良年除 `-0.0580`, Mode 1 DD `25.67%`, Mode 2-A DD `30.44%` → **FAIL**。
  - `Track B × EXIT_B` (`n=220`): `s01_base = -0.0988 R` (`CLB = -0.2900`, `Bonf(4) = -0.3431`), `s02_stress = -0.1200 R`, 正通貨 `0/3`, Mode 1 DD `36.81%`, Mode 2-A DD `43.02%` → **FAIL**。
- **総合裁定**: 公式 `M = 2`（`0 / 2`）および診断 `EXIT_B`（`0 / 2`）の全 4 系統が不通過となり、Fail-Closed 規約に従い **`GSR-FXSWG-001` 永久凍結（`IS_FAIL_PERMANENT_FREEZE`）** を確定する。

---

## 2. 構造的敗因の定量確定 ＆ 永久禁止とする事後救済抜け道

1. **スプレッド税の劇圧縮は達成したが「低勝率大分散 × 実測スワップ税 × 伸長トレンド失速」の三重障壁で崩壊**:
   - NY クローズ D1 確定足＋翌 `02:00 UTC` 参入＋`SL = max(30p, 20*SP, 0.75*ATR14_D1)` により、スプレッド税中央値は **`0.56%〜1.17% R`**（目標 `<= 2.0% R` 全通貨 PASS）へ劇的に圧縮された。
   - しかし、`EXIT_A` での勝率 `24.64%〜27.27%` かつマルチデイ高分散により、Newey-West HAC SE は `0.164` へ拡大し、Track A では最大連敗 **`23`**（Boot MDD `p95 = 56.0%`）、実測 Mode 1 DD **`27.85%`**・Mode 2-A DD **`26.42%`** と 50,000円口座の `DD <= 25.0%` 制約を突破できなかった。
   - 保守的負スワップ（`-0.3p/スワップ日`）によるキャリー税は、実測スワップ平均 `5.65〜6.07` 日に対して **`0.0320〜0.0341 R`** となり、スプレッド税に代わる新たな保有コスト床を形成した。
   - 9セル 1D マージナルでは、両トラックとも 60日伸長トレンド帯 `|z_mom_60d| >= 1.00` が **Track A `-0.3128 R` (`n=64`) / Track B `-0.3446 R` (`n=78`)** へ崩落し、W04/W05 で露呈した「伸長トレンド追いかけ失速」が D1 時間軸にも存在することが確認された。
   - 週末直後ギャップ貫通 SL は Track A で `3` 件発生（最大単発損失 **`-1.5789 R`**、全トレード平均滑り `-0.00981 R`）。逆方向シグナル反証も Track A 逆 `+0.0985 R (CLB -0.1348)` / Track B 逆 `-0.1189 R (CLB -0.3564)` で有意な逆エッジは存在しない。
2. **永久禁止とする事後救済抜け道（Goodhart 防止）**:
   - `AUDJPY` 単独切り出し（`n=69, +0.4171 R, CLB = -0.1949 < 0`）による単一通貨救済
   - `|z_mom_60d| < 0.50` のみの切り出し（`n=80, +0.5289 R`）
   - 極小 9 セル `[0.50, 1.00) | [1.15, inf)`（`n=9, +2.8521 R`, `PSEUDO_PLATEAU_WARNING=True`）の切り出し
   - NY 冬時間（`EST`）単独（`n=66, +0.6341 R`）または `SELL` 単独（`n=98, +0.3209 R`）の切り出し
   - 単純符号反転（Track A 逆方向 `+0.0985 R, CLB -0.1348`）または SL / Donchian / z 閾値の微修正

---

## 3. KC01 Append-Only 実運用更新（21戦略＋10敗因）＆ W07 Frontier B 最終決戦指令

- **KC01 Append-Only 更新（既存 29 枚は 0 バイト完全不変・可変ローリング文書参照禁止）**:
  - `knowledge/cards/cases/GSR-FXSWG-001.json`（`REJECTED_PERMANENT_FREEZE`, `UNTOUCHED_100PCT_LOCKED`）
  - `knowledge/cards/failures/FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG.json`
  - `compile_knowledge.py` 再コンパイル ＋ `lint_knowledge.py` **5 / 5 PASS (`cases=21, failures=10, total_errors=0`)** を確定。
- **次週 `GSR-2027W07` 戦略指令（オーナー一任承認に基づく最終価格オンリー決戦）**:
  - 次戦 `GSR-2027W07` は **Frontier B（3通貨クロスセクショナル相対強度・ファクター分解：`GSR-FXCS-001`）** を **「FX 主要 3 通貨・価格データのみ（既存 42 IS Parquet）による最終決戦（1戦区切り）」** としてゼロベース事前登録（`M = 1..2`, IS 2015–2021 限定, `oos_locked = True`）で検証する。
  - もし W07 Frontier B でも IS 不通過となった場合は、「FX 主要 3 通貨・価格オンリー探索」を正式卒業とし、W08 以降は **フェーズ2（外部経済・金利差・実スワップ・クロスアセット結合）** または **フェーズ3（別市場：株価指数・金 XAUUSD・株式・暗号資産等への横展開）** へ正式ピボットする（詳細は `GSR-2027W06_Stage3_to_W07_Stage1_Handover.md` 参照）。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「なぜスプレッド税を 1/4（`<=1.17% R`）に潰しても、単一通貨の方向当ては 21 連敗（W46–W06）したのか？」**:
  - W46–W05 のイントラデイ敗退では「スプレッド摩擦と 20:30 UTC 強制決済ノイズ」が主犯と疑われた。しかし W06 Frontier A でその 2 つを完全に除去したにもかかわらず、単一通貨の価格オンリー方向当ては依然として `CLB < 0`・`23` 連敗・伸長帯域 `|z_mom_60d| >= 1.00` での `-0.31〜-0.34 R` 崩壊を再現した。これは主要 G10 通貨スポット価格の単系列自体が、金利差キャリーや相対ファクターを除いた純価格ベースでは極めて効率的（ランダムウォーク近傍）であることを実証する決定的な構造的証拠である。
- **ちゃぶ台返し②：「オーナー承認ファストクローズと 1戦区切り卒業ゲートの価値」**:
  - IS で明確に `0 / 2` 不通過となった候補に対し、OOS を 1 バイトも消費せず、無駄な派生改良に陥らずに即座に KC01 へ敗因を刻印して次フロンティア（Frontier B）へ進む規律こそが、研究資本と OOS 資産を同時に保全する最適解である。

---

## 5. W06 Stage 1 / Stage 2 確定資産 SHA-256 参照（完全一覧は `GSR-2027W06_SHA256_MANIFEST.json`）

- `stage1_profile_gsr_fxswg_001.py`: `bdd4499409e971e74f929e18673647f20ac748532cbbbf22a818bd157d285f0d`
- `stage1_to_stage2_handover_manifest_gsr_fxswg_001.json`: `e2b8f27db2110e8e564a3663df29a1ec31ce2942665406461486e2e61954728a`
- `GSR-2027W06_Stage1_FXSWG001_Profile_Report.md`: `618ec5e5c82fcdfb197f367c80767ab38dfd2d4b118b40159a70b796095f0e16`
- `stage2_evaluate_gsr_fxswg_001.py`: `4547a432fb81ad16af0972324afdb5b6c55f94ce37e2b76e9c84f8720a1e22ad`
- `stage2_results_summary_gsr_fxswg_001.json`: `1f865a873ce158a31a3616a12358d8940b7fb4c1cd2603684d1400bdb715fb12`
- `spark_audit_handover_manifest_gsr_fxswg_001.json`: `3d4fb430ba22fbdaba1d0036aa62c9eda9c12fd193947b12c7c25d6961e9563b`
- `GSR-2027W06_Stage2_FXSWG001_Report.md`: `b9e21f594428c442c862224cf18e36bd817f97169405c15d176b0a7c450d6a32`
- `stage2_fxswg001_summary_and_swap_stress_gsr_2027w06.csv`: `5fdacc18846f7b0022fd96fd6b9dba185580d55305fc0467e9012688b2e01730`
- `stage2_fxswg001_9cell_yearly_symbol_gsr_2027w06.csv`: `a72119b136fbd4860c4fb44ccc6a75a3477c718c2c9163d7b11488403449142c`
- `stage2_fxswg001_portfolio_streaks_dd_gsr_2027w06.csv`: `06eb755a46e405c31a96966143e12c00ac2a05928526d5e3de8708a6aedf2243`
- `tests/test_stage1_gsr_fxswg_001.py`: `0a31819e578129fac93bdf88961e530236132bc9304fe284a25da63cda9be189`
- `tests/test_stage2_gsr_fxswg_001.py`: `6d1b78cebacd1cd6c09eaf7128dc737c6e753202b5ca6886787ba788ecc3745f`
- ローカル SSD 専用 IS 3 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_fxswg_001.parquet`: `024a9a17e8c1c66e7b2224c700524ea98644c74a2462c6c4c733803b1bba3626`
  - `is_2015_2021_opportunity_ledger_gsr_fxswg_001.csv`: `9b5bd25d849d88f55f20f45ebbeebf471f5ca095565d61c7c3fb33469a05fd4a`
  - `is_2015_2021_stage2_trade_outcomes_gsr_fxswg_001.parquet`: `01ae5ca65e8fcf5bc6436a18df21be80520014bd9a575f7fee67e6d346ec7838`

<!-- RESEARCH_TRACE_END -->
