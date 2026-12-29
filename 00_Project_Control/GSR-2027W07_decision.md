# GSR-2027W07 Decision Record — `GSR-FXCS-001` Frontier B 最終価格オンリーFX決戦（4通貨直交分解×2脚マーケットニュートラル相対強度 `M=2`）最終裁定（`IS_FAIL_PERMANENT_FREEZE` ＆ 価格オンリー主要3通貨FX正式卒業確定）

- **Pipeline Case ID**: `GSR-2027W07`（第3工程レコードID: `GSR-202701-W3-TUE` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W07-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`FX_EXPANSION_FRONTIER_B_CROSS_SECTIONAL_RELATIVE_STRENGTH`)**: **`GSR-FXCS-001`**（価格データオンリー主要3通貨FX最終マイルストーン・完全ゼロベース事前登録 `M = 2` — NY クローズ `17:00 America/New_York` 5日制厳密3通貨共通D1確定足［`1,816`共通日・非共通日 `0`・Zero Forward-Fill・ベースライン `1,744`日］から4通貨直交強度［`s_AUD, s_EUR, s_USD, s_JPY; sum=0`］および2脚マーケットニュートラル・スプレッド［`SYN_AUDUSD = AUDJPY - USDJPY`（円要因 `53.21%` 相殺、`VRR=0.4679`）／`SYN_EURJPY = EURUSD + USDJPY`（ドル要因 `43.81%` 相殺、`VRR=0.5619`）］を構築し、翌営業日 `02:00 UTC` 参入・最長5営業日保有・1スプレッド同時ライブスロット解放ポートフォリオ × `EXIT_A_TIMESTOP`［Track A: 20日クロスセクショナル・モメンタム `n=284` vs Track B: 5日短期相対平均回帰 `n=311`］＋ 事前登録二次診断 `EXIT_B_TP15R_BE`［Track A `n=442`, Track B `n=396`］、IS 2015–2021 全 `554,954,088` フルティック厳密 Bid/Ask 走査・欠損参入 `0`・全 `4,695` 明細行）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: オーナー承認ファストクローズにより省略（IS 0/2 不通過［各 0/4］・OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全4系統保存則・HAC CLB/Bonf(2)/Bonf(4)・Cochran Q/I^2・WF・Mode 1・全4,695明細行一致確認済）。Spark 監査レポートの捏造は一切行っていない。
- **Decision Date**: `2026-12-29 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-FXCS-001` Track A / Track B × `EXIT_A` / `EXIT_B` 全系統を永久凍結確定 ＆ 価格オンリー主要3通貨FX探索［W46–W07：22戦略・11敗因・全5領域］を正式卒業**）
- **W08 Graduation & Exhaustive Roadmap Verdict**: **`GRADUATED_FROM_PRICE_ONLY_FX_PIVOT_TO_PHASE2_THEN_PHASE3`**（オーナー一任承認 `OWNER_SYSTEMATIC_EXHAUSTIVE_ROADMAP_DELEGATION_2026-12-29_JST` に基づき、第1陣 **Phase 2: W08 外部経済ファクター・FRED 日米豪金利差＆VIX キャリー統合 `GSR-FXCARRY-001`** ➔ 第2陣 **Phase 3: 非FX市場展開 `XAUUSD ➔ US500/JP225 ➔ 株・暗号資産`** の虱潰し順次検証へ移行）
- **OOS Consumption & Protection**:
  - **全 3 通貨 2022–2026 OOS**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0`**（W07 全工程を通じて IS 2015–2021 42本 Parquet のみ参照。`max_tick_ts_ms = 1640987996170 < 1640995200000`。2022年以降 OOS・生 CSV・W05 ローカル OOS キャッシュへ 1 バイトも非接触。`USDJPY / EURUSD` 非フィキシング帯域は完全未開封 `UNTOUCHED_LOCKED` 維持）
- **MQL4 / EA 工学ステータス**: `GSR_FXCS_001.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W07_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W3-TUE | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE 確定・価格オンリー主要3通貨FX正式卒業・OOS完全未開封維持・KC01 22+11 Append-Only更新・W08 Phase 2 FRED金利差＆VIXキャリー GSR-FXCARRY-001 ➔ Phase 3非FX市場 虱潰しロードマップ確定） | GSR-2027W07 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W07; GSR-FXCS-001; GSR-2027W07-S1-FXCS-001; GSR-2027W07-S2-FXCS-001; GSR-2027W07-S3-CLOSE; OWNER_SYSTEMATIC_EXHAUSTIVE_ROADMAP_DELEGATION_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W07_SHA256_MANIFEST.json
record_id: GSR-202701-W3-TUE
session_title: GSR-2027W07 総監督最終裁定書（GSR-2027W07_decision.md）
case_id: GSR-202701-W3-TUE
parent_case_id: GSR-2027W07
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-FXCS-001 Track A & Track B under EXIT_A and EXIT_B permanently frozen; 0/2 M=2 passed [0/4 each]; gross Mid negative across all 4 series; zero OOS touched; Spark audit waived by owner fast-close with Director 100% independent Python reconciliation; Price-Only 3-Pair FX formally graduated after 22 strategies / 11 failures across 5 domains; KC01 updated to 22 cases + 11 failures; W08 pivots to Phase 2 FRED Macro/Carry GSR-FXCARRY-001 followed by Phase 3 Non-FX Markets XAUUSD/US500/JP225)
oos_locked: true (IS 2015-2021 only; oos_rows_inspected=0; USDJPY/EURUSD untouched)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（1スプレッド同時ライブスロット解放 × `EXIT_A_TIMESTOP`）

| 仮説 (`EXIT_A_TIMESTOP`) | `n` | 条件 1: `s01_base` (`+0.1p/脚 & -0.3p/日`) 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress` (`+0.2p/脚 & -0.6p/日`) `E[R]>0` | 条件 3: 頑健性（WF前半/後半`>0` & 最良年除`>0` & 両スプレッド黒字 `2/2`） | 条件 4: 5万円国内25倍安全性（Mode 1 DD`<=25%` & Mode 2-A 純利益`>0`, DD`<=25%`, `minMMR>=100%`） | 合否 (`4条件`) | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (20日 CS モメンタム)** | 284 | **FAIL** (`E[R]=-0.1012 R`, `CLB=-0.2622 R`, `Bonf(2)=-0.2856 R`, `WR 34.5%`, `PF 0.843`, 粗Mid `-0.0612 R`) | **FAIL** (`-0.1224 R`) | **FAIL** (WF前半 **`-0.1078`** / 後半 **`-0.0927`**, 最良年除 **`-0.1743`**, 黒字スプレッド **`0/2`** [`SYN_AUDUSD -0.1751, SYN_EURJPY -0.0251`]) | **FAIL** (Mode 1: `35,634円`, DD **`37.28%`**; Mode 2-A: `26,077円` [`-23,923円`], DD **`51.45%`**, `minMMR 258.6%`) | `0 / 4` (`F/F/F/F`) | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (5日 CS 短期回帰)** | 311 | **FAIL** (`E[R]=-0.0648 R`, `CLB=-0.2145 R`, `Bonf(2)=-0.2361 R`, `WR 35.7%`, `PF 0.896`, 粗Mid `-0.0256 R`) | **FAIL** (`-0.0858 R`) | **FAIL** (WF前半 **`-0.1425`** / 後半 `+0.0448`, 最良年除 **`-0.0913`**, 黒字スプレッド **`0/2`** [`SYN_AUDUSD -0.1233, SYN_EURJPY -0.0103`]) | **FAIL** (Mode 1: `39,922円`, DD **`35.90%`**; Mode 2-A: `37,174円` [`-12,826円`], DD **`57.51%`**, `minMMR 221.7%`) | `0 / 4` (`F/F/F/F`) | **`IS_FAIL_PERMANENT_FREEZE`** |

- **事前登録二次診断 (`EXIT_B_TP15R_BE`: `+1.0R` ネットBE ＆ `+1.5R` TP) も `0 / 2` 全滅**:
  - `Track A × EXIT_B` (`n=442`): 粗Mid `-0.0287 R`, `s01_base = -0.0596 R` (`WR 33.9%`, `PF 0.886`, `CLB = -0.1573`, `Bonf(4) = -0.1843`), `s02_stress = -0.0721 R`, Mode 1 DD `30.03%`, Mode 2-A `33,987円 (-16,013円) / DD 38.90% / minMMR 338.1%` → **FAIL**。
  - `Track B × EXIT_B` (`n=396`): 粗Mid `-0.0815 R`, `s01_base = -0.1125 R` (`WR 30.6%`, `PF 0.787`, `CLB = -0.2147`, `Bonf(4) = -0.2430`), `s02_stress = -0.1253 R`, 黒字年 `0/7`, Mode 1 DD `46.48%`, Mode 2-A `22,708円 (-27,292円) / DD 57.30% / minMMR 225.9%`, 最大連敗 `19` → **FAIL**。
- **総合裁定**: 公式 `M = 2`（`0 / 2`［各 `0 / 4`］）および副次診断 `EXIT_B`（`0 / 2`）の全 4 系統が **摩擦ゼロの粗 Mid 時点でさえ全負** となり、Fail-Closed 規約に従い **`GSR-FXCS-001` 永久凍結（`IS_FAIL_PERMANENT_FREEZE`）** かつ **価格オンリー主要3通貨FX探索の正式卒業** を確定する。

---

## 2. 構造的敗因の定量確定 ＆ 永久禁止とする事後救済抜け道

1. **数理的ノイズ相殺の大成功と、それゆえの『価格オンリー FX ゼロ・アルファ』の完全立証**:
   - Stage 1 において、`SYN_AUDUSD` は全期間 2 脚相関 `+0.5636` により **共通円分散の `53.21%` を構造相殺（`VRR = 0.4679`）**、`SYN_EURJPY` は相関 `-0.4399` により **共通ドル分散の `43.81%` を構造相殺（`VRR = 0.5619`）** した。さらに 2 脚合算スプレッド税中央値を `1.22〜1.26% R`（目標 `<= 3.0% R` PASS）、保有スワップ換算日数を W06 の 14 日から 7 日へ半減させた。
   - それにもかかわらず、Stage 2 の 2 脚同時同期フルティック厳密 Bid/Ask 監査では **粗 Mid 期待値すら全 4 系統でマイナス（`-0.0256 R 〜 -0.0815 R`）**、両スプレッド間の Cochran 異質性検定も `Q = 0.684 (p = 0.4083, I^2 = 0.0%)` / `Q = 0.649 (p = 0.4205, I^2 = 0.0%)` と **両スプレッドで均質に敗退** し、全 4 系統 × 9 セル＝36 セル中 **`CLB > 0` は `0 / 36` セル** であった。
2. **離散ロットのノミナルティルトや証拠金制約は敗因ではない**:
   - 等名目 Mode 1 と離散 0.01 lot × 2 脚 Mode 2-A のトレード別 R 相関は Track A `r = 0.9807`（累積ティルト差 `-1,858円`）・Track B `r = 0.9795`（同 `+6,261円`）であり、50,000円口座の最低維持率も `221.7%〜338.1%`（下限 `100%` 超）を維持した。つまり敗因は実装摩擦でも口座規模でもなく、**価格オンリー主要3通貨FXにおける超過収益（Alpha）の不在**そのものである。
3. **週末ギャップ貫通SLのテールリスク確認**:
   - Track A `EXIT_A` で 5 件（最大単発 `-3.4134 R`）、Track B `EXIT_A` で 4 件（最大 `-1.8947 R`）の週末ギャップ貫通SLが発生した。
4. **永久禁止とする事後救済（Goodhart 厳禁）**:
   - `SYN_EURJPY` 単独切り出し（`s01_noswap +0.0082 R` / `s01_base -0.0103 R`）、Track B WF 後半単独（`+0.0448 R`）、2020年単独（`+0.3585 R`）、逆方向単純反転（Track A 逆方向 `s01_base +0.0148 R`, Track B 逆方向 `-0.0656 R`）、9 セル局所正値（`[1.15, 1.65)|(0.00, 0.90)` `n=37, +0.2048 R, CLB -0.4907`）、および主要3通貨の価格履歴のみを用いたあらゆる派生再探索を永久に禁止する。

---

## 3. 総監督 Python 独立検算証跡 ＆ 工学回帰検証

- **総監督独立 Python 検算（Spark 省略の完全補完）**: 全 4 系統（Track A/B × EXIT_A/B）の保存則、Newey-West HAC CLB / Bonferroni(`M=2, 4`)、Cochran `Q / I^2`、WF 前後半、Mode 1 資金曲線、およびローカル SSD 全 4,695 トレード明細行の 100% 一致を確認済み。
- **全回帰テスト ＆ KC01 監査**:
  - `unittest discover -s tests -p "test_*.py"`: **100 / 100 PASS（Warning 0）**
  - `tools/build_is_parquet_cache.py --run-tests`: **11 / 11 PASS（Warning 0）**（計 **111 / 111 ALL PASS**）
  - KC01 Append-Only 実運用更新: 既存 31 カード（21 戦略＋10 敗因）0 バイト不変のまま `GSR-FXCS-001.json` ＆ `FAIL-PRICE-ONLY-FX-CROSS-SECTIONAL-ZERO-ALPHA.json` の 2 カードを純増追加（可変ローリング文書参照ゼロ）、`lint_knowledge.py` **5 / 5 PASS（`cases=22 | failures=11 | total_errors=0`）**。
  - 凍結コア `gsr_audit_core v1.0.0` ＆ `tools/*` ＆ `knowledge/schema/*` ＆ `research/gsr_2027w01..w06/*` ＆ W07 S1/S2 資産：0 バイト差分。

---

## 4. 価格オンリーFX正式卒業 ＆ 虱潰し順次ロードマップ（Phase 2 ➔ Phase 3）

オーナーの虱潰し順次検証および実行順一任承認（`OWNER_SYSTEMATIC_EXHAUSTIVE_ROADMAP_DELEGATION_2026-12-29_JST`）に基づき、以下を公式次期方針として確定する（詳細は `GSR-2027W07_Stage3_to_W08_Stage1_Handover.md` 参照）：

1. **【正式卒業】価格オンリー主要3通貨FX（W46–W07：22 戦略・11 敗因・全 5 領域）**:
   - 5分BO、定時フィキシング、ロンドンM30ブレイク、単一通貨D1 TSMOM（Frontier A）、2脚マーケットニュートラル相対強度（Frontier B）の全5領域を探索完了。主要3通貨の価格履歴オンリー探索はここに完全卒業する。
2. **【第1陣：Priority 1】Phase 2 — W08 外部経済ファクター・FRED 日米豪金利差＆VIX キャリー統合（`GSR-FXCARRY-001`）**:
   - 既存 42 本番 IS Parquet（5.6億行・`USDJPY / EURUSD` OOS 完全無傷）を 100% 活用しつつ、無料公的外部データ（FRED 日米豪短期金利/2年債利回り差・CBOE VIX・S&P500 等）を厳格な **発表日ラグ（publication-lag causality、IS 2015–2021 限定・OOS 物理遮断）** で因果結合する。
   - 足枷だった負スワップを **プラススワップ側キャリー整合（金利差順張り）** へ反転し、VIX 急騰リスクオフ時の自動撤退/円買いヘッジを組み合わせたゼロベース `M=2` を検証する。
   - **卒業ゲート**: Phase 2（W08 外部マクロ・キャリー／必要に応じ最大1〜2戦）で IS 通過すれば Spark 監査 ➔ One-Shot OOS へ昇格。不通過なら FX 全探索を完全卒業し、即座に第2陣 Phase 3 へ移行する。
3. **【第2陣：Priority 2】Phase 3 — 非FX資産クラスへの防弾検証工場横展開（`GSR-2027W09_OR_W10`〜）**:
   - `Step 3-A: 金スポット（XAUUSD）` ➔ `Step 3-B: 株価指数 CFD（US500 / JP225）` ➔ `Step 3-C: 個別株 / 暗号資産等` の順で、`gsr_audit_core v1.0.0` + `KC01` + Command Bus + IS/OOS 物理分離 Parquet 基盤をそのまま横展開し、構造的リスクプレミアムの源泉を虱潰しに検証する。

---

## 5. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『22 戦略・11 敗因の“全敗”は失敗なのか、それとも最高の科学的資産か？』**:
  - 通常の個人EA開発は「バックテストが右肩上がりになるまで条件を足し続け、実弾で破産する」罠に落ちる。対して本プロジェクトは、OOS を 1 バイトも汚さずに（`USDJPY / EURUSD` 100% 無傷）、5.5億行の厳密ティック上で「主要3通貨FXの価格オンリー領域では分散を半分削っても粗Mid期待値が負である」という強固な帰無結果を証明し終えた。これは **無限の無益なインジケーター探索を永久に打ち切る科学的防壁** である。
- **ちゃぶ台返し②：『なぜ Phase 3（金・指数）の前に Phase 2（FRED 金利差・VIX キャリー）を 1 陣に置くのか？』**:
  - 既存の 42 本番 IS Parquet（5.6億行フルティック）と防弾検証コード資産をゼロ再構築で即座に投入でき、しかも W06/W07 で確認された **「負スワップ税（-0.032〜-0.034 R）」という物理的コストを逆に「プラススワップ収益（金利差リスクプレミアム）」へ反転できる唯一の未踏FXメカニズム** だからである。しかも不通過なら即座に FX 完全卒業 ➔ Phase 3（XAUUSD）へ進む明確な退路が事前固定されている。
- **ちゃぶ台返し③：『Phase 2 の最大地雷（外部マクロデータの“事後改定＆発表時刻ラグ”リーク）をどう防ぐか？』**:
  - 経済指標や FRED 系列には「週末・祝日欠損」「発表遅延」「後方改定（vintage revision）」の罠がある。W08 Stage 1 では **市場価格で確定し改定されない日次市場系列（2年債利回り・VIX終値・S&P500終値・政策金利確定値）** を優先採用し、`available_at` を「米国市場引け後（NY 17:00 確定）➔ 翌営業日 02:00 UTC 参入」へ厳格固定して 100% 因果性を担保する必要がある。
