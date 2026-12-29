# GSR-2027W07 Stage 3 ➔ GSR-2027W08 Stage 1 公式引き継ぎ書（価格オンリー主要3通貨FX正式卒業 ＆ 虱潰し順次ロードマップ［第1陣 Phase 2: 外部経済ファクター・FRED 日米豪金利差＆VIX キャリー統合 `GSR-FXCARRY-001` ➔ 第2陣 Phase 3: 非FX市場展開］）

- **作成日**: `2026-12-29 JST`
- **発出元 / レコードID**: `GSR-2027W07-S3-CLOSE` / `GSR-202701-W3-TUE`
- **引き継ぎ先**: `GSR-2027W08` Stage 1（`PHASE_2_EXTERNAL_MACRO_CARRY_AND_CROSS_ASSET` — 仮称 `GSR-FXCARRY-001`）
- **承認根拠**: `OWNER_SYSTEMATIC_EXHAUSTIVE_ROADMAP_DELEGATION_2026-12-29_JST`（オーナーによる虱潰し順次検証承認および実行順の総監督一任）
- **Spark 独立監査ステータス（W07）**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`（ゼロ捏造原則厳守・総監督 Python 独立検算 100% 一致確認済）
- **配布同期契約**: **3拠点5コピー単一 SHA-256**（Repo `00_Project_Control` / Repo S3 ミラー / Repo S1 ミラー / Google Drive S3 / Google Drive S1）

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W3-TUE | 次期引き継ぎ（価格オンリー主要3通貨FX正式卒業・虱潰しロードマップ確定：第1陣 Phase 2 W08 外部経済ファクター FRED日米豪金利差＆VIXキャリー統合 GSR-FXCARRY-001 ➔ 第2陣 Phase 3 非FX市場 XAUUSD/US500/JP225/株・暗号資産） | W07 Stage 3 ➔ W08 Stage 1 引き継ぎ]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W07; GSR-FXCS-001; GSR-2027W07_decision.md; OWNER_SYSTEMATIC_EXHAUSTIVE_ROADMAP_DELEGATION_2026-12-29_JST; knowledge/compiled/stage1_label_free_brief.md; knowledge/compiled/explored_space_matrix.md
record_id: GSR-202701-W3-TUE
session_title: GSR-2027W07 Stage 3 ➔ GSR-2027W08 Stage 1 公式引き継ぎ書
case_id: GSR-202701-W3-TUE
parent_case_id: GSR-2027W07
decision: HANDOVER_TO_W08_PHASE2_EXTERNAL_MACRO_CARRY (Price-Only 3-Pair FX formally graduated after 22 cases / 11 failures across 5 domains; Priority 1 Phase 2 W08 GSR-FXCARRY-001 [FRED rates + VIX carry]; Priority 2 Phase 3 Non-FX Markets [XAUUSD -> US500/JP225 -> Equities/Crypto])
oos_locked: true (IS 2015-2021 only; USDJPY/EURUSD 2022-2026 OOS 100% untouched)
-->
```

---

## 1. W07 確定ファクト ＆ 正式卒業領域（再探索永久禁止）

1. **W07 `GSR-FXCS-001`（Frontier B）確定結果**:
   - Stage 1 にて 4 通貨直交分解＋2 脚マーケットニュートラル化により、`SYN_AUDUSD` で共通円分散 `53.21%` 相殺（`VRR=0.4679`）、`SYN_EURJPY` で共通ドル分散 `43.81%` 相殺（`VRR=0.5619`）、2 脚合算スプレッド税 `1.22〜1.26% R` を達成。
   - しかし Stage 2 フルティック厳密 Bid/Ask 監査（554.95M ティック・`missing_entries=0`）で公式 `M=2` は **`0 / 2` 不通過（各 `0 / 4`）**、副次 `EXIT_B` も **`0 / 2` 不通過**、さらに **摩擦ゼロの粗 Mid 期待値すら全 4 系統マイナス（`-0.0256 R 〜 -0.0815 R`）**・両スプレッド均質敗退（`Cochran I^2 = 0.0%`）・36 セル中正 CLB `0 / 36` となり、**`IS_FAIL_PERMANENT_FREEZE`** 確定。
2. **価格オンリー主要 3 通貨 FX の正式卒業宣言**:
   - W46–W07 を通じ、5 分 BO・定時フィキシング・イントラデイ FX（M15/M30/H4/H1）・単一通貨 D1 TSMOM（Frontier A）・2 脚クロスセクショナル相対強度（Frontier B）の全 5 領域（KC01 **22 戦略・11 敗因**）を網羅検証し終えた。
   - **W08 以降、主要 3 通貨（`AUDJPY / EURUSD / USDJPY`）の価格データ（OHLC / Tick）のみを入力とする新規手法・派生・事後フィルター・符号反転は一切禁止する。**
3. **OOS 保護資産の引き継ぎ状態**:
   - `oos_locked = True` / `oos_outcomes_locked = True` / W07 `oos_rows_inspected = 0`。
   - `USDJPY` / `EURUSD` 2022–2026 非フィキシング帯域および全 3 通貨マルチデイ D1 OOS 帯域は完全未開封（`UNTOUCHED_LOCKED`）として保全されている（`AUDJPY` 2022–2026 ロンドン M30 帯域のみ W05 で `CONSUMED_VIEWED_EVAL_LOCKED` 消費済み）。

---

## 2. オーナー承認 虱潰し順次ロードマップ（Priority 1 ➔ Priority 2）

### 【Priority 1：第 1 陣】Phase 2 — 外部経済ファクター・FRED 日米豪金利差 ＆ VIX キャリー統合（開始週: `GSR-2027W08` / 仮称 `GSR-FXCARRY-001`）

- **基本戦略・ミッション**:
  - 既存の 42 本番 IS Parquet（`AUDJPY / EURUSD / USDJPY` 2015–2021・5.6 億行フルティック・`USDJPY / EURUSD` OOS 完全無傷）を 100% 活用しつつ、無料公的外部経済データ（**FRED 日米豪短期金利 / 2 年債利回り差・CBOE VIX・S&P500 等**）を **厳格な発表日ラグ（publication-lag causality、IS 2015–2021 限定・OOS 物理遮断）** で因果結合する。
  - W06・W07 で一貫して足枷となった負スワップ（`-0.3p/スワップ日`）を、**プラススワップ側キャリー整合（金利差順張り＝高金利通貨ロング・低金利通貨ショート）** へ構造反転させ、さらに **VIX 急騰リスクオフ局面でのキャリー自動撤退または円買いヘッジ** を組み合わせたゼロベース `M = 2` を事前登録・検証する。
- **W08 Stage 1（Pure Label-Free）必須着手順**:
  1. **外部マクロデータ契約の凍結（IS 2015–2021 厳格切断・SHA-256 マニフェスト固定）**:
     - 後方改定（revision）のない日次市場確定系列（例：FRED `DGS2` 米2年債、`IRLTLT01JPM156N` ではなく市場日次金利 / 政策金利確定系列、`VIXCLS` CBOE VIX 終値、`SP500` 終値、RBA/BoJ/Fed 政策金利または 2Y 国債利回り差）を選定し、IS 期間（`<= 2021-12-31`）のみをローカル SSD 専用キャッシュへ格納・SHA-256 固定する（2022年以降の外部データも OOS 物理遮断！）。
  2. **厳格な因果結合契約（Publication-Lag Causality）**:
     - 外部データ観測日 `D` の米国市場確定値（NY 17:00 確定）は、最短でも **翌営業日 `02:00 UTC` 以降** のエントリー判定にのみ使用可とする（同日先読み・休日補間リーク・未来改定値混入を単体テストで Fail-Closed 反証）。
  3. **ゼロベース `M = 2` 仮説案（W08 Stage 1 で数値凍結）**:
     - Track A: **リスク調整キャリー順張り（金利差プラス側 × VIX 平常レジーム）** — プラススワップ方向のみ許可し、VIX 急騰時は新規停止またはリスクオフ退避。
     - Track B: **リスクオフ・キャリー巻き戻しヘッジ（VIX 急騰 / 株急落ショック時の円買いショート）** — キャリー崩壊尾リスクを逆手に取る対照仮説。
  4. **スワップ・モデルの正直な検証**:
     - Stage 2 では「金利差比例の現実的プラススワップ（保守的ブローカー・マークアップ控除後）」と「スワップゼロ基準（純粋価格キャリー・ドリフト）」および「逆風ストレス」の複数シナリオで、キャリー収益頼みか価格ドリフト同伴かを分離監査する。
- **Phase 2 卒業・転換ゲート（事前固定）**:
  - Phase 2（W08 外部マクロ・キャリー／必要に応じ最大 1〜2 戦）で IS 公式 4 条件を通過すれば、Spark 独立監査 ➔ 厳格 One-Shot OOS へ昇格する。
  - Phase 2 が IS 不通過となった場合は **FX 主要 3 通貨の全探索を完全卒業** し、一切の未練なく即座に第 2 陣 **Phase 3（非 FX 市場）** へ移行する。

### 【Priority 2：第 2 陣】Phase 3 — 非 FX 資産クラスへの防弾検証工場横展開（開始目安: `GSR-2027W09` または `W10`〜）

本プロジェクトで完成させた防弾検証工場（`gsr_audit_core v1.0.0` + `KC01` + Command Bus + IS/OOS 物理分離 Parquet ビルダー）をそのまま非 FX 資産クラスへ横展開し、構造的リスクプレミアムの源泉を以下の順序で虱潰しに検証する：

1. **Step 3-A: 金スポット（`XAUUSD`）**
   - インフレ・実質金利・安全資産フローに起因する構造的トレンド＆ボラティリティ非対称性。Dukascopy M1/Tick 形式との親和性が極めて高く、既存 Parquet ビルダーの最小改修で投入可能。
2. **Step 3-B: 株価指数 CFD（`US500` / `JP225`）**
   - 構造的株式リスクプレミアム（長期正ドリフト）、月末・週次リバランス需給、暴落後（高 VIX）平均回帰。
3. **Step 3-C: 個別株 / 暗号資産等**
   - 構造的モメンタム・ドリフト、暗号資産パーペチュアル・ファンディングレート裁定等。

---

## 3. W08 Stage 1 起動時の必読入力契約（KC01 Label-Free 準拠）

W08 Stage 1 担当エージェント（Antigravity / Stage 1 Profiler）は以下の最新正本を Gate 1 入力として必ず照合すること：
1. `00_Project_Control/MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`
2. `00_Project_Control/GSR-2027W07_Stage3_to_W08_Stage1_Handover.md`（本書・単一 SHA-256）
3. `knowledge/compiled/stage1_label_free_brief.md`（KC01 22 戦略・11 敗因 最新コンパイル済 Label-Free 要約）
4. `knowledge/compiled/explored_space_matrix.md`（KC01 最新探索済み空間マトリクス）
5. `C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json`（v1.3 凍結正本）

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『50,000円国内25倍口座で、キャリー（金利差）のプラススワップは本当に意味のある金額になるか？』**:
  - 仮に日米金利差が `3〜4%` の局面で `USDJPY` 0.01 lot（名目約 11〜15 万円）を保有すると、1日あたりの理論キャリーは約 `10〜15円`（年間 `3,600〜5,500円`＝5万円口座比 `年率 +7〜11%` 相当）だが、同時に1日のボラティリティ（約 `700〜1,000円`）に対して `1/70` と小さく、リスクオフ急落1回で数ヶ月分のスワップが吹き飛ぶ「コツコツドカン（負の歪度）」がキャリー戦略最大の本質的リスクである。だからこそ W08 では **金利差単体ではなく VIX レジーム連動リスクオフ制御（Track A/B の組み合わせ）** を正面から数理検証する価値がある。
- **ちゃぶ台返し②：『2015–2021 IS 期間の金利環境（2015–2018 利上げ vs 2020–2021 ゼロ金利）は OOS（2022–2026 大幅利上げ）と非対称ではないか？』**:
  - 極めて鋭い指摘である！ 2020–2021 年は COVID により日米豪ともに超低金利へ収斂したため、IS 後半の金利差は極小化した。W08 Stage 1 では必ず **年次別（2015–2021）の金利差分布（`spread_bps` 分位点）とキャリー発火件数** を Label-Free でプロファイリングし、2020–2021 の低金利差レジームで無意味なゼロ・キャリー取引を自動遮断できる閾値（例：金利差 `>= 100 bps`）の母数バランスを事前確認せよ。
