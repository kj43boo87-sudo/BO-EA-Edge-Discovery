# GSR-2027W02 週次統合総括書（新基盤初陣2候補 `GSR-LIQSHIFT-001` ＆ `GSR-EVTOPEN-001` 永久凍結・5分BO構造診断・W03 `FX_EXPANSION` 転換）

🏷️ [TRACE: GSR-202612-W5-FRI | 正式棄却・永久凍結確定（REJECTED：GSR-LIQSHIFT-001 ＆ GSR-EVTOPEN-001・OOS完全ロック維持） | GSR-2027W02 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W02; GSR-LIQSHIFT-001; GSR-EVTOPEN-001; GSR-LIQSHIFT-001_LOSS_FORENSICS; GSR-202701-W1-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; GSR-2027W02_SHA256_MANIFEST.json; historical_detailed_stats_manifest_is.json
record_id: GSR-202612-W5-FRI
session_title: GSR-2027W02 週次統合総括書（2026-12-25）
case_id: GSR-202612-W5-FRI
parent_case_id: GSR-2027W02
decision: REJECTED (GSR-LIQSHIFT-001 & GSR-EVTOPEN-001 Permanently Frozen -> Pivot to GSR-2027W03 FX_EXPANSION GSR-FXSES-001)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched)
-->

- **作成日**: `2026-12-25 JST`（第3工程確定実行: `2026-12-26 JST`）
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **ローカルGit正本（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w02-stage3-close`・`main 2b7302a` 非改変）
- **基盤・監査連携**: 凍結済み `gsr_audit_core v1.0.0` ＋ IS専用 `float64` Parquet 42本（`562,788,410` 行・v1.3 SHA-256 `de7655d2...72e09f7`）＋ Aegis 一括独立監査 **`GSR-202701-W1-SPARK`（`audit_verdict: FAIL`）**
- **OOS 保護**: **`oos_locked = True` / `oos_rows_inspected = 0`**（**`AUDJPY` 2022–2026 100% 未開封 OOS** 完全無傷維持）

---

## 1. `GSR-2027W02` 全4本柱の実行・検証総括（IS 2015–2021 限定）

`GSR-2027W02` は新基盤（42本 IS専用 Parquet × 凍結 `gsr_audit_core v1.0.0` × `00_Command_Bus`）の初陣週次として、2つの5分BO新規候補・1つの負け局所フォレンジック診断・1つの過去IS全17系列詳細統計エクスポート（`TASK_A`）を完遂し、全 **55 / 55** 単体・回帰テスト PASS（Warning 0）および全 **25 / 25** 契約 SHA-256 ローカル実測完全一致を達成した。

### 1.1 候補1：`GSR-LIQSHIFT-001`（流動性レジーム切替・ストップ掃討吸収 5分BO）— **REJECTED（永久凍結）**

| 通貨ペア | `n` (`continuity_pass_6m`) | `+0.0p WR` | `+0.1p WR` / EV | `+0.1p CLB_97.5%(t)` | `+0.2p WR` | `real_hs WR` | 192セル正CLB | 5万円公式残高 / DD% (`ruin`) | 裁定 |
| :--- | ---: | ---: | :---: | ---: | ---: | ---: | :---: | :--- | :---: |
| **`AUDJPY` (PRIMARY)** | 38,133 | `51.84%` | `50.04%` / `-0.0743` | `-0.0836` | `48.18%` | `43.77%` | `0 / 64` | `750円` / `98.80%` (`True@1705`) | **REJECT** |
| **`EURUSD` (SECONDARY)** | 36,460 | `51.27%` | `48.62%` / `-0.1006` | `-0.1101` | `46.10%` | `46.86%` | `0 / 64` | `50円` / `99.90%` (`True@370`) | **REJECT** |
| **`USDJPY` (SECONDARY)** | 42,595 | `51.41%` | `48.97%` / `-0.0941` | `-0.1030` | `46.82%` | `47.23%` | `0 / 64` | `600円` / `98.80%` (`True@671`) | **REJECT** |

- 逆方向 `+0.0p WR` も `45.84%〜46.30%`（EV `-0.1520〜-0.1434`）へ悪化し、符号反転偽陰性を完全に否定。

### 1.2 診断専用：`GSR-LIQSHIFT-001_LOSS_FORENSICS`（負け4タイプ解剖＆36対策ジレンマ検証）

- **排他4タイプ解剖（`+0.1p`・全117,188件・保存則100%一致）**:
  - 最大敗因は **`TYPE_A`（早撃ち即貫通 `<= 0.1p`）** で全体の **`24.89%〜26.56%`** を占め、次いで `TYPE_B`（満期ズレ `>= 0.5p`：`12.81%〜15.27%`）、`TYPE_C`（力不足：`8.00%〜9.36%`）、`TYPE_D`（薄氷摩擦死 `1.81%〜2.65%`）。
- **1〜5分経過時間減衰**: `k = 1m -> 5m` にかけて勝率は漸増するが、`5m` 到達時点でも全通貨 `+0.1p WR <= 50.04%`（平常スプレッド圏 `48.45%〜48.96%`）。
- **対策 C1〜C6 ＆ ペア P1〜P6（全36組合せ）**: 効率比（負け削減率 ÷ 勝ち巻き添え率）は **`0.919〜1.078`** に収束（最良 `C5_DEEP_SWEEP_ONLY` USDJPY `1.078` でも `+0.1p WR 49.85%` / `CLB -0.0885`）。事後フィルター救済不能を完全実証。

### 1.3 候補2：`GSR-EVTOPEN-001`（未踏4大実需イベント境界 × 3通貨 × 2方向 × 3コホート 5分BO）— **REJECTED（永久凍結）**

- 評価母数 `21,570` 件（Non-Flat `21,340` + FLAT除外 `230`、M1結合欠損 `0`）。
- **全72評価系列で全ゲート通過 `0 / 72`（`overall_provisional_verdict = IS_FAIL_CANDIDATE_REJECT`）**。
- 全72系列中 1 位の `STRETCHED_NORMAL_SPREAD / TOKYO_EQUITY_OPEN / EURUSD / REVERSION`（`n = 536`）のみ `+0.1p EV > 0`（`WR 55.78%`, `EV +0.0320`, `5万円残高 67,150円 / Max DD 22.44% / ruin=False`）を記録したが、**Gate 2 不合格**（`CLB_97.5%(t) = -0.0438 < 0`, `Bonf(24) CLB = -0.0873 < 0`, `Bonf(24) p = 1.0000`）・**Gate 3 不合格**（`WF LATE 53.95% < 54.0541%`, 9セル黒字 `0/9`）・**Gate 5 不合格**（`+0.2p WR 53.54% < 54.0541%`）。残り 71/72 系列はすべて `+0.1p EV <= -0.0360`。

### 1.4 `TASK_A`：過去 IS 17系列 詳細統計エクスポート（スプレッドシート統合基盤）

- W46・W47・W48・W50・W52・`GSR-2027W01`・`GSR-2027W02` の過去IS機会台帳から計 **17系列** を `gsr_audit_core v1.0.0`（`+0.1p`・`EPS=1e-9`・`50,000円` 公式審査モード）で統一再集計し、月間勝率（`1,426`行）・RLE連勝連敗ヒストグラム（`383`行）・Top-5 DDポイント（`98`行、`DD_OFFICIAL_50K_RUIN_STOP` と `DD_CONTINUOUS_UNBOUNDED_ALL` の厳格分離実装）を軽量CSVで正本出力済（`historical_detailed_stats_manifest_is.json` SHA-256: `0a91981e564dea2b29a73ca376b39e720e0d8489a5fbb7c29778b399eb1f2103`）。

---

## 2. 5分BOの構造的限界診断と次週 `GSR-2027W03`（`FX_EXPANSION`）転換方針

1. **5分BO「0.1p解像度」＆「右裾切り捨て」の二重障壁**:
   - 一般帯（VOLBRK / CROSSLL / LIQSHIFT）でも、未踏4大実需イベント境界（EVTOPEN）でも、5分間の価格変化に対して `+0.1p〜+0.2p` 摩擦と `1.85` 固定ペイアウト（BE `54.0541%`）を超える定常ドリフト $\mu_{5m} \ge 0.102\,\sigma_{5m} + f$ は存在しなかった。
   - 獲得値幅中央値が `+0.10p` オーダーの微弱シグナルは、実スプレッドと固定ペイアウト上限（`+0.85` 打ち切り）の組み合わせにより必然的に負の期待値へ収束する。
2. **`GSR-2027W03` 本命 `GSR-FXSES-001`（`FX_EXPANSION`）への全面転換**:
   - **時間軸引き上げ＋スプレッド税圧縮**: M30確定足・アジアレンジブレイク・`SL_pips = max(15.0, 15.0 * median_spread_60s, 1.0 * ATR14_H1)`（コア `<= 45.0p`）により、W01の「圧縮-SLパラドックス（`4.0p` SL）」を物理排除。
   - **非固定TPによる右裾解放**: Exit A（NYロールオーバー前 `min(15:30 America/New_York, 20:30 UTC)` 強制時間決済）vs Exit B（`+1.0R` 実コスト込み建値移動 ＋ `1.5 * ATR14_H1` トレーリング、M1/ティック逐次走査で同一バーSL先行厳守）を対比検証。
   - **50,000円国内25倍・厳密資金リアリティ**: Mode 1（`1R = 500円` 統計主軸）＆ Mode 2（`0.01 lot` 固定 ＆ 動的マイクロロット上限 `0.03 lot`）、同時3通貨リスク合算上限 `<= 2.0%`、Max DD 上限 `<= 25.0%`。
   - **Judas Swing 事前分離＆方向対称評価**: Stage 1 にて Spark 提言の2特徴量（`asia_compression_dwell_idx`, `break_bar_out_of_range_dwell_ratio_15s`）を含む5指標をラベルフリー算出し、Stage 2 では Breakout Continuation と Judas Swing Reversion の両方向を多重検定補正付きで対称評価する。

---

## 3. ローカル SHA-256 監査（Spark 透明性要件 100% 充足）

Aegis 監査 `GSR-202701-W1-SPARK` の透明性注記（Google Drive API 制約による `.py` / `.json` バイナリ SHA-256 未実測）に対し、M1 Pro ローカル実機で以下を全件実測・Fail-Closed 照合し、[GSR-2027W02_SHA256_MANIFEST.txt](GSR-2027W02_SHA256_MANIFEST.txt) / [GSR-2027W02_SHA256_MANIFEST.json](GSR-2027W02_SHA256_MANIFEST.json) に固定した：

- 契約必須正本 **23 / 23 件**: **100% `EXACT_MATCH`**
- ローカル SSD 専用機会台帳 **2 / 2 件**: **100% `EXACT_MATCH`**（ハッシュ記録のみ、Git/Drive 厳格除外）
- 凍結コア `gsr_audit_core/*`（7ファイル）＋ `tools/build_is_parquet_cache.py`: **`main 2b7302a` 比 0バイト非改変・全件記録済**
- 追加 W02 資産・TASK_A・テスト（18ファイル）: **全件実測記録済**

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「イベント境界ならエッジがあるはず」という直感の崩壊と多重検定の罠**:
  - 4イベント × 3通貨 × 2方向 × 3コホート＝72系列を走査すれば、真の期待値がゼロ（完全ランダム）でも、数個の系列は標本誤差で `+0.1p EV > 0` や `WR 55%〜58%` へ一時的に跳ね上がる。実際に Top-1 の `TOKYO_EQUITY_OPEN / EURUSD / REV / STRETCHED_NORMAL_SPREAD` は `+0.0p WR 58.02%`・5万円残高 `67,150円` という魅力的な見かけを示したが、HAC標準誤差と Bonferroni($M=24$) 補正・`+0.2p` 摩擦負荷を通した瞬間に `Bonf(24) p = 1.0000` の完全なノイズであることが露呈した。**「見かけ黒字1本を救済せず、事前登録の統計下限と多重検定で冷徹に斬り捨てる」** プロセスこそが、新基盤 `gsr_audit_core v1.0.0` 最大の成果である。
- **ちゃぶ台返し②：「M30足だけでトレーリングを検証する」誘惑に潜む隠れ Look-ahead**:
  - 次週 `GSR-FXSES-001` で最も危険な罠は、M30足の High/Low だけを見て「先に `+1.0R` に達して建値移動した後に SL を回避した」と都合よく仮定する OHLC 内順序 Look-ahead である。新基盤の M1 / ティック `float64` IS Parquet を用いた時系列逐次走査と「同一バー衝突時は無条件で SL 先行」ルールを Stage 2 設計時から組み込むことで、FX 領域でも一切の幻想を許さない厳格検証を貫徹する。

<!-- RESEARCH_TRACE_END -->
