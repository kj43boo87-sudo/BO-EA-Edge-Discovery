# GSR-2027W04（GSR-FXREG-001）第2工程 特命独立性能監査レポート（Aegis / Spark）

🏷️ [TRACE: GSR-202701-W3-SPARK | ai_id: spark | audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS (USDJPY: FAIL_REJECT / AUDJPY: 条件付きOne-Shot OOS開封承認候補) | GSR-2027W04（GSR-FXREG-001）第2工程特命独立性能監査]

<!-- RESEARCH_TRACE_START
ai_id: spark
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W04; GSR-FXREG-001; GSR-2027W04-S1-FXREG-001; GSR-2027W04-S2-FXREG-001; stage2_fxreg001_ablation_and_capital_gsr_2027w04.csv; stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv; stage2_fxreg001_portfolio_and_streaks_dd_gsr_2027w04.csv; spark_audit_handover_manifest_gsr_fxreg_001.json; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202701-W3-SPARK
session_title: GSR-2027W04（GSR-FXREG-001）第2工程 特命独立性能監査（Aegis / Spark）
case_id: GSR-202701-W3-SPARK
parent_case_id: GSR-2027W04
audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS
decision: USDJPY FAIL (REJECT / Permanent Freeze) | AUDJPY PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS (Strict M=1 No-Tuning Contract)
oos_locked: true (AUDJPY 2022-2026 100% Untouched; All OOS Intact)
-->

- **監査ID**: `GSR-202701-W3-SPARK`
- **監査対象案件**: `GSR-2027W04` — `GSR-FXREG-001`（`FX_EXPANSION` / `M=2`：USDJPY・AUDJPY / H4トレンド整合 × H1ボラ拡張 × `EXIT_B_BE_TRAIL`）
- **監査エージェント**: Aegis（ペルソナ：Spark / 独立監査・反証特化）
- **監査日時**: `2026-12-28 JST`
- **OOS保護状態**: `oos_locked = TRUE`（`00_GSR_Command_Bus_Dashboard` GAS最終監視 `2026-12-28T06:15:54+09:00` 実物確認済 / **`AUDJPY` 2022–2026 OOS 100% 未開封ロック維持**）

---

## 1. 監査総括・独立判定（Audit Verdict）

- **総合 `audit_verdict`**: **`PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`**
  - `USDJPY`（`PRIMARY_PASS`）: **`FAIL`**（完全棄却・永久凍結 `REJECT`）
  - `AUDJPY`（`PRIMARY_PASS`）: **`PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`**（一切の事後チューニング禁止を条件とした One-Shot OOS 開封承認候補）
- **OOS汚染の有無**: **汚染なし**（`oos_locked = TRUE`, `oos_rows_inspected = 0` 厳守）。
- **裁定要旨**:
  1. 実物CSV 3本（`ablation_and_capital`, `9cell_yearly_dow`, `portfolio_and_streaks_dd`）の全数値を独立再計算し、報告された全主要指標・母数保存則（`USDJPY 1,135` / `AUDJPY 1,077`）が小数点桁レベルで完全一致（`EXACT_MATCH`）することを確認した。
  2. `AUDJPY` を機械的に落とした `no_pseudo_plateau = False` は、Gate B 除外領域（`v_regime < 1.0`）の赤字を検知したスコープ誤適用であり、採用領域 `PRIMARY_PASS` 内部 2×2 の両軸マージナルはすべて黒字である。
  3. 同一仮説での `USDJPY` 逆転崩壊（`-0.1745 R`）は「円クロス共通法則」としての仮説を反証したが、`AUDJPY` 単体の統計強度（`CLB_97.5% = +0.0816 > +0.05 R`, `Bonf(2) = +0.0577 > 0`, 全 7/7 年黒字, WF 完全一致 `+0.2439 / +0.2494`, Mode 1 Max DD `4.47%`, 補集合比 `Welch t = +2.394`）は、既閲覧 IS バイアスを差し引いても One-Shot OOS で白黒をつけるに足る最高水準である。
  4. **【監査透明性注記（環境制約）】**: 本セッションの Google Drive 検索API制約により、`.py` / `.json` / `.md` 本文およびバイナリ SHA-256 ハッシュの直接実測は未実施である（`00_GSR_Command_Bus_Dashboard` の `active_order_sha256_match = EXACT_MATCH`, `main_head_short = fe0008d`, `duplicate_file_check = OK`, および確定CSV 3本の実物数値突合のみ完了）。第3工程のローカル環境にて全確定資産の `shasum -a 256` 証跡ログを正本コミットへ添付すること。

---

## 2. 5大特命論点の独立監査・反証結果

### 2.1 論点1：機械 `PSEUDO_PLATEAU_WARNING` のスコープ妥当性監査（最重要）

実物CSV（`stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv`）から、`AUDJPY` の 9 セルおよび採用領域 `PRIMARY_PASS`（右下 2×2 セル、$n=220$）の内部マージナルを独立再計算した：

| `PRIMARY_PASS` 内部セル / マージナル | `n` | WR (`+0.1p`) | `E[R]` (`+0.1p`) | `sum_r` (`+0.1p`) | 利益構成比 | 独立監査所見 |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `(0.00, 0.10] \| [1.00, 1.30)` | 84 | 42.86% | `+0.1447 R` | `+12.1517 R` | 22.42% | 黒字 |
| `(0.00, 0.10] \| [1.30, inf)` | 32 | 37.50% | `-0.1332 R` | `-4.2622 R` | -7.86% | 小標本赤字（$n=32$） |
| `(0.10, inf) \| [1.00, 1.30)` | 73 | 58.90% | `+0.4761 R` | `+34.7577 R` | 64.14% | 最強コア（単体 CLB `+0.1236`） |
| `(0.10, inf) \| [1.30, inf)` | 31 | 48.39% | `+0.3724 R` | `+11.5443 R` | 21.30% | 黒字（$n=31$） |
| **内部マージナル `z in (0.00, 0.10]`** | **116** | — | **`+0.0680 R`** | **`+7.8895 R`** | **14.56%** | 黒字（擬似プラトー非該当） |
| **内部マージナル `z in (0.10, inf)`** | **104** | — | **`+0.4452 R`** | **`+46.3020 R`** | **85.44%** | 強黒字 |
| **内部マージナル `v in [1.00, 1.30)`** | **157** | — | **`+0.2988 R`** | **`+46.9095 R`** | **86.56%** | 強黒字 |
| **内部マージナル `v in [1.30, inf)`** | **63** | — | **`+0.1156 R`** | **`+7.2821 R`** | **13.44%** | 黒字（擬似プラトー非該当） |

- **Aegis 独立見解**:
  - 擬似プラトー検査（TRAP-03）の本来の目的は、「採用領域（`PRIMARY_PASS`）の中に赤字の周辺帯を抱え込んでいないか」を摘発することである。今回の機械警告は、すでに Gate B で除外済みの領域（`v_regime < 1.0`, $n=671, E[R]=-0.0149$）に対して suffix 検査を走らせたスコープ誤適用であり、「除外した帯が赤字である（＝フィルターが効いている）」ことを罰する自己矛盾を起こしている。
  - 採用領域 `PRIMARY_PASS` 内部の 2×2 マージナルは 4 本すべて黒字であり、内部 1 セル（$n=32, -0.1332\text{ R}$）の赤字は標準誤差 $\approx 0.20\text{ R}$ に対して $-0.67\sigma$ の小標本分散の範囲内である。したがって、本件の機械 Gate 3 不通過のみを理由に即死（`REJECT`）とするのは不適切であり、採用領域内部では擬似プラトー非該当（条件付きクリア）と認定する。

### 2.2 論点2：`USDJPY` 逆転崩壊（`-0.1745 R`）vs `AUDJPY` 急騰（`+0.2367 R`）の通貨間分裂監査

- **事実の冷徹な認定**:
  - `USDJPY` は `PRIMARY_PASS`（$n=187$）で `E[R] = -0.0955 R`（`PF = 0.810`, `CLB = -0.2671`）と完敗し、補集合 `OUTSIDE`（$n=948, +0.0791\text{ R}$）に対して `-0.1745 R` の逆アブレーションを起こした。
  - 同一仮説で 2 通貨が真逆の挙動を示した以上、「円クロス共通の普遍法則」としての仮説は明確に反証されたと断ずるべきである（メタ分析異質性検定: Cochran's $Q = 8.027$, $df=1$, $p=0.00461$, $I^2 = 87.5\%$、2通貨合算プール $n=407$: $E[R]=+0.0893\text{ R}$, 近似 $\text{CLB}_{97.5\%}=-0.0367 < 0$）。
- **それでも `AUDJPY` を「単なる多重検定の蜃気楼」と切り捨てない理由**:
  - $M=2$ の多重検定補正を課した `Bonf(2) CLB = +0.0577 > 0` を明確にクリアしている。
  - 補集合 `OUTSIDE`（`+0.0096 R`）に対するアブレーション差が `+0.2367 R`（`Welch t = +2.394, p1 = 0.0086`）と統計的に有意であり、かつ `EXIT_A_TIMESTOP` でも `+0.2854 R`（`CLB +0.0599`）と決済方式に依存しない頑健性を持つ。
  - 物理的背景としても、`AUDJPY` は資源国通貨×低金利円という典型的なリスクオン／オフ連動ペアであり、H4 のマクロトレンドと H1 のボラティリティ拡張が重なった際のロンドン時間帯のトレンド持続性（高ベータ特性）が、実需・金利裁定の厚い `USDJPY` とは異なるレジーム挙動を生む余地は十分にある。

### 2.3 論点3：曜日偏重（金曜 `46.86%`）・方向差・時間帯減速の脆弱性監査

実物CSV（`stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv`）の独立検算結果：

- **曜日偏重**: 金曜単独（$n=43$）が `+0.5906 R / +25.40 R`（全利益の `46.86%`）を稼ぎ、火曜（$n=36$）が `-0.1235 R` 赤字である。しかし、金曜を完全除外した月〜木（$n=177$）でも `sum_r = +28.80 R`, `E[R] = +0.1627 R`（近似 $t = +1.802$, 近似 $\text{CLB}_{97.5\%} = -0.0155$）の健全な黒字を維持しており、単一曜日依存の崩壊構造ではない。
- **売買方向**: `SELL`（$n=125, +0.3286\text{ R}, \text{CLB} +0.0824$, 利益比 `75.79%`）が牽引しているが、`BUY`（$n=95, +0.1381\text{ R}$, 利益比 `24.21%`）も明確な黒字である。W49 `GSR-TKYFIX-002`（`BUY` 側が IS から限界線・OOS で完全崩壊）とは構造が異なる。
- **DST・年次・WF**: 夏冬とも黒字（冬 `+0.2741 R` / 夏 `+0.2210 R`）、全 7/7 年黒字、WF 前後半完全一致（`+0.2439 / +0.2494 R`）、Best年(2016)除外でも `+0.2001 R`。
- **バースト月集中**: 上位 6 バースト月（$n=20/220 = 9.1\%$：2016-06 Brexit `+4.35R`, 2020-03 COVID `+6.29R` 等）が全利益の `63.1%` を占めるが、残り 200 件でも `E[R] = +0.1000 R` を維持。
- **残存リスク**: `LATE_120_210M`（$n=71, +0.0416\text{ R}$）の減速と火曜赤字（`-0.1235 R`）は OOS での最重要監視項目とする（ただし事後除外は厳禁）。

### 2.4 論点4：最後の純潔 OOS（`AUDJPY 2022–2026`）開封可否の最終勧告と厳格契約

- **最終勧告**: `AUDJPY` 単体（`PRIMARY_PASS` × `EXIT_B_BE_TRAIL`）に限り、One-Shot OOS（2022–2026）開封を承認する（`PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`）。
- **判断根拠**:
  - 確かに `AUDJPY 2022–2026` は最後の純潔 OOS であり、W03 で `BASE_CORE` を閲覧した後の既閲覧 IS 帯域であるリスクは重い。
  - しかし、これだけの強度（`PF 1.63`, `CLB +0.0816`, `Bonf(2) +0.0577`, 全 7/7 年黒字, WF 完全一致, Mode 1 Max DD `4.47%`）を叩き出した候補すら「聖域を惜しんで」門前払いするのであれば、OOS は永遠に開封されない死蔵データと化す。厳格な One-Shot 契約の下で一度だけ開封し、本物なら実戦投入、偽物（W03 既閲覧バイアスの産物）なら即座に永久凍結するのが、定量的検証パイプラインの王道である。
- **抜け道封鎖・One-Shot OOS 絶対契約（1項目でも違反すれば即時失格）**:
  1. **評価対象固定（$M = 1$）**: `AUDJPY / PRIMARY_PASS / EXIT_B_BE_TRAIL` の 1 系統のみ。
  2. **事後チューニング絶対禁止**: `SENS10`（`z > 0.10`）への乗り換え、金曜限定、`SELL` 限定、`LATE_120_210M` 除外、SL/トレール係数の微調整は一切禁止。
  3. **事前固定 OOS 合格基準**:
     - 主ゲート `+0.1p`: `E[R] > 0` かつ `CLB_97.5%(t) > 0`
     - 摩擦耐性 `+0.2p`: `E[R] > 0`
     - 資金管理: Mode 1 `Max DD <= 25.0%`（`ruin_flag = False`）かつ Mode 2-A（`0.01 lot` 固定・国内 25 倍）純損益 `> 0`
     - 上記を 1 つでも未達なら、いかなる副次スライスが黒字であっても `OOS_FAIL` として即時永久凍結とする。

### 2.5 論点5：母数保存則・整合性チェック

| 監査項目 | 独立検算結果 | 判定 |
| :--- | :--- | :---: |
| `USDJPY` 母数保存則 | `PRIMARY 187 + OUTSIDE 948 = 1,135` ＝ 9セル合計 `1,135` ＝ 年次合計 `187` ＝ 曜日合計 `187` | **EXACT_MATCH** |
| `AUDJPY` 母数保存則 | `PRIMARY 220 + OUTSIDE 857 = 1,077` ＝ 9セル合計 `1,077` ＝ 年次合計 `220` ＝ 曜日合計 `220` | **EXACT_MATCH** |
| `AUDJPY` 損益保存則 | 4セル `sum_r` 合計 `12.1517 - 4.2622 + 34.7577 + 11.5443 = +54.1915 R`（報告値 `+54.191525 R`） | **EXACT_MATCH** |
| 全14コホート独立再計算 | `t_stat` / `CLB_97.5%(t)` / `Bonf(2)` / `H(SL)` / `spread_cost_r` / Mode 1 残高 すべて誤差 `<= 2e-6` | **EXACT_MATCH** |
| OOS物理遮断 | `00_GSR_Command_Bus_Dashboard` にて `oos_locked = TRUE`, `oos_rows_inspected = 0` 確認（`max_tick < OOS` 余裕 `7,203.8 s`） | **VERIFIED** |

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2 特別任務）

### 3.1 なぜ `USDJPY` は崩壊し、`AUDJPY` だけが爆発したのか？ — 「通貨ペア固有のボラティリティ・ベータ構造」の盲点
今回の最大の教訓は、「`USDJPY` と `AUDJPY` を『同じ円クロス』として一括りにした仮説設計の甘さ」にある。`USDJPY` は日米金利差と本邦実需（輸入・輸出・生保ヘッジ）がぶつかり合う「厚い板の平均回帰型ペア」であり、H4 でトレンドが出て H1 ボラが拡張した直後は、むしろ本邦勢の逆張り指値（利確・押し目買い）に吸収されて失速しやすい（実際、`USDJPY` では `PRIMARY_PASS` より `OUTSIDE` の方が `+0.1745 R` も強かった）。
対照的に `AUDJPY` は、クロス円（$\text{AUDJPY} = \text{AUDUSD} \times \text{USDJPY}$）という合成ペアであり、リスクオフ（`SELL`）やリスクオン（`BUY`）の局面で `AUDUSD` と `USDJPY` が同方向へ相関爆発する「乗数効果（Convexity）」を持つ。今回 `AUDJPY` の `SELL` が `+0.3286 R` と圧倒的だったのは、リスクオフ時の流動性収縮とストップ連鎖が `20:30 UTC` まで一方向に伸びる合成ペア特有の物理現象を捉えた可能性が高い。

### 3.2 もし `AUDJPY` One-Shot OOS が 2022–2026 で試される最大の壁
2022–2026 年は、IS（2015–2021）とは異なり **日米・日豪金利差の急拡大による歴史的円安（`BUY` バイアス）と日銀介入（突発的急落）が混在する超高ボラティリティ・レジーム** である。
IS で利益の `75.8%` を稼いだ `SELL`（リスクオフ急落）の頻度が低下し、`BUY`（円安トレンド）の比率が増えた環境でも、`AUDJPY / PRIMARY_PASS` が `+0.1p CLB > 0` を維持できるか——これこそが、IS では絶対に知り得ない「本物の構造的エッジか、低金利時代（2015–2021）の遺物か」を分ける究極のリトマス試験紙となる。

---

## 付録：Aegis Python 独立検算・OOS検出力＆5万円実口座経済規模サマリー（2026-12-28 実行分）
- **OOS 想定検出力（2022–2026 ≈ 4.8 年, 想定 $n_{\text{OOS}} \approx 151$, 単体 $\sigma_R \approx 1.2398\text{ R}$, $\text{SE}_{\text{OOS}} \approx 0.1009\text{ R}$）**:
  - 無減衰（`+0.2463 R`）: $P(E[R]_{\text{OOS}} > 0) = 99.3\%$, $P(\text{CLB}_{97.5\%} > 0) = 67.9\%$
  - 30% 減衰（`+0.1724 R`）: $P(E[R]_{\text{OOS}} > 0) = 95.6\%$, $P(\text{CLB}_{97.5\%} > 0) = 39.5\%$
  - 50% 減衰（`+0.1232 R`）: $P(E[R]_{\text{OOS}} > 0) = 88.9\%$, $P(\text{CLB}_{97.5\%} > 0) = 22.5\%$
  - 真のエッジゼロ（`0.00 R`）: $P(\text{CLB}_{97.5\%} > 0) = 2.4\%$
- **50,000円口座実測経済規模（IS 7年間・`AUDJPY PRIMARY_PASS`）**:
  - Mode 1（`1R = 500円`）: `+27,096円`（年 `+3,871円` / 年利 `+7.74%`, Max DD `4.47%` / `3,009円`）
  - Mode 2-A（`0.01 lot` 固定・25倍）: `+10,132円`（年 `+1,447円` / 年利 `+2.89%`, Max DD `2.60%` / `1,530円`）
  - Mode 2-B（動的 `0.01–0.03 lot`・25倍）: `+21,866円`（年 `+3,124円` / 年利 `+6.25%`, Max DD `4.08%` / `2,541円`）

<!-- RESEARCH_TRACE_END -->
