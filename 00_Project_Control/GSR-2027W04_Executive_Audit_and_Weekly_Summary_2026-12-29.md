# GSR-2027W04 週次統合総括書（`GSR-FXREG-001` 分離裁定：`USDJPY` 永久凍結・円クロス共通法則反証 / `AUDJPY` 条件付き IS 合格 ＆ 次週 `W05` 厳格 `M=1` One-Shot OOS 進行承認）

🏷️ [TRACE: GSR-202612-W5-TUE | 分離最終裁定（USDJPY 永久凍結 / AUDJPY 条件付きIS合格・次週W05厳格M=1 One-Shot OOS進行承認・W04内OOS完全ロック維持） | GSR-2027W04 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W04; GSR-FXREG-001; GSR-2027W04-S1-FXREG-001; GSR-2027W04-S2-FXREG-001; GSR-202701-W3-SPARK; POLICY_A_APPROVED_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; GSR-2027W04_SHA256_MANIFEST.json
record_id: GSR-202612-W5-TUE
session_title: GSR-2027W04 週次統合総括書（2026-12-29）
case_id: GSR-202612-W5-TUE
parent_case_id: GSR-2027W04
decision: SPLIT_RULING (USDJPY Permanently Frozen / AUDJPY Conditional Pass Candidate -> Next Week GSR-2027W05 STRICT M=1 One-Shot OOS 2022-2026 under Owner Policy A)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched in W04)
-->

- **作成日**: `2026-12-29 JST`
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **オーナー承認方針**: **`POLICY_A_APPROVED_2026-12-29_JST`**（W04 は `oos_locked=True` のままクローズし、次週 `GSR-2027W05` にて `AUDJPY / PRIMARY_PASS / EXIT_B_BE_TRAIL` 単独 `M=1` の厳格 One-Shot OOS 2022–2026 を実施）
- **ローカルGit正本（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w04-stage3-close`［`9c1456f` で `gsr/2027w04-fxreg-001@2741a50` を無衝突統合］・`main fe0008d` 非改変・未 Push）
- **基盤・監査連携**: 凍結済み `gsr_audit_core v1.0.0` ＋ IS専用 `float64` Parquet 42本（`562,788,410` 行・v1.3 SHA-256 `de7655d2...72e09f7`）＋ Aegis 独立監査 **`GSR-202701-W3-SPARK`（`audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`）**
- **OOS 保護**: **`oos_locked = True` / `oos_rows_inspected = 0`**（W04 第3工程内での OOS 接触ゼロ。**`AUDJPY` 2022–2026 100% 未開封 OOS** 完全無傷維持）

---

## 1. `GSR-2027W04` 全工程の実行・検証総括（IS 2015–2021 限定）

`GSR-2027W04` は、W03（`GSR-FXSES-001`）で実証された「SL 下限ガードによる実スプレッド税圧縮」と「円クロス順張り優位 vs `EURUSD` 逆選択」の物理的知見から導出した新規独立仮説 **`GSR-FXREG-001`（円クロス2通貨 `USDJPY / AUDJPY` 集中・`CONTINUATION` × `EXIT_B_BE_TRAIL` 固定・多重検定 `M = 2`・H4 トレンド整合 `Z_trend > 0.0` × H1 ボラ拡張 `V_regime >= 1.0` の2因果ゲート）** を事前登録・検証した。第1工程（Pure Label-Free 構造プロファイリング）・第2工程（フルティック厳密 Bid/Ask 評価＆W03 パリティ＆2通貨5万円25倍ポートフォリオ）・Aegis（Spark）独立監査（`GSR-202701-W3-SPARK`）を完遂し、全 **75 / 75** 単体・回帰テスト PASS（Warning 0）および全 **18 / 18** 契約資産ローカル SHA-256 実測完全一致を達成した。

### 1.1 第1工程（Pure Label-Free 構造プロファイリング・コミット `8132c51`）要約
- **母数保存則・Label-Free 純度 100% 検証済**: `USDJPY / AUDJPY` 2通貨限定（`EURUSD` は設計上 0 件除外）、禁止ラベル列 `[]`、`oos_rows_inspected = 0`。各通貨平日 `1,825` セッション保存則 100% 成立（`ALL_ACCEPTED = 2,224`［`USDJPY 1,140`, `AUDJPY 1,084`］、`BASE_CORE = 2,212`［`1,135 + 1,077`］、`PRIMARY_PASS = 407`［`USDJPY 187`, `AUDJPY 220`］、`SENS10_PASS = 213`［`USDJPY 109`, `AUDJPY 104`］）。
- **Gate B による低ボラ `FLOOR_15P` ノイズ日排除**: Base CORE で `FLOOR_15P` 張り付きだった比率（`USDJPY 73.7%`, `AUDJPY 54.7%`）が、`PRIMARY_PASS` では **`USDJPY 40.6%`（`ATR14_H1` 支配 `59.4%`）**、**`AUDJPY 30.5%`（`ATR14_H1` 支配 `67.7%`）** へ構造シフトし、スプレッド税中央値も `USDJPY 1.63%`・`AUDJPY 3.39%` へ一段圧縮された。
- **ResourceGuard**: `8.546 s`、ピーク合算 RSS `4.3667 GiB`、最小空き RAM `47.6541 GiB`、`breached=False`。

### 1.2 第2工程（フルティック厳密 Bid/Ask `M=2` 強化ハードル ＆ W03 パリティ・コミット `2741a50`）要約
全 `2,224` 機会 × 2 出口 = **`4,448`** 厳密ティック Bid/Ask 走査（`359,393,894` IS ティック、`7.694 s`, ピーク合算 RSS `3.8660 GiB`, 最小空き RAM `51.0356 GiB`, 欠損参入 `0`, `oos_rows_inspected = 0`, `breached=False`）を実行した。

- **W03 フルティック実行エンジン再現パリティ（`BASE_CORE × EXIT_B × +0.1p`）**: **PASS**
  - `USDJPY`（`n=1,135`）: W03 `+0.050306` vs W04 `+0.050306`（差 `3.47e-07 <= 1e-5`）
  - `AUDJPY`（`n=1,077`）: W03 `+0.057952` vs W04 `+0.057952`（差 `4.67e-07 <= 1e-5`）

| 通貨 | `n` | WR (`+0.1p`) | PF | `+0.1p E[R]` | `+0.2p E[R]` | `CLB_97.5%(t)` (`>+0.05R`) | `Bonf(2)` (`>0`) | `Boot CI` (`>0`) | 黒字年 | WF 前半 / 後半 | 最良年除外 | 火〜金 `Tue–Fri` | Mode1 残高 / DD% | Mode2-A 残高 / DD% | 補集合 `delta_er` (`Welch t / p1`) | 最終裁定 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|:---:|---|---:|---:|---|---|---|---:|
| `USDJPY` | 187 | 33.69% | 0.810 | **-0.0955** | -0.1010 | **-0.2671** | -0.2920 | -0.2590 | `3/7` | -0.1408 / -0.0278 | -0.1221 | **-0.1722** | 41,073円 / 26.48% | 48,862円 / 10.08% | `-0.1745` (`-1.689 / 0.9538`) | **REJECT（永久凍結）** |
| `AUDJPY` | 220 | 48.18% | 1.629 | **+0.2463** | +0.2408 | **+0.0816** | +0.0577 | +0.0885 | **`7/7`** | +0.2439 / +0.2494 | +0.2001 | **+0.2653** | **77,096円 / 4.47%** | **60,132円 / 2.60%** | **`+0.2367`** (`+2.394 / 0.0086`) | **条件付き合格（W05 OOS）** |

- **補助参照（読み取り専用・一次契約差替禁止）**:
  - `AUDJPY / SENS10_PASS`（`n=104`）: `+0.4452 R`（PF `2.241`, `CLB +0.1565`, `Bonf(2) +0.1141`, Mode 1 DD `2.99%` / Mode 2-A DD `1.90%`）。
  - `AUDJPY / PRIMARY_PASS / EXIT_A(参考)`（`n=220`）: `+0.2854 R`（`CLB +0.0599`, `Bonf(2) +0.0271`）— 出口構造依存でないことを確認。
  - `AUDJPY / PRIMARY_PASS / Mode 2-B`（動的マイクロ `0.01..0.03 lot` 25x）: 残高 `71,866円`（`+21,866円`, `+6.25%/年`, Max DD `4.08%` / `2,541円`, `ruin=False`）。
- **2 通貨ポートフォリオ（Spark ガード③・`PRIMARY_PASS` `n=407`）**:
  - `1R=500円`: `68,169円 / DD 13.69%`、`0.01 lot固定 25x`: `58,994円 / DD 5.87%`（最小証拠金維持率 `602.4%`）、`動的マイクロ 25x`: `64,649円 / DD 11.80%`（最小証拠金維持率 `235.1%`）。重畳日 `77` 日、同日同時 SL `15` 日、日次 R 相関 `+0.339`（`p=0.003`）。ただし `USDJPY` 永久凍結に伴い W05 以降は `AUDJPY` 単独運用へ移行する。

### 1.3 Aegis（Spark）独立監査 `GSR-202701-W3-SPARK` の核心所見
1. **円クロス共通法則の統計的反証**: `USDJPY (-0.0955 R)` vs `AUDJPY (+0.2463 R)` の異質性検定で **`Cochran Q = 8.027`（`df=1, p=0.00461, I^2 = 87.5%`）** を算出し、2通貨プール（`n=407, +0.0893 R`, 近似 `CLB -0.0367 < 0`）の不合格を確認。`USDJPY` 系統の永久凍結を支持。
2. **Gate 3 `PSEUDO_PLATEAU_WARNING` の適用範囲修正**: Stage 2 の機械警告はエントリー除外領域 `v_regime < 1.0`（`n=671, -0.0149 R`）を含めた 9 セル判定に起因すると特定。実際のエントリー領域である内部 2×2 グリッド（`n=220`）では全 4 周辺がすべて正（`z∈(0.00,0.10] +0.0680 [n=116]`, `z>0.10 +0.4452 [n=104]`, `v∈[1.00,1.30) +0.2988 [n=157]`, `v>=1.30 +0.1156 [n=63]`）であり、赤字セル `(0.00,0.10]|[1.30,inf)`（`n=32, -0.1332 R`）も `-0.67σ` の標本揺らぎの範囲内と確認。
3. **構造的留意点の完全透明化（W05 読み取り専用監視項目）**:
   - 金曜日（`n=43`）が総利益 `+54.19 R` の `46.86%`（`+25.40 R`）を占める（ただし月〜木 `n=177` でも `+0.1627 R` と堅調黒字）。
   - SELL（`n=125`, `+0.3286 R`, シェア `75.79%`）優位だが BUY（`n=95`, `+0.1381 R`, シェア `24.21%`）も黒字。冬時間 `+0.2741 R` / 夏時間 `+0.2210 R`。
   - 上位 6 バースト月が総利益の `63.1%` を占める（残余 200 件でも `+0.1000 R` 黒字維持）。
4. **W05 OOS 検出力試算**: 2022–2026（約 `4.8` 年・想定 `n_OOS ≈ 151`, `σ_R ≈ 1.2398`, `SE ≈ 0.1009`）での `P(E>0) / P(CLB>0)` は、劣化ゼロ `99.3% / 67.9%`、30% 劣化 `95.6% / 39.5%`、50% 劣化 `88.9% / 22.5%`、帰無仮説偽陽性 `2.4%`。

---

## 2. ローカル SHA-256 監査（Spark 透明性要件 100% 充足）＆ 回帰テスト

Aegis 監査 `GSR-202701-W3-SPARK` の透明性注記（Drive API 制約による `.py` / `.json` / `.md` バイナリ SHA-256 未実測）に対し、M1 Pro ローカル実機にて `gsr_audit_core.integrity.compute_sha256` により全件実測・Fail-Closed 照合し、[GSR-2027W04_SHA256_MANIFEST.txt](GSR-2027W04_SHA256_MANIFEST.txt) / [GSR-2027W04_SHA256_MANIFEST.json](GSR-2027W04_SHA256_MANIFEST.json) に固定した：

- 契約必須正本 **15 / 15 件**: **100% `EXACT_MATCH`**
- ローカル SSD 専用機会台帳・全行トレード明細 **3 / 3 件**: **100% `EXACT_MATCH`**（ハッシュ記録のみ、Git/Drive 厳格除外）
- 凍結コア `gsr_audit_core/*`（7ファイル）＋ `tools/build_is_parquet_cache.py`: **`main fe0008d` 比 0バイト非改変・全件記録済**
- 単体・回帰テスト: **`75 / 75 ALL PASS`**（`unittest` `64/64` in `4.006s` + Parquet ビルダー `11/11` in `3.891s`, Warning `0`）

---

## 3. 次週 `GSR-2027W05` 移行方針（`AUDJPY` 単独 `M=1` 厳格 One-Shot OOS 契約）

- **フライング開封絶対禁止**: 本週（W04）は `oos_locked=True` / `oos_rows_inspected=0` のままクローズする。`AUDJPY 2022–2026` OOS の初回開封は、W04 の `origin/main` マージ完了後に発令される次週 `GSR-2027W05` 専用オーダーでのみ許可される。
- **不変評価系列（`M = 1` 固定・一切のチューニング禁止）**: `AUDJPY / PRIMARY_PASS / CONTINUATION / EXIT_B_BE_TRAIL` の単一系列のみ。特徴量・SL・フルティック厳密 Bid/Ask 実行ロジックは W04 凍結コードと 100% 同一（2021-12 M1 バーは 2022-01 因果ウォームアップ専用とし、2021年トレードは OOS 集計から厳格除外）。
- **全件必須 OOS 合格基準（Fail-Closed）**:
  1. `+0.1p`: `E[R] > 0.0` かつ `Newey-West HAC CLB_97.5%(t) > 0.0`
  2. `+0.2p`: `E[R] > 0.0`
  3. 5万円国内25倍公式資金（`gsr_audit_core v1.0.0` `OFFICIAL_AUDIT`）: Mode 1 (`1R=500円`) `Max DD <= 25.0%`（`ruin=False`）かつ Mode 2-A (`0.01 lot固定 25x`) 純利益 `> 0 円`（`ruin=False`, `Max DD <= 25.0%`）
  4. いずれか 1 項目でも未達の場合は即座に `OOS_FAIL`・`AUDJPY` 永久凍結とし、`AUDJPY 2022–2026` ロンドンブレイク窓を `VIEWED_EVAL` として永久ロックする。
- **保留インフラ案件**: Knowledge Compiler Phase 1 MVP（`GSR-INFRA-2027W04-KC01`, ブランチ `gsr/infra-knowledge-compiler-mvp`）は、W04 クローズ後〜W05 OOS の間に実行するか W05 決着後に実行するかのオーナー判断待ちとして正式保留中。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「機械的ゲートが落ちたのに、なぜ `AUDJPY` を救済ではなく正当な『適用範囲修正』として通したのか？」**:
  - W02/W03 の教訓どおり、基準を事後緩めて合格を作る行為（Goodhart の法則）は絶対悪である。今回 `AUDJPY` に `PASS_CANDIDATE` を与えた決定的根拠は「基準を緩めた」のではなく、**「エントリーしない除外領域（`v_regime < 1.0`）が赤字（`-0.0149 R`）であること自体が、Gate B がノイズを正しく弾いている証明であるにもかかわらず、その除外領域を Plateau 評価に含めて赤字警告を出していた計算スコープの定義ミスを Aegis 独立監査が発見した」** 点にある。実際の参入領域 2×2 の全 4 周辺が黒字であり、さらに強化ハードル（`CLB > +0.05R`, `Bonf(2) > 0`, 全7年黒字, 火〜金黒字, Mode 1 DD `4.47%`）を 1 ミリも緩めずに突破している点が、過去のノイズ救済とは根本的に異なる。
- **ちゃぶ台返し②：「100% 未開封だった最後の虎の子 `AUDJPY 2022–2026` を今ここで切る合理性」**:
  - `AUDJPY 2022–2026` は W46 以降の長期探索を通じて一度も開封せず温存してきた最重要 OOS 資産である。もし IS で中途半端な候補に費やせば二度と取り返せないが、W04 の `AUDJPY / PRIMARY_PASS / EXIT_B` は (1) コスト税 `4.15% R` 圧縮済、(2) 全7年・両半期・全曜日（月曜依存わずか `10.4%`）・両方向（BUY/SELL）・冬夏時間すべてで整合、(3) 補集合比 `+0.2367 R`（片側 `p = 0.0086`）の明確な構造分離、(4) 5万円25倍で DD `2.60%〜4.47%` という実戦水準の全てを満たした初の候補である。一発勝負（`M=1`）で白黒をつけるのに、これ以上正当な盤面は存在しない。

<!-- RESEARCH_TRACE_END -->
