# GSR-2027W12 Stage 1 — GSR-EQIDX-002 Pure Label-Free 構造プロファイリング報告書

- **Order ID**: `GSR-2027W12-S1-EQIDX-002` | **Candidate**: `GSR-EQIDX-002` | **Week**: `GSR-2027W12`
- **Strategy Track**: `PHASE3_STEP3B_EQUITY_INDEX_CFD_ROUND2_FINAL_GRADUATION_GATE`（株価指数 CFD Round 2 最終決戦ゲート）
- **Generated At (JST)**: `2027-01-01T17:06:12+09:00`
- **Absolute Guardrails**: `oos_locked=True` | `oos_outcomes_locked=True` | `oos_rows_inspected=0` | `external_network_calls=0` | `forbidden_23_columns_found=0`（Pure Label-Free 100% 物理強制）

---

## 1. Label-Free 自己反証ゲート（自問 A〜C：KC01 26 戦略・15 敗因との構造差異）

- **自問 A（過去の敗因再発回避）**: W11 `GSR-EQIDX-001` の確定敗因 `FAIL-EQIDX-SHORT-SWING-CFD-FRICTION-AND-DRIFT-DOMINANCE` は「4〜5 営業日の短期スイング回転により、毎回往復スプレッド＋スリップ（-0.025R）と +200bp/yr ファンディング（-0.015〜-0.020R）を支払い続け、さらにザラ場ノイズで SL を踏まされて無条件エクイティドリフトに対する統計的超過アルファを出せなかった」点にある。本 `GSR-EQIDX-002` では、**Track A** が「ザラ場露出ゼロの 1 夜間オーバーナイト・リスクプレミアム特化（Close[d]→Open[d+1]）」へ純化し、**Track B** が「保有期間を 4〜5 日から **20 営業日**へ 4〜5 倍長期化して回転率と往復摩擦税を極小化（対 SL 比率 1% 前後）する低回転・低ボラトレンド追随」へ構造転換することで、W11 の短期スイング死角を真っ向から分離検証する。
- **自問 B（ゼロベース事前コスト・口座適合性リスク）**: Track A はザラ場リスクと長期金利を排除する一方、**1 夜間ボラティリティ（`atr_ovn_20_d`）が日次 ATR より小さいため、1 夜間あたりの CFD 往復スプレッド税が相対的に重くなる**構造的弱点を持つ。逆に Track B は往復摩擦税を極小化する一方、**28 暦日の累積ファンディング税（特に米国 2Y 金利上昇期）と拡大 SL（`2.0*ATR14`）に伴う 1R 円リスクの増大**が弱点となる。これらを Stage 2 結果を見る前に本 Stage 1 で定量監査し、現実的実行可能性を透明化する。
- **自問 C（Phase 3 Step 3-B 最終決戦ゲート）**: 本候補が Stage 2 で M=2 `0/2` 不通過となった場合、オーナー承認の順次計画に従い株価指数 CFD（US500/JP225）を OOS 100% 未開封のまま正式卒業し、即座に Phase 3 Step 3-C 暗号資産 `BTCUSD`（保有済 Dukascopy 生データ）へ移行する。

---

## 2. 100% 母集団保存則フロー & タイムゾーン因果ラグ実測

### 2.1 Track A（Close[d] 参入 ➔ Open[d+1] 決済）母集団保存則

| Symbol | Total IS (2015–2021) | Excl: Horizon Outside IS | Excl: Warmup NaN | Excl: Macro Missing/Stale | Excl: USDJPY Missing/Stale | Eligible (Uncond) | Checksum |
|---|---:|---:|---:|---:|---:|---:|---|
| `US500` | 1763 | 1 | 0 | 0 | 0 | **1762** | `EXACT` |
| `JP225` | 1710 | 1 | 0 | 1 | 0 | **1708** | `EXACT` |

### 2.2 Track B（Open[d+1] 参入 ➔ Close[d+20] 決済）母集団保存則

| Symbol | Total IS (2015–2021) | Excl: 20d Horizon Outside IS | Excl: Warmup NaN | Excl: Macro Missing/Stale | Excl: USDJPY Missing/Stale | Eligible (Uncond 20d) | Checksum |
|---|---:|---:|---:|---:|---:|---:|---|
| `US500` | 1763 | 20 | 0 | 0 | 0 | **1743** | `EXACT` |
| `JP225` | 1710 | 20 | 0 | 1 | 0 | **1689** | `EXACT` |

### 2.3 厳格タイムゾーン因果ラグ実測（Zero Same-Day VIX Lookahead & Zero bfill）

| Symbol | Track A VIX Lag (min / p50 / max h) | Track B VIX Lag (min / p50 / max h) | Track A USDJPY Lag (min / p50 / max min) | Track B USDJPY Lag (min / p50 / max min) |
|---|---|---|---|---|
| `US500` | 22.0 / 22.0 / 95.0 h | 15.5 / 15.5 / 88.5 h | 1.0 / 1.0 / 1.0 m | 1.0 / 1.0 / 58.0 m |
| `JP225` | 8.0 / 8.0 / 80.0 h | 2.0 / 2.0 / 74.0 h | 0.0 / 0.0 / 0.0 m | 0.0 / 0.0 / 0.0 m |

---

## 3. 発火件数・VIX / RV20 感度・年次分布・9 セル母数分布

### 3.1 公式 M=2 標本数・理論 SE（$\sigma_R = 1.25$）& 感度表

| Track & Variant | US500 n | JP225 n | Total n | Theoretical SE (`1.25/sqrt(n)`) | Notes |
|---|---:|---:|---:|---:|---|
| `Track A Official (VIX < 25)` | 1386 | 1019 | **2405** | 0.0255 | Official Primary (1-night OVN) |
| `Track A Sens (VIX < 20)` | 1210 | 882 | 2092 | 0.0273 | Tighter calm regime |
| `Track A Sens (VIX < 30)` | 1472 | 1098 | 2570 | 0.0247 | Wider calm regime |
| `Track A Uncond Eligible` | 1762 | 1708 | 3470 | 0.0212 | Stage 2 OVN vs Intraday bench |
| `Track B Official Non-Overlap (RV20 < 20%)` | 64 | 48 | **112** | 0.1181 | Official Primary (20d cooldown) |
| `Track B Official All-Signal (pre-cooldown)` | 963 | 618 | 1581 | - | Before 20d cooldown |
| `Track B Sens Non-Overlap (RV20 < 16%)` | 61 | 41 | 102 | 0.1238 | Tighter low-vol |
| `Track B Sens Non-Overlap (RV20 < 25%)` | 64 | 51 | 115 | 0.1166 | Wider low-vol |
| `Track B Uncond 20d Eligible` | 1743 | 1689 | 3432 | - | Stage 2 Uncond 20d LONG bench |

### 3.2 年次別発火件数分布（2015–2021）

| Year | Track A US500 | Track A JP225 | Track A Total | Track B NonOv US500 | Track B NonOv JP225 | Track B NonOv Total |
|---|---:|---:|---:|---:|---:|---:|
| `2015` | 187 | 180 | 367 | 9 | 9 | 18 |
| `2016` | 203 | 61 | 264 | 10 | 3 | 13 |
| `2017` | 251 | 244 | 495 | 12 | 11 | 23 |
| `2018` | 197 | 170 | 367 | 9 | 9 | 18 |
| `2019` | 220 | 101 | 321 | 9 | 6 | 15 |
| `2020` | 98 | 92 | 190 | 5 | 4 | 9 |
| `2021` | 230 | 171 | 401 | 10 | 6 | 16 |

### 3.3 9 セル母数分布（100% 保存則確認済み）

**Track A (`dist_sma200_pct_d` × `vix_causal_a`)**:

| Cell (`dist_sma200 | VIX`) | US500 | JP225 | Total |
|---|---:|---:|---:|
| `[0, 5)|(0, 14)` | 206 | 131 | 337 |
| `[0, 5)|[14, 19)` | 288 | 163 | 451 |
| `[0, 5)|[19, 25)` | 61 | 54 | 115 |
| `[5, 10)|(0, 14)` | 407 | 180 | 587 |
| `[5, 10)|[14, 19)` | 125 | 79 | 204 |
| `[5, 10)|[19, 25)` | 53 | 30 | 83 |
| `[10, inf)|(0, 14)` | 27 | 208 | 235 |
| `[10, inf)|[14, 19)` | 109 | 88 | 197 |
| `[10, inf)|[19, 25)` | 110 | 86 | 196 |
| **SUM (Conservation)** | **1386** | **1019** | **2405** |

**Track B Non-Overlap (`ret_20d_pct_d` × `rv20_ann_pct_d`)**:

| Cell (`ret_20d | RV20`) | US500 | JP225 | Total |
|---|---:|---:|---:|
| `(0, 2.5)|(0, 10)` | 24 | 4 | 28 |
| `(0, 2.5)|[10, 15)` | 9 | 13 | 22 |
| `(0, 2.5)|[15, 20)` | 7 | 11 | 18 |
| `[2.5, 5.0)|(0, 10)` | 11 | 1 | 12 |
| `[2.5, 5.0)|[10, 15)` | 5 | 3 | 8 |
| `[2.5, 5.0)|[15, 20)` | 3 | 5 | 8 |
| `[5.0, inf)|(0, 10)` | 0 | 3 | 3 |
| `[5.0, inf)|[10, 15)` | 1 | 5 | 6 |
| `[5.0, inf)|[15, 20)` | 4 | 3 | 7 |
| **SUM (Conservation)** | **64** | **48** | **112** |

---

## 4. 国内法定 10 倍 MICRO CFD 50,000 円口座 必須経済性監査（Pure Label-Free）

### 4.1 Track A（オーバーナイト 1 夜間保有・MICRO 10x：US500=0.1x, JP225=1.0x）

| Metric | US500 (0.7 pt RT) | JP225 (12.0 pt RT) | Combined Portfolio |
|---|---|---|---|
| Weekend / Holiday Hold Share (`cal_days > 1`) | 21.43% | 22.57% | 21.91% |
| 1-Night Friction Tax (% of `planned_r_pts_a`, p50 / p95) | 3.40% / 4.52% | 5.74% / 8.05% | 4.11% / 7.73% |
| 1-Night Friction Tax (% of `atr_ovn_20_d`, p50 / p95) | 13.36% / 58.44% | 11.53% / 18.27% | 11.98% / 46.05% |
| 1-Cal-Day Funding Tax (+200bp/yr, % of 1R, p50 / p95) | 1.144% / 1.677% | 0.533% / 0.692% | 0.807% / 1.640% |
| 3-Cal-Day Weekend Funding Tax (+200bp/yr, % of 1R, p50 / p95) | 3.433% / 5.030% | 1.599% / 2.075% | 2.422% / 4.920% |
| MICRO 10x 1R Risk JPY (p50 / p95 / max) | 227 / 371 / 437 | 209 / 357 / 429 | 220 / 368 / 437 |
| MICRO 10x 1R Risk % of 50k JPY (p50 / p95) | 0.45% / 0.74% | 0.42% / 0.71% | 0.44% / 0.74% |
| 2-Index Simultaneous Peak Margin & Min MMR% | - | - | Peak Pos=2 (Dual Overlap=2024), Margin=8411 JPY, Min MMR=594.5% |

### 4.2 Track B（低回転 20 営業日トレンド追随・MICRO 10x）

| Metric | US500 (0.7 pt RT) | JP225 (12.0 pt RT) | Combined Portfolio |
|---|---|---|---|
| 20d Base Friction Tax (% of `planned_sl_pts_b`, p50 / p95) | 1.27% / 1.68% | 2.56% / 3.11% | 1.60% / 3.03% |
| 28-Cal-Day Causal Funding Tax (+200bp/yr, % of SL, p50 / p95) | 11.47% / 17.47% | 6.67% / 7.44% | 8.19% / 17.04% |
| MICRO 10x 1R Risk JPY (p50 / p95 / max) | 618 / 1060 / 1653 | 468 / 778 / 847 | 542 / 979 / 1653 |
| MICRO 10x 1R Risk % of 50k JPY (p50 / p95) | 1.24% / 2.12% | 0.94% / 1.56% | 1.08% / 1.96% |
| 2-Index Simultaneous Peak Margin & Min MMR% | - | - | Peak Pos=2 (Dual Overlap=72), Margin=8225 JPY, Min MMR=607.9% |

---

## 5. 【🧪 数理ちゃぶ台返し＆好奇心枠（v1.2）】

- **Track A の「1 夜間摩擦税 vs 大標本検定力」のせめぎ合い**: Track A は標本数 `n=2405`（理論 `SE = 0.0255`）という圧倒的検定力を持つ一方、1 夜間あたりの CFD 往復スプレッド税が JP225 で `p50=11.53%` of `atr_ovn_20_d`（US500 で `13.36%`）と毎晩確実に削られる。Stage 2 で「オーバーナイト粗プレミアムが毎晩のスプレッド＋1〜3暦日ファンディング税を上回って `Bonf(2) CLB > 0` を残せるか（かつザラ場リターンとの分離優位が実在するか）」が最大の勝負所になる。
- **Track B の「摩擦税圧縮 vs 28 暦日ファンディング税＆標本数制約」**: Track B は 20d 拡大 SL により往復摩擦税を US500 `p50=1.27%`（目標 `<= 1.5%` 達成）・JP225 `p50=2.56%`（12pt 固定摩擦のため `1.5%` 超過）・合成 `p50=1.60%` まで圧縮し、MICRO 10x 1R リスクも `p50=1.08%`（p95 `1.96%`・5万円口座適合）に収まった。一方で 28 暦日累積ファンディング税（US500 `p50=11.47%` / JP225 `6.67%` of SL）と非重複標本数 `n=112`（理論 `SE=0.1181`）の壁を無条件 20d LONG 超過アルファ（Welch `p < 0.05`）込みで突破できるかが Stage 2 の検証焦点である。
- **完全なタイムゾーン分離と OOS 無傷保全**: Track A の US500 参照 VIX は厳格に前営業日 `d-1 22:00Z`（最小ラグ `>= 22h`）へ分離済みであり、Stage 2 の結果が `0/2` であれば何の言い訳も残さず株価指数 CFD を卒業し、即座に Phase 3 Step 3-C `BTCUSD` へ全力転換できる。
