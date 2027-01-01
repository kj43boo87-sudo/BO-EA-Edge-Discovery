# GSR-2027W12 Decision Record — `GSR-EQIDX-002` Phase 3 Step 3-B Round 2 最終決戦（株価指数 CFD `US500 / JP225`・IS 2015–2021 1夜間オーバーナイト vs 20日低回転トレンド `M=2` LONG ONLY）最終裁定（`IS_FAIL_PERMANENT_FREEZE` ＆ **Phase 3 Step 3-B 株価指数 CFD 正式卒業** ➔ オーナー承認 案 B：Phase 3 Step 3-C 暗号資産 `BTCUSD` 始動）

- **Pipeline Case ID**: `GSR-2027W12`（第3工程レコードID: `GSR-202701-W8-FRI` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W12-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`PHASE3_STEP3B_EQUITY_INDEX_CFD_ROUND2_FINAL_GRADUATION_GATE`)**: **`GSR-EQIDX-002`**（W11 凍結済み株価指数 IS 専用日次 OHLC Parquet［`US500 ^GSPC` & `JP225 ^N225`, 2014 ウォームアップ＋2015–2021 IS・`oos_rows_inspected=0`・`external_network_calls=0`］＋ W08 凍結済み一次公式 `US2Y / JP2Y / VIX` マクロキャッシュ＋凍結 `USDJPY` IS M1 Parquet を再利用し、完全保守前提［配当クレジット `0.0 pt`・Track A 厳格因果 VIX ラグ `US500 >= 22h / JP225 >= 8h`・同一バー SL 先行・翌日寄りギャップ貫通 `Open[k]` 誠実約定・EXIT_B 翌営業日 `k+1` BE 有効化・国内法定 10 倍 MICRO CFD（`US500 0.1x / JP225 1.0x`）］下でゼロベース `M=2` LONG ONLY［**Track A: 1 夜間オーバーナイト `Close[d]→Open[d+1]` `Close>SMA200 & VIX<25` LONG, `n=2,405`** vs **Track B: 低回転 20 営業日トレンド＆低ボラ `Close>SMA200 & ret20>0 & rv20<20% & VIX<22` LONG, LSR `n=136`** × `EXIT_A_TIMESTOP`］を審判。二次診断 `EXIT_B`［`n=151`］・無条件オーバーナイト／ザラ場分離［各 `n=3,470`］・平日 1 暦日 vs 週末/祝日跨ぎ分離［`n=1,878 / 527`］・VIX/RV20 感度［`4` 系列］・無条件 20d LONG［`n=247`］・固定非重複 Track B［`n=112`］・合成 A+B［`n=2,541`］・逆方向 SHORT 反証［`n=2,405 / 148`］まで全 `16` 系列・`15,939` トレードを完全監査）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（0バイト非改変・直接 import）＋ 既存 FX 42 Parquet（v1.3 `de7655d2...9f7` 無傷）＋ W08 IS マクロキャッシュ（`ff751604...737` 無傷）＋ W11 株価指数 IS Parquet 2本（`fa1f0063...1c6` 無傷）
- **Owner Authorization**: **`OWNER_W12_FAST_CLOSE_AND_OPTION_B_BTCUSD_PIVOT_APPROVED_2027-01-01_JST`**（オーナー承認：①W12 `GSR-EQIDX-002` をファストクローズ、②W11＋W12 の 2 連戦実証をもって **Phase 3 Step 3-B 株価指数 CFD（`US500 / JP225`）を OOS 100% 未開封のまま正式卒業**、③直ちに **案 B：Phase 3 Step 3-C 暗号資産 `BTCUSD`（保有済み Dukascopy 生データ）** へ探索本線を転換）
- **Spark 独立監査ステータス（ゼロ捏造原則に基づく誠実記録）**:
  - **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**: Spark 独立監査はオーナー承認ファストクローズにより省略（IS `0/2` 不通過［Track A `0/4`・Track B `0/4`］・`US500 / JP225` OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全 `16` 系列・6 コストシナリオ・粗➔摩擦➔金利分解・Newey-West HAC `CLB / Bonf(2) / Bonf(4)`［最大誤差 `1.75e-11`］・平日＋週末／年次／9 セル保存則・`US500 vs JP225` Cochran Q/$I^2$・無条件オーバーナイト／20d LONG 比 Welch 超過アルファ・Mode 1 vs MICRO 10x 資金曲線＆MMR・保守的 0 配当前提および全 `15,939` トレード明細の 100% 一致を確認済）。虚偽の Spark 監査レポートは一切生成していない。
- **Decision Date**: `2027-01-01 JST`
- **Final Status**: **`REJECTED / IS_FAIL_PERMANENT_FREEZE`**（**`GSR-EQIDX-002` Track A / Track B × `EXIT_A` / `EXIT_B`・合成 A+B・逆方向 SHORT の全系統を永久凍結確定 ＆ Phase 3 Step 3-B 株価指数 CFD 探索を正式卒業**）
- **W13 Handover Verdict**: **`GRADUATED_FROM_EQUITY_INDEX_CFD_PIVOT_W13_PHASE3_STEP3C_CRYPTO_BTCUSD`**
- **OOS Protection**: **`oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0` / `external_network_calls = 0`**（`US500 / JP225` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`**、`XAUUSD` および FX 未消費帯域も完全無傷維持）
- **MQL4 / EA 工学ステータス**: `GSR_EQIDX_002.mq4` は **未作成・実装永久中止**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W12_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202701-W8-FRI | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE・Phase 3 Step 3-B 株価指数 CFD 正式卒業・US500/JP225 OOS 100% 未開封維持・オーナー承認ファストクローズ［Spark省略・総監督Python独立検算全16系列＆15,939トレード一致］・KC01 27+16 Append-Only更新・W13 オーナー承認案 B Phase 3 Step 3-C 暗号資産 BTCUSD 始動確定） | GSR-2027W12 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W12; GSR-EQIDX-002; GSR-2027W12-S1-EQIDX-002; GSR-2027W12-S2-EQIDX-002; GSR-2027W12-S3-CLOSE; DIAG-TECH-SWING-001; OWNER_W12_FAST_CLOSE_AND_OPTION_B_BTCUSD_PIVOT_APPROVED_2027-01-01_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0; GSR-2027W12_SHA256_MANIFEST.json
record_id: GSR-202701-W8-FRI
session_title: GSR-2027W12 総監督最終裁定書（GSR-2027W12_decision.md）
case_id: GSR-202701-W8-FRI
parent_case_id: GSR-2027W12
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-EQIDX-002 Track A [0/4] & Track B [0/4] under EXIT_A and EXIT_B [0/4], Combined A+B, and Reverse SHORT permanently frozen; zero OOS touched; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; Spark waived by owner fast-close with Director 100% independent Python reconciliation of all 16 series and 15,939 trade rows [HAC max diff 1.75e-11]; KC01 Append-Only updated to 27 cases + 16 failures; Phase 3 Step 3-B Equity Index CFD FORMALLY GRADUATED after W11+W12 2-round structural cost-pincer proof; W13 pivots immediately to Owner Option B: Phase 3 Step 3-C Crypto BTCUSD)
oos_locked: true (IS 2015-2021 only for US500, JP225, XAUUSD, FX, and external macro; oos_rows_inspected=0; external_network_calls=0)
-->
```

---

## 1. 事前登録 公式主契約 `M=2` 4条件 最終審判表（`EXIT_A_TIMESTOP`・国内 10 倍 MICRO CFD・配当 `0.0 pt` 保守前提）

| 公式系列 (`2指数 US500 + JP225`, LONG ONLY) | `n` | 条件 1: `s01_base_fund_200bp` 統計 (`E[R]>0 & CLB>0 & Bonf(2)>0`) | 条件 2: `s02_stress_300bp` `E[R]>0` | 条件 3: 頑健性（WF前後半`>0` & 最良年除`>0` & 黒字`>=5/7`年 & 両指数`>0`） | 条件 4: 5万円国内10倍 MICRO CFD 安全（Mode 1 DD`<=25%` & M2A MICRO 損益`>0`, DD`<=25%`, `minMMR>=100%`） | 通過数 | 公式裁定 |
|---|---:|---|---|---|---|---:|---|
| **Track A (`TRACK_A_OVERNIGHT_LONG`)**: 1夜間オーバーナイト `Close[d]→Open[d+1]` (`Close>SMA200 & VIX<25`) | 2405 | **FAIL** (`E[R]=-0.0274 R`, `WR=48.2%`, `PF=0.86`, `CLB=-0.0505`, `Bonf(2)=-0.0538`, `Bonf(4)=-0.0568`; 粗 `+0.0296` [`CLB +0.0066 > 0`] ➔ 摩擦 `-0.0440` ➔ `s01_nofund -0.0144` ➔ 金利 `-0.0130`) | **FAIL** (`-0.0528 R`, `s03_0bp -0.0177 R`, `s04_harsh -0.0783 R`) | **FAIL** (WF前半 `-0.035` / 後半 `-0.014`, 最良年(`2020`)除 `-0.029`, 黒字 **`0/7`年**, `US500 -0.0177` / `JP225 -0.0406`, Cochran `Q=1.08, I²=7.6%`) | **FAIL** (Mode 1: `-32,958円`, DD `67.64%`; M2A MICRO 10x: **`-13,628円`**, DD **`28.76%`**, `minMMR 435.0%`, `MaxLS 16`, Boot `P(>0) 0.9%`) | **`0 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |
| **Track B (`TRACK_B_20D_EXIT_A_LSR`)**: 20日低回転トレンド＆低ボラ (`Close>SMA200 & ret20>0 & rv20<20% & VIX<22`, 1pos/指数 LSR) | 136 | **FAIL** (`E[R]=-0.0277 R`, `WR=46.3%`, `PF=0.95`, `CLB=-0.2658`, `Bonf(2)=-0.3006`, `Bonf(4)=-0.3325`; 粗 `+0.0567` ➔ 摩擦 `-0.0178` ➔ `s01_nofund +0.0388` ➔ 金利 `-0.0665`) | **FAIL** (`-0.0611 R`, `s03_0bp +0.0222 R`, `s04_harsh -0.0944 R`) | **FAIL** (WF前半 `-0.078` / 後半 `+0.068`, 最良年(`2017`)除 `-0.137`, 黒字 `3/7`年, `US500 +0.053` vs `JP225 -0.127`, Cochran `Q=0.53, I²=0.0%`) | **FAIL** (Mode 1: `-1,881円`, DD `14.73%`; M2A MICRO 10x: **`-1,539円`** [`<0` FAIL], DD `16.81%`, `minMMR 600.3%`, `MaxLS 6`, Boot `P(>0) 39.6%`) | **`0 / 4`** | **`IS_FAIL_PERMANENT_FREEZE`** |

### 1.1 オーバーナイト vs ザラ場分離・平日 vs 週末分離・無条件基準比超過アルファ・副次/逆方向反証（全 16 系列 `CLB < 0`）
- **オーバーナイト vs ザラ場完全分離（無条件 `n=3,470` 各）**:
  - `UNCONDITIONAL_OVERNIGHT_LONG` (`n=3,470`): 粗 `s00` **`+0.0387 R`（`CLB +0.0175 > 0` — 真の粗リスクプレミアム実在）** ➔ 摩擦後 `s01_nofund -0.0041 R` ➔ `s01_base_200bp -0.0157 R`（`CLB -0.0370`, `US500 -0.0090 / JP225 -0.0226`, M2A MICRO `-8,307円 / DD 48.16%`）。
  - `UNCONDITIONAL_INTRADAY_LONG` (`n=3,470`): 粗 `s00` `+0.0101 R`（`CLB -0.0200`）➔ `s01_base_200bp -0.0327 R`（`CLB -0.0628`, M2A MICRO `-27,938円 / DD 65.4%`）。
  - **平日 1 暦日 vs 週末/祝日跨ぎ（`1,878 + 527 = 2,405` 保存則厳密一致）**: `TRACK_A_WEEKDAY_1CALDAY` (`n=1,878`, 粗 `+0.0321 R` ➔ 純 **`-0.0208 R`**, M2A `-8,226円`) vs `TRACK_A_WEEKEND_HOLIDAY_GT1CALDAY` (`n=527`, 粗 `+0.0208 R` ➔ 純 **`-0.0510 R`**, M2A `-5,401円`) — 3 日分ファンディング＋週末ギャップが純期待値を倍以上悪化させ、かつ平日単独でも依然マイナス。
- **無条件基準比 超過アルファ Welch 1側検定 (`s01_base_fund_200bp`)**:
  - Track A (`-0.0274 R`, `n=2,405`) vs `UNCONDITIONAL_OVERNIGHT_LONG` (`-0.0157 R`, `n=3,470`): 超過 **`-0.0117 R`**（Welch `t=-0.843, p=0.8003`）。
  - Track B `EXIT_A` (`-0.0277 R`, `n=136`) vs `UNCONDITIONAL_20D_LONG_LSR` (`n=247`, 粗 `+0.1814 R` ➔ ネット **`+0.1112 R`**, `CLB -0.0898`, M2A MICRO `+22,317円 / DD 22.69%`, `3/4` だが統計 `C1 FAIL`): 超過 **`-0.1389 R`**（Welch `t=-0.995, p=0.8397`）。
  - Track B `EXIT_B` (`-0.0311 R`, `n=151`, `0/4`, `Bonf(4) -0.2846`, M2A `-3,122円 / DD 18.01%`) vs 無条件 20d LONG: 超過 **`-0.1423 R`**（Welch `t=-1.086, p=0.8608`）。
- **感度・固定非重複・合成 A+B・逆方向 SHORT 反証**:
  - VIX / RV20 感度 4 系列（`VIX<20: -0.0376 R`, `VIX<30: -0.0215 R`, `RV20<16%: -0.0340 R`, `RV20<25%: -0.0418 R`）すべて `0/4` FAIL。
  - `STRICT_FIXED_NONOVERLAP_TRACK_B` (`n=112`): `-0.0075 R`（M2A `+1円 / DD 13.6%`, `1/4` FAIL）。
  - `COMBINED_TRACK_A_PLUS_B_PORTFOLIO` (`n=2,541`): **`-0.0274 R`**（`CLB -0.0542`, M2A MICRO **`-15,167円 / DD 39.20% / minMMR 210.8%`**, Boot `P(>0) 1.9%`, `0/4` FAIL）。
  - 逆方向 SHORT 反証: `REVERSE_TRACK_A_OVERNIGHT_SHORT` (`n=2,405`, **`-0.0799 R`**, M2A `-43,070円 / DD 86.3%`)・`REVERSE_TRACK_B_20D_SHORT` (`n=148`, **`-0.1294 R`**, M2A `-10,472円 / DD 28.9%`) — 株式の正の長期リスクプレミアムと個人 CFD コストの二重壁により、ショート転換はさらに壊滅。

---

## 2. Phase 3 Step 3-B 株価指数 CFD 正式卒業の論拠（構造的挟み撃ちの完全証明）＆ 永久禁止事項

1. **W11＋W12 2 連戦が確定させた「個人向けレバレッジ株価指数 CFD の構造的挟み撃ち」**:
   - **短期・超高回転側（1 夜間オーバーナイト Track A）**: 実証ファイナンス通りの正のオーバーナイト粗プレミアム（無条件 `+0.0387 R [CLB +0.0175 > 0]`・Track A `+0.0296 R [CLB +0.0066 > 0]`）は確かに実在するが、毎晩払う個人 CFD 往復スプレッド＋スリップ（`-0.0440 R`）だけで粗プレミアムの **149%** が瞬時に吹き飛び、さらに `+200bp/yr` 金利（`-0.0130 R`、週末跨ぎで `-0.0510 R` 純損）が追い打ちをかける。
   - **中期回転側（W11 4–5 日スイング）**: 摩擦 `-0.026 R`＋金利 `-0.015〜-0.020 R` に加えザラ場ノイズで SL を踏まされ、無条件ロングに対する超過アルファを生めない。
   - **低回転・長期側（20 営業日トレンド Track B）**: 20 日保有へ引き伸ばせば往復摩擦税は `-0.0178 R`（US500 `p50=1.27%`）まで圧縮できるが、今度は **28 暦日の累積 `+200bp/yr` ファンディング税（`-0.0665 R`）** が粗期待値（`+0.0567 R`）を丸呑みし、しかも平穏フィルター（`RV20<20% & VIX<22`）が暴落後の急反発を取り逃がすため、無条件 20d LONG（`+0.1112 R`）に `-0.1389 R` も劣後する。
   - **結論**: 配当クレジットが乏しく `+200bp/yr` 前後の金利マークアップと個人スプレッドが常時課される **レバレッジ株価指数 CFD という金融商品そのものが、無金利・配当込みの現物 ETF に構造的に勝てない** ことが全時間軸（1 夜間・4–5 日・20 日）および逆方向 SHORT で完全証明された。
2. **正式卒業宣言 ＆ 永久禁止とする事後救済抜け道（Goodhart 厳禁）**:
   - 本裁定をもって **Phase 3 Step 3-B 株価指数 CFD（`US500 / JP225`）探索を正式卒業** とする。`US500 / JP225` 2022–2026 OOS は **100% `UNTOUCHED_LOCKED`** のまま無傷保全する。
   - 以下の事後救済を永久禁止とする：①平日単独（`WEEKDAY_1CALDAY`）切り出し、②`VIX` / `RV20` 閾値の事後変更、③無条件 20d LONG（統計 `CLB -0.0898 < 0`・無金利現物 ETF の劣化コピー）の単独採用、④`US500` 単体切り出し（`JP225` 除外）、⑤`EXIT_B`・固定非重複・合成 A+B への事後切替。

---

## 3. 次工程移行（オーナー承認 案 B — Phase 3 Step 3-C 暗号資産 `BTCUSD` 始動）

詳細は **`GSR-2027W12_Stage3_to_W13_Stage1_Handover.md`**（3 拠点 5 コピー単一 SHA-256）に完全刻印。
- W12 並行消化済みの納得診断 **`DIAG-TECH-SWING-001`**（`origin/main 699b929`, `EMA20/80/300` 事前固定・全 40 系統 `0/40` 不通過・生 `CLB>0` すら `0/40`）により価格オンリー王道テクニカルも完全卒業済み。
- W13 は迷いなく **オーナー承認 案 B：Phase 3 Step 3-C 暗号資産 `BTCUSD`** へ全力移行する（Google Drive 保有済み Dukascopy 生 CSV 事前監査 ➔ 独立 SSD ディレクトリ `C:\GSR_EdgeDiscovery\data\parquet_is_btcusd\` への 4 段階 OOS 物理遮断 IS Parquet 構築［CR-02 準拠・既存 42 FX / 14 XAUUSD / 2 指数 Parquet 0 バイト不変］➔ 国内法定 2 倍暗号資産 CFD の 5 万円口座マイクロ単位経済性 Pure Label-Free 事前監査 ➔ ゼロベース `M=2` 設計）。

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：『なぜ学術界で最強の株価指数アノマリーとされる「オーバーナイト・プレミアム（Close→Open）」が、個人 CFD では 7 年連続赤字（`0/7` 年黒字・MICRO `-13,628円`）に転落したのか？』**:
  - 今回の分解数字（無条件オーバーナイト粗 `+0.0387 R [CLB +0.0175 > 0]` ➔ 摩擦後 `-0.0041 R` ➔ 金利後 `-0.0157 R`）がすべてを語っている。学術論文は「取引コスト 0 の現物 ETF 終値と始値」を測っているため、1 夜間あたりの微小なエッジ（約 `+0.03〜+0.04 R`）が 3,470 晩積み上がって有意になる。しかし個人向け CFD で毎晩スプレッドを払うと、1 夜間あたり `-0.044 R` が確定控除され、期待値の符号が **正から負へ反転した瞬間、大標本の味方だった `n=2,405` が「確実にマイナスを確定させる死神（`Boot P(>0) = 0.9%`）」へ変貌する**。高回転・低ボラ資産で個人スプレッドを払うことの構造的敗北をこれ以上なく美しく実証した。
- **ちゃぶ台返し②：『では W13 で挑む暗号資産 `BTCUSD` は、なぜ同じコスト挟み撃ちを突破できる可能性があるのか（逆に最大の死角は何か）？』**:
  - 株価指数の年率ボラティリティが 15–20% であるのに対し、`BTCUSD` は **年率 60–80%・24/365 稼働・リテール主導の強いトレンド持続性** を持つため、**「1 トレードあたりの期待ボラティリティ（分子）÷ 往復スプレッド＆日次レバレッジ手数料（分母）」の S/N 比が桁違いに改善する潜在力** がある。一方、最大の死角は **国内法定上限レバレッジ 2 倍（必要証拠金 50%）と日次レバレッジ手数料（年率換算 14%〜18% 相当になり得る）および 5 万円口座での最小ロット粒度（0.001 BTC vs 0.01 BTC）** である。だからこそ W13 Stage 1 では、過去全勝の教訓どおり「勝敗を見る前に、5 万円口座×法定 2 倍の証拠金・最小単位・スプレッド税・日次手数料税」を真っ先に Pure Label-Free で裸にしてから勝負する。

---

## 5. W12 確定資産 SHA-256 参照（完全一覧は `GSR-2027W12_SHA256_MANIFEST.json`）

- `research/gsr_2027w12/stage1_profile_gsr_eqidx_002.py`: `3137067610a0b8fc3bae3d696e0301b1c57c1e5ac1d4daa8efbcb0b6250992c0`
- `research/gsr_2027w12/stage1_to_stage2_handover_manifest_gsr_eqidx_002.json`: `5d0ca89f0ea9a75eda5931bdbeec0d7228e0a82ad424c8d4a372cda58e49e0df`
- `research/gsr_2027w12/GSR-2027W12_Stage1_EQIDX002_Profile_Report.md`: `4bb8153a1ecd9956768abc3c3aed3df69484a010ae387aef6b7d8c6cdcfbd4a9`
- `research/gsr_2027w12/stage2_evaluate_gsr_eqidx_002.py`: `b8e709113fbe48289051a0618f8f8283490e05d57ad3872870976302273448dc`
- `research/gsr_2027w12/stage2_results_summary_gsr_eqidx_002.json`: `e52a612df953d957830871cda71d6e5dc7fb3d1eadcb32f6e95bddc2c0949d34`
- `research/gsr_2027w12/spark_audit_handover_manifest_gsr_eqidx_002.json`: `80b55e9e8cc22f0f157d61e0bf95773f44eac366e641a8b56da9a8f98cb1ea93`
- `research/gsr_2027w12/GSR-2027W12_Stage2_EQIDX002_Report.md`: `a5e3661b100c9457867b5dc49785e648e683ffdd671befd3afaddd9555d8f889`
- `research/gsr_2027w12/stage2_eqidx002_summary_and_funding_stress_gsr_2027w12.csv`: `29a1a1cb87fab1b50b67b893c6ffa21590f6d87f256bee88680bc44b7f63f18f`
- `research/gsr_2027w12/stage2_eqidx002_9cell_yearly_symbol_gsr_2027w12.csv`: `d05a22068d9291c7e38b4ec6de80b362ca717d9dc29511d4c29adc42b403cab1`
- `research/gsr_2027w12/stage2_eqidx002_portfolio_streaks_dd_gsr_2027w12.csv`: `67bfd56ce012de3ce31061480437d34cc8646790fbbf3ce7190c191b75b74d93`
- `tests/test_stage1_gsr_eqidx_002.py`: `aa3ce0e3ef1d1c8233ad0c2e3566aaf7bb12be7d59b71ff775692f3b1d3b7f61`
- `tests/test_stage2_gsr_eqidx_002.py`: `1cc6638612ae45aaa05450ae6dc8fc56fe95280f479c53a186707d07e3664820`
- ローカル SSD 専用 IS 3 成果物（Git/Drive 厳格除外・ハッシュ記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_eqidx_002.parquet`: `bc903c648b3459961fc60428633c0f93652aed2ec1387895a2379e4745fc4d67`
  - `is_2015_2021_opportunity_ledger_gsr_eqidx_002.csv`: `912426d694e56ebfbb35899011702a880a79bd4eac3bf44726b8f0f86ca7091e`
  - `is_2015_2021_stage2_trade_outcomes_gsr_eqidx_002.parquet`: `a3b1e3ed04ea04f66745fee3b3568634f00c39a3660fadc3284dbbd4c8c1b7b0`

<!-- RESEARCH_TRACE_END -->
