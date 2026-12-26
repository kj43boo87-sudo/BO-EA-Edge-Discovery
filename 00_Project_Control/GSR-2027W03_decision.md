# GSR-2027W03 Decision Record — `GSR-FXSES-001` 正式棄却・永久凍結確定（REJECTED）

- **Pipeline Case ID**: `GSR-2027W03`（第3工程レコードID: `GSR-202612-W5-SAT` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W03-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`FX_EXPANSION`)**: **`GSR-FXSES-001`**（50,000円・国内25倍レバレッジ・M30確定足アジアレンジブレイク・セッション跨ぎフルティック厳密 Bid/Ask 12独立系統対称評価［3通貨 `AUDJPY / EURUSD / USDJPY` × 2方向 `CONTINUATION / REVERSION` × 2出口 `EXIT_A_TIMESTOP / EXIT_B_BE_TRAIL`］、IS: `2015-01-01 〜 2021-12-31 UTC`、`ALL_ACCEPTED = 3,711`［`CORE_SL_LE_45P = 3,695` + `EXCESS_SL_GT_45P = 16`］、全 `14,844` 厳密ティック走査・`554,954,088` ティック・多重検定 `M = 12`）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（`main` `d17dd12` 0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42ファイル（`parquet_is_manifest.json` v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Aegis（Spark）独立性能監査**: **`GSR-202701-W2-SPARK`**（`audit_verdict: FAIL` — 全12系統 `REJECT`・永久凍結および事後フィルター救済禁止を全面支持、SHA-256: `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`）
- **Spark 透明性注記（ローカル実機 SHA-256 検証）**: M1 Pro 実機にて必須15確定正本＋SSD専用台帳・明細3件の計 **18/18 件 `EXACT_MATCH`** ＋ `gsr_audit_core/*` ＆ `tools/build_is_parquet_cache.py` 8ファイルを全件実測固定済（`GSR-2027W03_SHA256_MANIFEST.txt` SHA-256: `af5d208b3f59ee284413e40405b7394a094e37e226b960b53a78a1d8e0235ded` / `.json` SHA-256: `8de9f987c03b3b91a724e80e843e400d4bdbbae632ee8d7e68e1f1ee29a7b74c`）
- **Decision Date**: `2026-12-26 JST`
- **Final Status**: **`GSR-FXSES-001` `REJECTED`（正式棄却・永久凍結確定）**
- **OOS Protection**: **`oos_locked = True` / `oos_physically_blocked = True` / `oos_rows_inspected = 0`**（**`AUDJPY` 2022–2026 100% 未開封 OOS** を含む全2022年以降OOSデータの完全ロック維持）
- **MQL4 / EA 工学ステータス**: `GSR_FXSES_001.mq4` は **未作成（実装中止・永久凍結）**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W03_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W5-SAT | 正式棄却・永久凍結確定（REJECTED：GSR-FXSES-001 全12系統IS不合格 0/12・OOS完全ロック維持） | GSR-2027W03 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W03; GSR-FXSES-001; GSR-2027W03-S1-FXSES-001; GSR-2027W03-S2-FXSES-001; GSR-202701-W2-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; parquet_is_manifest.json (v1.3); gsr_audit_core v1.0.0; GSR-2027W03_SHA256_MANIFEST.json
record_id: GSR-202612-W5-SAT
session_title: GSR-2027W03 総監督最終裁定書（GSR-2027W03_decision.md）
case_id: GSR-202612-W5-SAT
parent_case_id: GSR-2027W03
decision: REJECTED (GSR-FXSES-001 Permanently Frozen; 0/12 Pass; No Post-Hoc Filter Rescue on MID_60_90M / ATR14_H1 / Monday)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched)
-->
```

---

## 1. 最終5ゲート審査結果（IS 2015–2021 ➔ `GSR-FXSES-001` `REJECTED`）

| ゲート | 審査項目 | `GSR-FXSES-001`（3通貨 × 2方向 × 2出口 = 12独立系統 `FX_EXPANSION`） | 根拠（M1 Pro 実測 ＋ Aegis 独立監査 `GSR-202701-W2-SPARK`） |
| :--- | :--- | :---: | :--- |
| **Gate 1** | 機会台帳一致・母数保存則・OOS物理遮断・SHA-256 | **PASS** | 必須15正本＋SSD専用台帳・明細3件の計 **18/18 件 `EXACT_MATCH`**、`oos_locked=True` / `oos_rows_inspected=0`（最大ティック時刻 `2021-12-31T21:59:56 UTC`）。平日 `5,475 == 1,764 + 3,711`、`CORE_SL_LE_45P`: `AUDJPY 1,077 + EURUSD 1,483 + USDJPY 1,135 = 3,695`、`EXCESS 16`、欠損参入 `0`、`14,844` 厳密 Bid/Ask ティック走査完了。SL 下限ガードにより逆算 SL 調和平均は `15.51〜16.79 pips`、実スプレッド税は `1.93%〜4.42% R` へ圧縮達成。 |
| **Gate 2** | HAC統計下限（`+0.1p CLB_97.5%(t) > 0` ＆ 多重検定 `Bonf(12)` ＆ Boot CI） | **FAIL** | **全 12 独立系統中 `0 / 12` 合格**。最上位 `USDJPY / CONT / EXIT_A`（`n=1,135`）は `+0.1p E[R] = +0.0805`（`t = +1.655`, `p_1side = 0.0491`）だが **`CLB_97.5%(t) = -0.0150 < 0`**・**`Bonf(12) CLB = -0.0592 < 0`**・`Boot CI 下限 = -0.0161 < 0`。次点 `AUDJPY / CONT / EXIT_B` も `+0.0580` / `CLB -0.0193` / `Bonf(12) -0.0551`、`USDJPY / CONT / EXIT_B` は `+0.0503` / `CLB -0.0201`、`AUDJPY / CONT / EXIT_A` は `+0.0498` / `CLB -0.0419`。`EURUSD / CONT`（`-0.0670` / `-0.0764`）および全 `REV` 系統も全滅。 |
| **Gate 3** | 9セル非累積 Plateau・WF安定性（EARLY `2015–18` / LATE `2019–21`）・偏在耐性 | **FAIL** | Gate 3 通過は `USDJPY / CONT / EXIT_A`（`1/12`）のみだが、9セル `CLB>0` は **`0 / 9`** であり、全 12 系統の 9 セルで `CLB>0` は `USDJPY / CONT / EXIT_B` の 1 セル（`[0.70,1.00]|[0.25,0.45)`, `n=180`, `CLB=+0.0113`, `PSEUDO_PLATEAU_WARNING=YES`）のみ。さらに Aegis 独立検算により、最上位 `USDJPY / CONT / EXIT_A` 総利益 `+91.36 R` の **`65.7%` が月曜日（`dow=0`, `n=232`, `+0.2587 R`）単独**、**`48.9%` が 2020 年（`n=181`, `+0.2469 R`）単独**に偏在していることが判明（火〜金 `n=903` は `+0.0347 R`）。 |
| **Gate 4** | Aegis（Spark）独立監査・偽棄却反証・事後救済不能性 | **FAIL支持** | `GSR-202701-W2-SPARK`（`audit_verdict: FAIL`）にて全 12 系統の `CLB` / `Bonf(12)` / `SP` を小数点桁レベルで完全検算（誤差 `<= 1e-6`）。`CONT + REV` 粗 Mid 期待値和が自然な範囲（`-0.0231〜+0.0593 R`）に収まり実装バグによる偽棄却を完全否定。1D 観察所見（`MID_60_90M`・`ATR14_H1`・月曜偏在）は多重検定（`p*36`）下で全件有意性未達であり、事後フィルター救済は 100% 過剰適合（データスヌーピング）として全面禁止を支持。 |
| **Gate 5** | 摩擦耐性（`+0.2p E[R] > 0`）＆ 5万円国内25倍資金（`Max DD <= 25%`）＆ 3通貨ポートフォリオ（Spark ガード③） | **FAIL** | 単体 Gate 5 通過は `USDJPY / CONT / EXIT_B`（`Mode1 78,549円 / DD 22.83%`, `Mode2-A 59,410円 / DD 10.09%`）の `1/12` のみ。最上位 `USDJPY / CONT / EXIT_A` は `Mode1 95,682円 / DD 26.56% > 25%`、`AUDJPY / CONT` は `25.40%〜29.68% > 25%`、`EURUSD / CONT` および `AUDJPY / USDJPY REV` は公式破産（`DD 99.12%〜99.74%`, `ruin=True`）。3通貨ポートフォリオ（Spark ガード③・5モード）も `EURUSD` の負寄与と `EARLY_30M` 41.60% 先着逆選択により最良 `CONT / EXIT_A` で `Max DD 32.60%〜74.83%`、`REV` は全 10 モード破綻。 |

---

## 2. 構造的敗因の確定と永久凍結・禁止事項

1. **コスト死（TRAP-05）の完全克服と「素の期待値・分散限界」の純粋な立証**:
   - W01 `GSR-FXVOL-001` の致命的敗因だったスプレッド税（`-0.137R〜-0.238R`）は、SL 下限ガード `max(15p, 15*SP, 1.0*ATR14_H1)` により `0.0193〜0.0442 R` へ劇的に圧縮された。にもかかわらず 12 系統すべてで `CLB_97.5%(t) < 0` となった事実は、**「アジアレンジの単純なロンドンブレイク（無条件毎日参入）だけでは S/N 比が不足する」** ことの決定的証拠である。
2. **通貨ペア別ホームマーケット力学の真逆化**:
   - **`EURUSD`（`CONT -0.0670R / -0.0764R`, 公式破産 `99.64%`）**: ロンドン時間帯は EUR のホームマーケットであり、アジアの薄商いレンジは本トレンド起点ではなく流動性掃討プールとして消費された。さらに `EARLY_30M` 発火率 `41.60%` が最も高く、`FIRST2` 2% キャップ下で赤字銘柄が先にリスク枠を占有する逆選択（`DD 68.2% -> 74.8%`）を引き起こした。
   - **`USDJPY` / `AUDJPY`（`CONT +0.0498R〜+0.0805R`）**: アジア時間が JPY ホームマーケットであるため、ロンドン勢の均衡破壊が正の粗期待値を生んだ。しかし上位時間軸（H4）のトレンド方向整合やボラティリティ拡張確認を一切見ずに低ボラ `FLOOR_15P` ノイズ日まで毎日参入したため、1トレード標準偏差 $\sigma_R \approx 1.21〜1.64\text{ R}$ が過大となり統計的有意性に届かず、月曜（`65.7%`）・2020年（`48.9%`）への極端な利益偏在を招いた。
3. **永久凍結・事後救済の厳禁と次週 `GSR-2027W04` への転換**:
   - **`GSR-FXSES-001` は永久凍結（`REJECTED`）** とし、今回観察された `MID_60_90M`・`ATR14_H1`・`dow=0（月曜）` 等の後付けフィルター追加による事後救済を永久に禁止する。
   - 次週 **`GSR-2027W04`** では、Spark 独立監査の物理的診断から導出した新規独立仮説 **`GSR-FXREG-001`（Cross-Session Regime-Aligned Expansion：円クロス `USDJPY / AUDJPY` のみ・`CONT` のみ・`EXIT_B_BE_TRAIL` 1系統・多重検定 `M=2` 最小化・H4トレンド整合 `Z_trend` ＋ H1ボラ拡張 `V_regime >= 1.0` の2因果ゲート・既閲覧 IS セッション向け強化ハードル `CLB_97.5% > +0.05 R` ＆ 月曜除外／最良年除外ストレステスト黒字）** を事前登録の上で新規検証する。

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

### 3.1 「コスト税を 1/6 に圧縮してもなお破れなかった壁」の正体
W01 Track B（`GSR-FXVOL-001`）の敗因が「スプレッド税 25.8% R による摩擦自滅」であったのに対し、W03（`GSR-FXSES-001`）は実スプレッド税を `1.93%〜4.42% R` へ抑え込んだ上で `USDJPY / CONT / EXIT_A` の粗 Mid 期待値 `+0.1089 R` を取り出すことに成功した。それでも統計下限 `CLB_97.5% > 0` を突破できなかった数理的原因は明快である：

$$t = \frac{\hat{\mu}_R}{\text{SE}_{\text{HAC}}} \approx \frac{\hat{\mu}_R}{\sigma_R / \sqrt{n}} \implies \text{Bonf}(12)\text{ 突破には } \hat{\mu}_R \ge 2.87 \times \text{SE}_{\text{HAC}} \approx +0.103〜+0.140\text{ R}$$

すなわち、12 系統同時検定のペナルティ（$M=12$）と、無差別エントリーによる高分散（$\sigma_R \approx 1.64\text{ R}$）の積が、単純ブレイクの素の期待値（`+0.0805 R`）を上回っていた。

### 3.2 「事後フィルター救済」と「次期独立仮説（`GSR-FXREG-001`）」を分かつ厳格境界
同じロンドンセッションを扱う次週 `GSR-FXREG-001` が単なるカーブフィッティングに堕さないための絶対条件は 3 つある：(1) W03 で見つかった時刻スライス（`MID_60_90M`）や曜日（月曜）を一切フィルターに採用しないこと、(2) 経済的・物理的根拠に基づく**未探索の上位時間軸状態量（H4 回帰ドリフト $Z_{\text{trend}}$ と H1 ボラ拡張比 $\mathcal{V}_{\text{regime}}$）**のみを事前登録し、自由度を $M=2$ へ極小化すること、(3) 既閲覧 IS 帯域ゆえに **`CLB_97.5%(t) > +0.05 R`**・**月曜除外（火〜金）黒字**・**最良年除外黒字**の強化ハードルを課し、達しなければ即座に棄却することである。

---

## 4. 確定正本 SHA-256 資産台帳（`GSR-2027W03` 全 18 契約資産＋マニフェスト）

- `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` (`6,107 B`): `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`
- `parquet_is_manifest.json` v1.3 (`63,702 B`): `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`
- `GSR-202701-W2-SPARK.md` (`15,495 B`, Aegis 監査正本): `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`
- `GSR-2027W03_SHA256_MANIFEST.txt` (`4,183 B`): `af5d208b3f59ee284413e40405b7394a094e37e226b960b53a78a1d8e0235ded`
- `GSR-2027W03_SHA256_MANIFEST.json` (`11,780 B`): `8de9f987c03b3b91a724e80e843e400d4bdbbae632ee8d7e68e1f1ee29a7b74c`
- `GSR-FXSES-001` Stage 1 / Stage 2 / Tests:
  - `stage1_profile_gsr_fxses_001.py` (`81,467 B`): `a0c2d4f6e4bf5624eee2e82296d1bfbbc9d52bedf1177b42f54d313cbadc574b`
  - `stage1_to_stage2_handover_manifest_gsr_fxses_001.json` (`31,787 B`): `6253f08ee3e12ea813702547ab0b846631cabb4d96a791cda864dfb15457d90b`
  - `GSR-2027W03_Stage1_FXSES001_Profile_Report.md` (`12,157 B`): `e20caed2cb6f4afc41de4d46b6c30ec98567a2d40dad65407a80af3df129de8e`
  - `stage2_evaluate_gsr_fxses_001.py` (`105,885 B`): `facb6995110f469a665845e5d6eed5d151ae69c19cdc74a7b0e43833ecf9a3c1`
  - `stage2_results_summary_gsr_fxses_001.json` (`61,870 B`): `337524aba2b20635f5b30ccf0063e5a7d549aca6c92ea4e629f0ae91cd817b88`
  - `spark_audit_handover_manifest_gsr_fxses_001.json` (`26,849 B`): `4ec08d8453e6e5cc26c9ded5bab9a1c40d3cf9f13ef075537ac1c9e3f9903134`
  - `GSR-2027W03_Stage2_FXSES001_Report.md` (`18,042 B`): `76a707b1a40ade8c64bef7c9b0e3a8bc76729bb7116274ecad0b02eee59f824b`
  - `stage2_fxses001_matrix_and_capital_gsr_2027w03.csv` (`6,347 B`): `07c1c0c2f84542ca83a1434925ee173eab1a02824fd4826a7f623356292605a9`
  - `stage2_fxses001_9cell_and_marginals_gsr_2027w03.csv` (`86,149 B`): `c28ebe8fe287ef5185d2a0dcf0459a636f45096de6f644a509c80fa1655d9c6c`
  - `stage2_fxses001_portfolio_and_streaks_dd_gsr_2027w03.csv` (`171,529 B`): `7c990a318ab25192ab0804e1e8938f35d971e25db3e6c0744187aecbcc27547f`
  - `test_stage1_gsr_fxses_001.py` (`16,885 B`): `23ee92e51f88ec864b8457be8d5ba3fcf9f43e5394a1364432538eb034de3253`
  - `test_stage2_gsr_fxses_001.py` (`13,535 B`): `d2025b88141ed8f1b05f8b452a1fe586c8c25b7f44efb9c49a0769aa36c6e1fc`
- ローカルSSD専用台帳・トレード明細（Git/Drive厳格除外・照合記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_fxses_001.parquet` (`849,519 B`): `d960c216ae4cb0a4b539ca5ccf3570f85b1a551aaa403c52f37e89664c198797`
  - `is_2015_2021_opportunity_ledger_gsr_fxses_001.csv` (`3,066,832 B`): `0489e55f1db7b7803d6a65097113452cfc022e6a9627d289922550ade5ed4f7f`
  - `is_2015_2021_stage2_trade_outcomes_gsr_fxses_001.parquet` (`951,471 B`): `7845fa5d0eaf6d12db909da3972f5f23f81cd56518a08594ced510b8edd1ed99`

<!-- RESEARCH_TRACE_END -->
