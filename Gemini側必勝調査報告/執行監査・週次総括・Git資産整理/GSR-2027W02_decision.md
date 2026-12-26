# GSR-2027W02 Decision Record — `GSR-LIQSHIFT-001` ＆ `GSR-EVTOPEN-001` 両候補正式棄却・永久凍結確定（REJECTED）

- **Pipeline Case ID**: `GSR-2027W02`（第3工程レコードID: `GSR-202612-W5-FRI` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W02-S3-CLOSE`）
- **Evaluated Candidate IDs**:
  - **候補1 (`BO_STANDARD`)**: **`GSR-LIQSHIFT-001`**（流動性レジーム切替・ストップ掃討吸収 5分BO、AUDJPY / EURUSD / USDJPY、IS: `2015-01-01 〜 2021-12-31 UTC`、`n = 117,188`、Payoff `1.85` / BE `54.0541%` / 同値LOSE / `EPS = 1e-9`）＋ 診断専用 **`GSR-LIQSHIFT-001_LOSS_FORENSICS`**
  - **候補2 (`BO_STANDARD`)**: **`GSR-EVTOPEN-001`**（未踏4大実需イベント境界 `TOKYO_EQUITY_OPEN / EU_CASH_OPEN / ECB_REF_FIX / NY_EQUITY_OPEN` × 3通貨 × 反転/順張り × 3コホート＝72評価系列 5分BO、IS: `2015-01-01 〜 2021-12-31 UTC`、`n = 21,570`［Non-Flat `21,340` + FLAT除外 `230`］、Payoff `1.85` / BE `54.0541%` / 同値LOSE / `EPS = 1e-9` / 多重検定 `M = 24`）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（`main` `2b7302a` 0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42ファイル（`parquet_is_manifest.json` v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Aegis（Spark）一括独立性能監査**: **`GSR-202701-W1-SPARK`**（`audit_verdict: FAIL` — 両候補とも完全棄却・恒久凍結を全面支持、SHA-256: `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d`）
- **Spark 透明性注記（ローカル実機 SHA-256 検証）**: M1 Pro 実機にて必須23確定正本＋SSD専用台帳2件の計 **25/25 件 `EXACT_MATCH`**＋`gsr_audit_core/*` ＆ 関連資産を全件実測固定済（`GSR-2027W02_SHA256_MANIFEST.txt` SHA-256: `c4958186311f606f04fe58d63e5c1e061ee672d0699f134ef44a76f0da238d67` / `.json` SHA-256: `dc0e63140f968ae7bbf9f575a95e7b5bfc7a61b0f0ce7554fae6f560a4262e1a`）
- **Decision Date**: `2026-12-25 JST`（ローカル第3工程確定実行: `2026-12-26 JST`）
- **Final Status**: **`GSR-LIQSHIFT-001` ＆ `GSR-EVTOPEN-001` ともに `REJECTED`（正式棄却・永久凍結確定）**
- **OOS Protection**: **`oos_locked = True` / `oos_physically_blocked = True` / `oos_rows_inspected = 0`**（**`AUDJPY` 2022–2026 100% 未開封 OOS** を含む全2022年以降OOSデータの完全ロック維持）
- **MQL4 / EA 工学ステータス**: `GSR_LIQSHIFT_001.mq4` / `GSR_EVTOPEN_001.mq4` は **未作成（実装中止・永久凍結）**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W02_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W5-FRI | 正式棄却・永久凍結確定（REJECTED：GSR-LIQSHIFT-001 ＆ GSR-EVTOPEN-001 両候補IS全滅・OOS完全ロック維持） | GSR-2027W02 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W02; GSR-LIQSHIFT-001; GSR-EVTOPEN-001; GSR-LIQSHIFT-001_LOSS_FORENSICS; GSR-202701-W1-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; parquet_is_manifest.json (v1.3); gsr_audit_core v1.0.0; GSR-2027W02_SHA256_MANIFEST.json
record_id: GSR-202612-W5-FRI
session_title: GSR-2027W02 総監督最終裁定書（GSR-2027W02_decision.md）
case_id: GSR-202612-W5-FRI
parent_case_id: GSR-2027W02
decision: REJECTED (GSR-LIQSHIFT-001 & GSR-EVTOPEN-001 Both Permanently Frozen; No Sign-Inversion, Post-Hoc Filter, Local Spike, or M=24 Noise Rescue)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched)
-->
```

---

## 1. 最終5ゲート審査結果（IS 2015–2021 ➔ 両候補 `REJECTED`）

| ゲート | 審査項目 | 候補1 (`GSR-LIQSHIFT-001`, 3通貨 5m BO) | 候補2 (`GSR-EVTOPEN-001`, 4イベント×3通貨×2方向×3コホート 5m BO) | 根拠（M1 Pro 実測 ＋ Aegis 独立監査 `GSR-202701-W1-SPARK`） |
| :--- | :--- | :---: | :---: | :--- |
| **Gate 1** | 機会台帳一致・母数保存則・OOS物理遮断・SHA-256 | **PASS** | **PASS** | 必須23正本＋SSD専用台帳2件の計 **25/25 件 `EXACT_MATCH`**、`oos_locked=True` / `oos_rows_inspected=0`（`m1_max_ts_ms = 1640987940000 < 1640995200000`）。候補1: 受理 `117,513` − 6m不連続 `325` = `117,188`（AUDJPY `38,133` + EURUSD `36,460` + USDJPY `42,595`、M1結合欠損 `0`）。候補2: 受理 `21,578` − 6m不連続 `8` = `21,570` = Non-Flat `21,340` + FLAT除外 `230`（M1結合欠損 `0`）。 |
| **Gate 2** | HAC統計下限（`+0.1p CLB_97.5%(t) > 0` ＆ 多重検定 `Bonf(24)`） | **FAIL** | **FAIL** | 候補1 (`+0.1p`): AUDJPY WR `50.04%` / EV `-0.0743` / CLB **`-0.0836`**、EURUSD WR `48.62%` / EV `-0.1006` / CLB **`-0.1101`**、USDJPY WR `48.97%` / EV `-0.0941` / CLB **`-0.1030`**。候補2（全72系列）: **0 / 72 合格**。唯一 `+0.1p EV > 0` の Top-1（`STRETCHED_NORMAL_SPREAD / TOKYO_EQUITY_OPEN / EURUSD / REV`, `n=536`）も WR `55.78%` / EV `+0.0320` に対し `CLB_97.5%(t) = -0.0438 < 0`、`Bonf(24) CLB = -0.0873 < 0`（片側 `p=0.2036`, `Bonf(24) p=1.0000`）。残り 71/72 はすべて `EV <= -0.0360`。 |
| **Gate 3** | 非累積 Plateau・WF安定性（EARLY `2015–18` / LATE `2019–21`） | **FAIL** | **FAIL** | 候補1: 192セル3D非累積 Plateau **`0 / 192` 合格**（最大6連結塊 `0`）、全3通貨とも WF EARLY・LATE 両期赤字（`47.32%〜50.65%`）。候補2: 全72系列中 **0 / 72** が WF 両期 BE 超え（Top-1 も `LATE = 53.95% < 54.0541%`、9セル正EV/正CLB `0/0`）。全216セル中2件の孤立スパイクも隣接セル崩壊かつ `Bonf(216) CLB < 0`（`-0.0205`, `-0.2239`）。 |
| **Gate 4** | Aegis（Spark）独立監査・偽棄却反証・局所救済不能性 | **FAIL支持** | **FAIL支持** | `GSR-202701-W1-SPARK`（`audit_verdict: FAIL`）にて全数値の独立 Python 検算完全一致。候補1は `fwd_W + rev_W + draw == N`・`TYPE_D == draws_as_lose(+0.1p)` 完全一致かつ逆方向 `+0.0p WR 45.84%〜46.30%` により符号反転偽陰性を否定。さらに負け局所フォレンジック診断（36ルール）の効率比が `0.919〜1.078`（$I(Y; X_{\text{filter}} \mid \text{Base}) \approx 0$）で事後フィルター救済不能を立証。候補2は反転/順張り対称評価により偽陰性ゼロかつ多重検定ノイズ・孤立スパイク救済厳禁を確定。 |
| **Gate 5** | 摩擦耐性（`+0.2p / real_hs > 54.0541%`）＆ 5万円公式資金管理 | **FAIL** | **FAIL** | 候補1: 全3通貨が `+0.2p` (`46.10%〜48.18%`)・`real_hs` (`43.77%〜47.23%`) ともBE大幅割れ、5万円公式資金は全3通貨で **`ruin_flag = True`**（AUDJPY `1,705手 -> 750円`, EURUSD `370手 -> 50円`, USDJPY `671手 -> 600円`, Boot Ruin 確率 `100.0%`）。候補2: Top-1 も `+0.2p WR = 53.54% < 54.0541%`（公式残高 `67,150円` / Max DD `22.44%` だが初期比DD `37.2%`, Boot MDD p95 `58.18%`）、他71系列はほぼ全滅（65/72系列で `ruin_flag = True`）。 |

---

## 2. 構造的敗因の確定と永久凍結・禁止事項

1. **`GSR-LIQSHIFT-001`（流動性レジーム切替・ストップ掃討吸収 5分BO）の敗因と永久凍結**:
   - `+0.0p` 勝率は `51.27%〜51.84%` とコイントスをわずかに上回るが、獲得値幅中央値が `+0.10〜+0.20 pips` に張り付くため、`+0.1p` の摩擦負荷だけで `48.62%〜50.04%` へ即座に沈む典型的な摩擦崩壊（TRAP-05）であった。
   - 診断専用の `GSR-LIQSHIFT-001_LOSS_FORENSICS`（全117,188件）において、負けの最大構成要素は `TYPE_A`（早撃ち即貫通 `<= 0.1p`：`24.89%〜26.56%`）であり、事前固定の60秒内部ティック特徴量・H1トレンド整合・平常スプレッド等の12対策×3通貨＝36検証すべてで効率比が `0.919〜1.078` に留まり、**事後フィルター追加による救済および単純符号反転による再挑戦は数理的に不可能であるため永久禁止**とする。
2. **`GSR-EVTOPEN-001`（未踏4大実需イベント境界 5分BO）の敗因と永久凍結**:
   - 東京株式開場・欧州現物株開場・ECBリファレンスフィックス・米国株式開場の4イベント境界 × 3通貨 × 2方向 × 3コホートの計72評価系列で **全ゲート通過 `0 / 72`**。
   - 唯一 `+0.1p EV > 0` を示した `STRETCHED_NORMAL_SPREAD / TOKYO_EQUITY_OPEN / EURUSD / REVERSION`（`n=536`, `+0.1p EV +0.0320`, `CLB -0.0438`）および9セル表の孤立スパイク2件（`TOKYO/AUDJPY/REV [3.00,inf)|[0.00,0.35)`、`EU_CASH/AUDJPY/CON [1.50,3.00)|[0.00,0.35)`）は、多重検定（$M=24$ / $216$）下で期待される純粋な偶然ノイズ（Type I Error）であり、**事後切り出しによる局所救済および再検証を永久禁止**とする。
3. **次週 `GSR-2027W03` への正式戦略転換**:
   - W46〜`GSR-2027W02` に至る5分BO全検証の完結を受け、次週 `GSR-2027W03` より右裾リターンを伸ばせる非対称ペイオフ戦略 **`FX_EXPANSION`（`GSR-FXSES-001`：50,000円国内25倍・M30アジアレンジブレイク・`SL >= max(15p, 15*spread, 1.0*ATR14_H1)`・時間決済 vs トレーリング比較・Judas Swing マイクロ構造特徴量）** へ主戦場を正式移行する。

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

### 3.1 「5分BOの0.1p解像度障壁」と「右裾切り捨て（Truncated Right Tail）」の完全証明
W46から `GSR-2027W02` までの全検証により、ペイアウト `1.85`（損益分岐勝率 `54.0541%`）・同値LOSE・実摩擦 `+0.1p〜+0.2p` 下の5分BOでは、価格変化 $\Delta P_{5m} \sim \mathcal{N}(\mu_{5m}, \sigma_{5m}^2)$ に対して

$$\mu_{5m} \ge \Phi^{-1}(0.54054)\,\sigma_{5m} + f \approx 0.102\,\sigma_{5m} + f$$

を満たす巨大な平均ドリフトが必要であることが数理的・実証的に確定した。`GSR-LIQSHIFT-001` の `+0.0p` 勝率 `51.84%` 自体は「わずかな平均回帰の物理残響」を捉えていたものの、獲得値幅の中央値が `+0.10〜+0.20 pips` しかないため、`0.1p` の摩擦（`TYPE_D` 摩擦死 `1.8%〜2.7%`）だけで損益分岐を遥かに下回る赤字へ転落した。さらに5分BOは「勝っても `+0.85` で頭打ち・負けると `-1.00`」という**右裾切り捨て構造**を強制するため、たとえ非対称な大トレンドが発生してもエッジを回収できない。

### 3.2 「負け削減フィルターのジレンマ」と次週 `GSR-FXSES-001` への数理的示唆
`GSR-LIQSHIFT-001_LOSS_FORENSICS` が突きつけた最大の教訓は、**『負けを60%削れるフィルターは、ほぼ同時に勝ちも60%巻き添えにする（効率比 $\approx 1.00$）』** という情報理論的現実である。これは、5分足レンジ内ノイズに対して追加特徴量の条件付き相互情報量 $I(Y; X_{\text{filter}} \mid \text{Base})$ が実質ゼロであることを意味する。次週 `GSR-FXSES-001`（M30確定足・セッション跨ぎFX）では、勝率を無理に `55%` 以上へ押し上げる発想を捨て、**(1) 15秒足内部の境界外滞留比率（`break_bar_out_of_range_dwell_ratio_15s`）とアジアレンジ圧縮滞留（`asia_compression_dwell_idx`）による Judas Swing の事前分離、(2) SL幅 $\ge \max(15\text{p}, 15\times\text{spread}, 1.0\times\text{ATR14\_H1})$ によるスプレッド税の圧縮、(3) 非固定TP（Time-Stop / ATRトレーリング）による右裾リターンの解放** という3本柱で構造的優位性を検証する。

---

## 4. 確定正本 SHA-256 資産台帳（`GSR-2027W02` 主要正本抜粋・全件はマニフェスト参照）

- `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`
- `parquet_is_manifest.json` (v1.3): `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`
- `GSR-202701-W1-SPARK.md` (Aegis監査正本): `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d`
- `GSR-2027W02_SHA256_MANIFEST.txt`: `c4958186311f606f04fe58d63e5c1e061ee672d0699f134ef44a76f0da238d67`
- `GSR-2027W02_SHA256_MANIFEST.json`: `dc0e63140f968ae7bbf9f575a95e7b5bfc7a61b0f0ce7554fae6f560a4262e1a`
- `GSR-LIQSHIFT-001` Stage 1/2 & Forensics:
  - `stage1_profile_gsr_liqshift_001.py`: `7cde49522da952f99d0a85ee88c9758d52e44a898ea9bf0cf1500090c7dc261e`
  - `stage1_to_stage2_handover_manifest_gsr_2027w02.json`: `273b9e4dd3bd3135f4a46fd5abb5f691fc3fa123ec67cf341a1809d7988e7924`
  - `stage2_evaluate_gsr_liqshift_001.py`: `2326d97c3badb0d92aebbe5726e50521af56e7fb4f506d81fb877dc5d15abaef`
  - `stage2_results_summary_gsr_2027w02.json`: `bd7c64aa02bb179e45b9ae44c4b3b2906680661ab7f5f25957b8801a1de82875`
  - `spark_audit_handover_manifest_gsr_2027w02.json`: `61bc1fdc3ddfc0eeea3689ebe7f28ca5e0d06586ab35f5716c509a93cf2ee6b2`
  - `GSR-2027W02_Stage2_LIQSHIFT001_Report.md`: `c96963f24f9b97a29c166e07065c17ce68a162b92790a548140fd0662730b5d3`
  - `diag_loss_forensics_summary_gsr_2027w02.json`: `1332a714291f6f20085e86e8f6d63cd7d37ef00ddee9894d3e1c241e0726faed`
- `GSR-EVTOPEN-001` Stage 1/2:
  - `stage1_profile_gsr_evtopen_001.py`: `2b28ceb95f164d1434ce75daa406798186c37951ac712642306460ccf2c882cc`
  - `stage1_to_stage2_handover_manifest_gsr_evtopen_001.json`: `9c8fa35fdee4015e0efd4a6f19d504d618b7278fed9e1160d292232945248479`
  - `GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md`: `9b18e739804a026c55543998f5ffe2215833d4f1d4ca7762c36c95d55a6c58db`
  - `stage2_evaluate_gsr_evtopen_001.py`: `aa72c6fee5e8836a99f6f52f8f362d6f0be993c8b06f788f9976abfbf8009cc0`
  - `stage2_results_summary_gsr_evtopen_001.json`: `bc335d474d5cd8311fe5f315efcaf8beaef602c8e1b8e968d20abf367d06f3ca`
  - `spark_audit_handover_manifest_gsr_evtopen_001.json`: `e2292d27d5bda02fcb113be86ca192b688e790786c8f72db1bcf3c3e8e43f8ea`
  - `GSR-2027W02_Stage2_EVTOPEN001_Report.md`: `d019fc5fb374873f72cdff77719acf41a08c291998fb29cf1c40045ccaadb457`
- ローカルSSD専用機会台帳（Git/Drive除外・照合記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet`: `eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd`
  - `is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet`: `a188a7dd0fbbc1c6cbdc3a4f48cbb30bd6a4296f7e17159a5f8748c3e9073c1d`

<!-- RESEARCH_TRACE_END -->
