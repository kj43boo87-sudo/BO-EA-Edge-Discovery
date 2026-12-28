# GSR-2027W04 Decision Record — `GSR-FXREG-001` 分離最終裁定（`USDJPY` 永久凍結 / `AUDJPY` 条件付きIS合格・次週 `W05` 厳格 `M=1` One-Shot OOS 進行承認）

- **Pipeline Case ID**: `GSR-2027W04`（第3工程レコードID: `GSR-202612-W5-TUE` / 親ライン: `Gemini側必勝調査報告` / オーダーID: `GSR-2027W04-S3-CLOSE`）
- **Evaluated Candidate ID**:
  - **本命 (`FX_EXPANSION`)**: **`GSR-FXREG-001`**（Cross-Session Regime-Aligned Expansion — 50,000円・国内25倍レバレッジ・円クロス2通貨 `USDJPY / AUDJPY` 集中・`CONTINUATION` × `EXIT_B_BE_TRAIL` 固定・多重検定 `M = 2`・2因果レジームゲート［Gate A: H4 30本完了OLS `signed_z_trend_h4 > 0.0` × Gate B: H1 480本中央値比 `v_regime_h1 >= 1.0`］、IS: `2015-01-01 〜 2021-12-31 UTC`、`ALL_ACCEPTED = 2,224`［`BASE_CORE = 2,212`, `PRIMARY_PASS = 407`（`USDJPY 187`, `AUDJPY 220`）, `SENS10_PASS = 213`（`USDJPY 109`, `AUDJPY 104`）］、全 `4,448` フルティック厳密 Bid/Ask 走査・`359,393,894` ティック）
- **Governance & Infrastructure**:
  - `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
  - 凍結済み共通監査コア **`gsr_audit_core v1.0.0`**（`main` `fe0008d` 0バイト非改変・直接 import 利用）＋ IS専用 `float64` Parquet 42ファイル（`parquet_is_manifest.json` v1.3 SHA-256: `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`）
- **Aegis（Spark）独立性能監査**: **`GSR-202701-W3-SPARK`**（`audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS` — `USDJPY` 永久凍結・円クロス共通法則反証 `Cochran Q = 8.027 / I^2 = 87.5%` 確定、および `AUDJPY` の Gate 3 適用範囲修正［除外領域 `v_regime < 1.0` での警告を除外し内部 2×2 全4周辺黒字を確認］による次週 W05 `M=1` 厳格 One-Shot OOS 進行承認を支持、SHA-256: `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64`）
- **Owner Policy Approval**: **`POLICY_A_APPROVED_2026-12-29_JST`**（W04 は `oos_locked=True` のまま完全クローズし、次週 `GSR-2027W05` にて `AUDJPY / PRIMARY_PASS / EXIT_B_BE_TRAIL` 単独 `M=1` の厳格 One-Shot OOS 2022–2026 へ進行する方針Aをオーナー明示承認）
- **Spark 透明性注記（ローカル実機 SHA-256 検証）**: M1 Pro 実機にて必須15確定正本＋SSD専用台帳・明細3件の計 **18/18 件 `EXACT_MATCH`** ＋ `gsr_audit_core/*` ＆ `tools/build_is_parquet_cache.py` 8ファイルを全件実測固定済（`GSR-2027W04_SHA256_MANIFEST.txt` SHA-256: `0b98055b593e82e7172e0507b6fa60317db48e162dc5cb14fbf7f789b9f01c90` / `.json` SHA-256: `cbe08077734a1d3946d4a9dbdcea34c07d0d876572189417e8c4fbb9e57ca6e1`）
- **Decision Date**: `2026-12-29 JST`
- **Final Status**:
  - **`GSR-FXREG-001 [USDJPY]`**: **`REJECTED`（正式棄却・永久凍結確定）**
  - **`GSR-FXREG-001 [AUDJPY]`**: **`CONDITIONAL_PASS_CANDIDATE`（IS 条件付き合格・次週 `GSR-2027W05` 限定 `M=1` 厳格 One-Shot OOS 進行承認）**
- **OOS Protection**: **`oos_locked = True` / `oos_physically_blocked = True` / `oos_rows_inspected = 0`**（W04 第3工程内での OOS フライング開封ゼロ。**`AUDJPY` 2022–2026 OOS は 100% 未開封ロックを維持**し、W04 `origin/main` マージ完了後の次週 `GSR-2027W05` 専用オーダーでのみ初回開封を許可）
- **MQL4 / EA 工学ステータス**: `GSR_FXREG_001.mq4` は **未作成（W05 One-Shot OOS ＆ Spark 独立監査 PASS 後のみ専用 GO ステージングへ移行）**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2027W04_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W5-TUE | 分離最終裁定（USDJPY 永久凍結 / AUDJPY 条件付きIS合格・次週W05厳格M=1 One-Shot OOS進行承認・W04内OOS完全ロック維持） | GSR-2027W04 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W04; GSR-FXREG-001; GSR-2027W04-S1-FXREG-001; GSR-2027W04-S2-FXREG-001; GSR-202701-W3-SPARK; POLICY_A_APPROVED_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; parquet_is_manifest.json (v1.3); gsr_audit_core v1.0.0; GSR-2027W04_SHA256_MANIFEST.json
record_id: GSR-202612-W5-TUE
session_title: GSR-2027W04 総監督最終裁定書（GSR-2027W04_decision.md）
case_id: GSR-202612-W5-TUE
parent_case_id: GSR-2027W04
decision: SPLIT_RULING (GSR-FXREG-001 USDJPY REJECTED & Permanently Frozen / GSR-FXREG-001 AUDJPY CONDITIONAL_PASS_CANDIDATE -> Authorized by Owner Policy A for STRICT M=1 One-Shot OOS 2022-2026 in NEXT week GSR-2027W05 ONLY)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 2022-2026 100% Untouched in W04)
-->
```

---

## 1. 最終5ゲート審査結果（IS 2015–2021 ➔ 分離裁定：`USDJPY REJECTED` / `AUDJPY CONDITIONAL_PASS_CANDIDATE`）

| ゲート | 審査項目 | `USDJPY` (`n=187`) | `AUDJPY` (`n=220`) | 根拠（M1 Pro 実測 ＋ Aegis 独立監査 `GSR-202701-W3-SPARK`） |
| :--- | :--- | :---: | :---: | :--- |
| **Gate 1** | 機会台帳一致・母数保存則・W03実行パリティ・OOS物理遮断・SHA-256 | **PASS** | **PASS** | 必須15正本＋SSD専用台帳・明細3件の計 **18/18 件 `EXACT_MATCH`**、`oos_locked=True` / `oos_rows_inspected=0`、`forbidden_columns_present=[]`。平日 `1,825` セッション保存則 100% 成立（`ALL=2,224`, `BASE_CORE=2,212`, `PRIMARY_PASS=407`, `SENS10_PASS=213`、欠損参入 `0`、`4,448` 走査・`359,393,894` ティック）。W03 `BASE_CORE` 再現パリティ完全一致（`USDJPY +0.050306` 差 `3.47e-07`, `AUDJPY +0.057952` 差 `4.67e-07`）。 |
| **Gate 2** | 強化 HAC 統計下限（`+0.1p CLB_97.5%(t) > +0.05R` ＆ `Bonf(2) > 0` ＆ `Boot CI > 0`） | **FAIL** | **PASS** | **`USDJPY`**: `+0.1p E[R] = -0.0955 R`（PF `0.810`, WR `33.69%`）、`CLB_97.5%(t) = -0.2671`、`Bonf(2) = -0.2920`、`Boot CI = -0.2590` で完全不合格。**`AUDJPY`**: `+0.1p E[R] = +0.2463 R`（PF `1.629`, WR `48.18%`, 粗Mid `+0.2934 R`, `sumR = +54.1915 R`）、**`CLB_97.5%(t) = +0.0816 > +0.05 R`**、**`Bonf(2) = +0.0577 > 0`**、**`Boot CI = +0.0885 > 0`** と強化ハードルを全突破。補集合 Welch 検定も `delta_er = +0.2367 R`（`t = +2.394`, 片側 `p = 0.0086`）で正の純差分を実証。 |
| **Gate 3** | 安定性・WF（EARLY/LATE）・全7年・最良年除外・月曜除外・Plateau 適用範囲監査 | **FAIL** | **PASS（範囲修正）** | **`USDJPY`**: 黒字年 `3/7`、WF `-0.1408 / -0.0278`、最良年除外 `-0.1221`、月曜除外（火〜金 `n=152`）`-0.1722` で完全崩壊。**`AUDJPY`**: **全 7 / 7 年黒字**（`2015 +0.2393` 〜 `2021 +0.1989`）、WF `+0.2439 / +0.2494`、最良年(`2016`)除外 `+0.2001`、月曜シェア `10.4%`・**火〜金 `Tue–Fri`（`n=183`）`+0.2653 R`（`CLB +0.0866`）**。なお Stage 2 の機械的 `PSEUDO_PLATEAU_WARNING` はエントリー除外領域 `v_regime < 1.0`（`n=671, -0.0149 R`）に反応した適用範囲誤認と Aegis 監査で確定し、実際の `PRIMARY_PASS` 内部 2×2 グリッド（`n=220`）では **全 4 周辺すべて黒字**（`z∈(0.00,0.10] +0.0680`, `z>0.10 +0.4452`, `v∈[1.00,1.30) +0.2988`, `v>=1.30 +0.1156`）を確認。 |
| **Gate 4** | Aegis（Spark）独立監査・異質性検定・構造リスク透明性確認 | **FAIL支持（永久凍結）** | **CONDITIONAL PASS支持** | `GSR-202701-W3-SPARK`（`audit_verdict: PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`）にて `USDJPY` vs `AUDJPY` 異質性検定 **`Cochran Q = 8.027`（`df=1, p=0.00461, I^2 = 87.5%`）** を算出し円クロス共通法則を正式棄却（2通貨プール `n=407` も `+0.0893 R` / 近似 `CLB -0.0367 < 0`）。同時に `AUDJPY` 単体の統計的再現・`EXIT_A` 整合（`+0.2854 R`）・構造留意点（金曜シェア `46.86%`［月〜木 `n=177` でも `+0.1627 R`］、SELL `75.79%` / BUY `+0.1381 R`、上位6バースト月 `63.1%`［残余200件でも `+0.1000 R`］、OOS 検出力試算 `n_OOS ≈ 151`）を完全開示の上、次週 `W05` 厳格 `M=1` One-Shot OOS 進行を支持。 |
| **Gate 5** | 摩擦耐性（`+0.2p E[R] > 0`）＆ 5万円国内25倍資金（`Max DD <= 25%`） | **FAIL** | **PASS** | **`USDJPY`**: `+0.2p E[R] = -0.1010 R`、Mode 1 残高 `41,073円 / Max DD 26.48% > 25%`、Mode 2-A `48,862円 / DD 10.08%` で不合格。**`AUDJPY`**: **`+0.2p E[R] = +0.2408 R`**（実スプレッド税 `0.0415 R`）、**Mode 1 残高 `77,096円`（`+27,096円`, `+7.74%/年`, `Max DD 4.47%` / `3,009円`, `ruin=False`）**、**Mode 2-A 残高 `60,132円`（`+10,132円`, `+2.89%/年`, `Max DD 2.60%` / `1,530円`, `ruin=False`）**、**Mode 2-B 残高 `71,866円`（`+21,866円`, `+6.25%/年`, `Max DD 4.08%` / `2,541円`, `ruin=False`）** と余裕で全通過。 |

---

## 2. 分離裁定の確定・永久凍結事項・オーナー方針A承認内容

1. **`GSR-FXREG-001 [USDJPY]` の正式棄却・永久凍結（`PERMANENT_FREEZE`）**:
   - `USDJPY / PRIMARY_PASS / EXIT_B`（`n=187`）は `+0.1p E[R] = -0.0955 R`（`PF = 0.810`, `CLB = -0.2671`, `Mode 1 Max DD = 26.48%`）へ明確に悪化し、補集合 `OUTSIDE_PRIMARY_CORE`（`n=948, +0.0791 R`）に対して **`delta_er = -0.1745 R`（`Welch t = -1.689`, 片側 `p = 0.9538`）** の逆効果を示した。
   - Aegis 独立監査の異質性検定（`Cochran Q = 8.027, p = 0.00461, I^2 = 87.5%`）により「円クロス共通の H4×H1 レジーム法則」仮説は完全に反証された。
   - **`USDJPY` 系統は永久凍結**とし、ゲート条件の反転（`OUTSIDE` 救済）、方向反転（`REVERSION` 化）、または事後フィルター追加による再挑戦を永久に禁止する。
2. **`GSR-FXREG-001 [AUDJPY]` の条件付き IS 合格および次週 `GSR-2027W05` 厳格 `M=1` One-Shot OOS 進行承認（オーナー方針A：`POLICY_A_APPROVED_2026-12-29_JST`）**:
   - W46 開始以来初めて、事前登録 `M=2` 強化ハードル（`CLB_97.5% > +0.05 R`、`Bonf(2) > 0`、`Boot CI > 0`、全7年黒字、最良年除外黒字、火〜金黒字、補集合 Welch 片側 `p = 0.0086`、5万円25倍 Mode 1 DD `4.47%` / Mode 2-A DD `2.60%`）を全面突破した候補 **`AUDJPY / PRIMARY_PASS / EXIT_B_BE_TRAIL`** に対し、オーナー方針A承認に基づき次週 **`GSR-2027W05` 限定で厳格 `M=1` One-Shot OOS（2022–2026）** への進行を承認する。
   - **厳格不変契約（抜け穴ゼロ）**: `SENS10` (`z>0.10`) への差し替え、金曜限定／火曜除外、SELL 限定、`LATE` 除外、SL/BE/Trailing/強制決済パラメータ変更はすべて厳禁。W04 第3工程内での OOS 接触は **0件（`oos_locked=True`）** を貫徹し、W04 `origin/main` マージ後の次週 W05 専用オーダー発令まで完全ロックを維持する。

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

### 3.1 「なぜ同じ円クロスなのに `USDJPY` は `-0.0955 R`、`AUDJPY` は `+0.2463 R` と真逆に割れたのか？」
W03 では `USDJPY`（`+0.0503 R`）と `AUDJPY`（`+0.0580 R`）がほぼ同一の素の期待値を示していたため、「両通貨とも同じ JPY ホームマーケット構造を持つ」という仮説は自然だった。しかし W04 の 2 因果ゲート投入によって露呈した異質性（`Cochran Q = 8.027, p = 0.00461, I^2 = 87.5%`）は、両通貨の市場マイクロ構造の決定的差異を暴いた：
- **`USDJPY`** は世界最大級の流動性と日米金利・実需フローの厚みゆえ、H4 30本（5日間）のトレンド方向かつ H1 高ボラ状態でのロンドンブレイクは「すでに伸長しきったトレンドの終盤追いかけ（平均回帰トラップ）」になりやすい（`Gate A` 単独で `+0.0503 -> +0.0071 R`、交差で `-0.0955 R`）。
- **`AUDJPY`** は資源・リスクオン／オフのリスク感応クロス通貨であり、H4 方向整合と H1 ボラティリティ拡張が同時に揃った局面でのアジアレンジ突破が、欧州勢のリスクテイク／リスクオフ追随フローを誘発するモメンタム継続構造を示した（`OUTSIDE +0.0096 R` vs `PRIMARY +0.2463 R`, `delta_er = +0.2367 R`）。
この仮説の真偽は IS 上の事後物語で確定してはならず、**100% 未開封の `AUDJPY 2022–2026`（日銀介入・急激な金利差変動レジームを含む過酷な 5 年間）** に対する一発勝負（`M=1` One-Shot OOS）のみが最終審判を下す。

### 3.2 「220件の IS 合格を OOS（想定 `n ≈ 151`）へ持ち込んだとき、どこまで真の実力を見極められるか？」
Aegis 監査の検出力試算によれば、IS 実績（`E[R] = +0.2463 R`, $\sigma_R \approx 1.2398$, 年平均 `31.4` 件）を 2022–2026（約 `4.8` 年・想定 $n_{\text{OOS}} \approx 151$, $\text{SE}_{\text{OOS}} \approx 0.1009$）へ射影した場合：
- 劣化ゼロ（$\mu_{\text{OOS}} = +0.246\text{ R}$）でも `CLB > 0` 突破確率は `67.9%`（`E[R] > 0` 確率 `99.3%`）
- 30% 劣化（$\mu_{\text{OOS}} = +0.172\text{ R}$）では `CLB > 0` 突破確率は `39.5%`（`E[R] > 0` 確率 `95.6%`）
- 帰無仮説（$\mu_{\text{OOS}} = 0$）での偽陽性率は `2.4%` に厳格抑制される。
したがって W05 では、合否判定自体は事前登録した厳格 Fail-Closed 基準（`+0.1p E[R] > 0 & CLB > 0`, `+0.2p E[R] > 0`, Mode 1 DD `<= 25%`, Mode 2-A 純利益 `> 0` ＆ DD `<= 25%`）で一切の忖度なく下しつつ、読み取り専用診断として IS→OOS 共変量シフト（ATR・スプレッド・日銀介入日）とベイズ事後確率を併記し、過大評価も不当な取りこぼしも起きない最高水準の科学検証を完遂する。

---

## 4. 確定正本 SHA-256 資産台帳（`GSR-2027W04` 全 18 契約資産＋マニフェスト）

- `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` (`6,107 B`): `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`
- `parquet_is_manifest.json` v1.3 (`63,702 B`): `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7`
- `GSR-202701-W3-SPARK.md` (`15,869 B`, Aegis 監査正本): `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64`
- `GSR-2027W04_SHA256_MANIFEST.txt` (`4,193 B`): `0b98055b593e82e7172e0507b6fa60317db48e162dc5cb14fbf7f789b9f01c90`
- `GSR-2027W04_SHA256_MANIFEST.json` (`11,784 B`): `cbe08077734a1d3946d4a9dbdcea34c07d0d876572189417e8c4fbb9e57ca6e1`
- `GSR-FXREG-001` Stage 1 / Stage 2 / Tests:
  - `stage1_profile_gsr_fxreg_001.py` (`86,405 B`): `ea083d98b7eafacb0d45ae307f07d64b282c88f04e5094a1492e1bffa37b7ed6`
  - `stage1_to_stage2_handover_manifest_gsr_fxreg_001.json` (`38,284 B`): `e26889f0b04896c05cbb1a6c87e2c538112e774af9e33900799c739e6e553eeb`
  - `GSR-2027W04_Stage1_FXREG001_Profile_Report.md` (`13,386 B`): `28d48ba88042a73f8cf64f78346499a644d1f92f4fb40fd3a31b263b84049d30`
  - `stage2_evaluate_gsr_fxreg_001.py` (`111,714 B`): `24472b13bf4caf5204ba994f6049ccecafa5c7c542251b5f906780cc1ed1186b`
  - `stage2_results_summary_gsr_fxreg_001.json` (`147,085 B`): `6f7b88c03f925280f1e0ca9743c4ad9d66d059e35bcc90847b3d4d438e654098`
  - `spark_audit_handover_manifest_gsr_fxreg_001.json` (`12,269 B`): `e34a978506d32a9dbe2d487412e210a222aefdf197d1dae372a33ba07597e7ee`
  - `GSR-2027W04_Stage2_FXREG001_Report.md` (`14,478 B`): `f6b005d123db6be6e7b6b2268f45cdcc96cbfd5d67f497591810381ad5679051`
  - `stage2_fxreg001_ablation_and_capital_gsr_2027w04.csv` (`6,641 B`): `a8851ee16a3fb9e96e21d01163af1a81c08b52a5f3155eff5eecf2d2efc83010`
  - `stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv` (`11,012 B`): `2d63d88022e3c35655bb19a6fa17ac1e7a7ae618e16d5302546f2a1e23f6961b`
  - `stage2_fxreg001_portfolio_and_streaks_dd_gsr_2027w04.csv` (`20,492 B`): `bce11e3a8c7b6286e28fcec980549a2fa5c07766093183821c71bd73fee49a8f`
  - `test_stage1_gsr_fxreg_001.py` (`21,078 B`): `8d49feffb8a547c210328c233d8ce5475321af02fb28ef6dd73ab476bbc77dfc`
  - `test_stage2_gsr_fxreg_001.py` (`12,408 B`): `6600f0b233a29d71e6ef554bbc36099a17aca3f6a7c4ce0106274890bfdfecf3`
- ローカルSSD専用台帳・トレード明細（Git/Drive厳格除外・照合記録のみ）:
  - `is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet` (`480,921 B`): `feb1572b07e894fb6528893c5d2965398742a4c678687a28a05ff56a8e0e6c79`
  - `is_2015_2021_opportunity_ledger_gsr_fxreg_001.csv` (`1,611,858 B`): `efb9b3d1d1c4bf1d6038205cd3a6713c7b0d94cf5774fc6c1cff9faf2e51450c`
  - `is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet` (`364,555 B`): `0298221bf8ec6e919eb8a6bc45c99fc008e1d394e14e71ea2f1ef37df8f05f7b`

<!-- RESEARCH_TRACE_END -->
