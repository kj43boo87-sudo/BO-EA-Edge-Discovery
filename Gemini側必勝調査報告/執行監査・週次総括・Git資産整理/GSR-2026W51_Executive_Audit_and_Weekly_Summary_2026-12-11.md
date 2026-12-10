# GSR-2026W51 週次統合総括書（GSR-LDNFIX-002 One-Shot OOS 正式棄却・永久凍結および週次執行監査）

🏷️ [TRACE: GSR-202612-W2-FRI | 正式棄却・永久凍結（REJECTED：GSR-LDNFIX-002 One-Shot OOS FAIL） | GSR-2026W51 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-202612-W2-WED; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; spark_audit_handover_manifest_gsr_2026w51.json
record_id: GSR-202612-W2-FRI
session_title: GSR-2026W51 週次統合総括書（2026-12-11）
case_id: GSR-202612-W2-FRI
decision: REJECTED
oos_locked: false
-->

- **作成日**: 2026-12-11 (JST)
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **単一正本基準**: `2026-12-09 19:19:09 JST` ローカル517MB生M1（OOS 2022–2026 One-Shot開封）完全実測版（`LOCAL_OOS_517MB_FULL_VERIFIED`）。※05:55 JST時点のクラウド版（`CLOUD_GATE1_AND_COVARIATE_SHIFT_VERIFIED__OOS_OUTCOMES_PENDING_LOCAL_517MB_RUN`）は旧版として無効化し、19:19 JST版のみを採用。
- **Aegis（Spark）独立監査**: `unknown`（Google Drive第2・第3工程フォルダ上にW51 Spark監査ログ未確認）

## 1. 主要実測値サマリー（One-Shot OOS 2022–2026 / Payoff 1.85 / BE 54.054054% / 同値LOSE）

| 評価軸 / スライス | $n$ | +0.1p 勝率 / EV | +0.1p $\text{CLB}_{97.5\%,t}$ ($t$) | +0.2p 勝率 ($\text{CLB}_t$) | +0.3p 勝率 ($\text{CLB}_t$) | 中央値 | 備考 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **Scheme 1: `EURUSD_ALL_POOLED`** | **728** | **55.7692%** / +0.0317 | **-0.040245** (+0.8655) | **53.8462%** (-0.0739) | **52.1978%** (-0.1071) | **+0.60p** | **一次主契約（Gate 2/3/5 FAIL）** |
| └ EURUSD `BST` / `GMT` | 429 / 299 | 53.38% / 59.20% | -0.1024 / -0.0179 | 51.52% / 57.19% | 49.42% / 56.19% | +0.30p / +0.80p | BSTがBE割れ・GMTもCLB負 |
| └ EURUSD `BUY` / `SELL` | 353 / 375 | 54.96% / 56.53% | -0.0819 / -0.0557 | 54.11% / 53.60% | 52.12% / 52.27% | +0.60p / +0.60p | 両方向ともCLB負 |
| └ EURUSD 年次 `2022`〜`2026` | 140/151/153/167/117 | 57.1/59.6/56.9/**50.3**/55.6% | 全年負（-0.031〜-0.237） | 55.0/59.6/53.6/49.1/52.1% | 52.9/58.3/51.0/47.9/51.3% | +0.20〜+0.95p | 2025年が最悪（-11,600円） |
| └ EURUSD `w_twap_5m` Q1–Q4 | 360/205/104/59 | 53.9/51.2/64.4/**67.8%** | Q1-3負 / Q4 +0.0354 | 51.4/49.3/63.5/67.8% | 50.3/47.8/58.7/67.8% | +0.20〜+2.00p | ISと順位完全反転（Q4比率8.1%へ激減） |
| └ EURUSD `wick_rejection` (NONE/PURE/WEAK) | 271/253/204 | 57.6/**51.4**/58.8% | 全区分負 | 56.1/49.8/55.9% | 54.2/48.6/53.9% | +0.9/+0.2/+0.75p | PURE_STRONGがBE割れ |
| **Scheme 4: 2通貨リスク平価** | **957** | EV **+0.011991** | **-0.046870** (+0.3998) | EV -0.0093 (-0.0670) | EV -0.0315 (-0.0905) | — | **副次契約（DD 35.83%・CLB負）** |
| Reference: `GBPUSD_ALL_POOLED` | 711 | 53.4459% / -0.0113 | -0.083624 (-0.3052) | 53.0239% (-0.0918) | 52.4613% (-0.1019) | +0.70p | 参考枠（BE割れ・CLB負） |

## 2. プログラム資産・ドキュメント 4段階確認区分（`GSR-2026W51`）

| ファイル名 | 確認区分 | 確定SHA256 | 備考・整合性監査 |
| :--- | :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | **現行版確認済み** | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | ガバナンス正本 |
| `profile_market_structure_gsr_2026w51_v1_0.py` | **実行確認済み** | `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0` | 第1工程スクリプト（33,731 B） |
| `stage1_to_stage2_handover_manifest_gsr_2026w51.json` | **現行版確認済み** | `5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728` | 第1工程マニフェスト（9,705 B） |
| `exclusions_log_gsr_2026w51.csv` | **実行確認済み** | `f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577` | 除外監査ログ（12行） |
| `gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py` | **静的確認済み（※版差注記）** | Drive版: `32287f21320bc14b28b4910ac739c4c31cf6efa3582909cf467b9c50beec8f17` / JSON記録版: `011298bbf7f3a29c98069bdf9a54a44806919e54ce9daa3538ff0621ec18582f` | Driveルート版（05:50）とローカル実行版（19:19）にSHA256差分あり。ローカル実行版を正本ディレクトリへ同期要。 |
| `oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv` | **実行確認済み** | `9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43` | 第2工程 集計CSV（924 B） |
| `oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv` | **実行確認済み** | `8a3f004603ac4e30996dd48bb154c5111214c49b2cd069a85abea39e8e034976` | 第2工程 非累積分解CSV（9,536 B） |
| `spark_audit_handover_manifest_gsr_2026w51.json` | **現行版確認済み** | `f8a377f0ef4e58c8a716ec52453a5475b006610c7df14540eb6f5bb74bfbd152` | `6,363 B` 単一正本（`19:19:09 JST`） |
| `GSR_LDNFIX_002.mq4` / Antigravity実装 | **未作成（永久凍結）** | — | Gate 2/3/5 FAILにより実装中止 |

## 3. 構造的敗因の総括（WMR 5分窓位相ズレ＆レジーム非定常性）

1. **ISとOOSの決定的な乖離**: IS（2015–2021）で `+0.1p` 勝率 `60.78%`（$	ext{CLB}_t=+0.0702$）・最大DD `8.95%` を記録した `GSR-LDNFIX-002` は、OOS（2022–2026）では勝率 `55.77%`・$	ext{CLB}_t=-0.0402$・ピークDD `29.62%`（`+0.2p` でBE割れ `53.85%`）へと失速した。
2. **「16:00:00固定進入」の限界**: WMR 5分窓（`15:57:30–16:02:30`）の後半3分（`16:02–16:05`）に反転が集中する位相構造自体はOOSでも再現した（EURUSD 前半2分中央値 `+0.10p` vs 後半3分 `+0.55p`）が、ボラティリティ低下（`pre_15m_range` `-12.4%`, `w_twap_5m` `-21.1%`）により前半2分での押し目・反転余地がスプレッドを賄えなくなった。
3. **次週への規律**: W51 OOSを用いた後付けの条件変更（`16:02` 遅延や `GMT` フィルタ等）は厳禁とし、`GSR-LDNFIX-002` を永久凍結した上で、次週 `GSR-2026W52` では **v1.3物理分離ガバナンス（IS専用CSV／OOS専用CSVの完全物理分離）** の下、別時間帯・別マイクロ構造の完全新規仮説を IS（2015–2021）でゼロから探索する。

<!-- RESEARCH_TRACE_END -->
