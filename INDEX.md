# BO-EA-Edge-Discovery 正本資産台帳（INDEX.md — GSR-2027W02 最終確定版）

- **最終更新日**: 2026-12-25 (JST)（ローカル確定同期: 2026-12-26 JST）
- **更新レコード**: `GSR-202612-W5-FRI`（`GSR-2027W02` / `GSR-2027W02-S3-CLOSE`: **`GSR-LIQSHIFT-001` ＆ `GSR-EVTOPEN-001` 両候補 `REJECTED`・永久凍結確定** — Aegis 一括独立監査 `GSR-202701-W1-SPARK` 正式受入・ローカル SHA-256 25/25 照合完遂・次週 `GSR-2027W03` `FX_EXPANSION` `GSR-FXSES-001` へ正式転換）
- **M1 Pro ローカルGit正本**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w02-stage3-close`・`main 2b7302a` 非改変）
- **OOS保護状態**: `oos_locked=True` / `oos_rows_inspected=0`（**`AUDJPY` 2022–2026 100% 未開封 OOS** を含む全2022年以降OOS無傷ロック維持）
- **永久除外リスト（再検証・単純符号反転・事後フィルター・局所スパイク／多重検定ノイズ救済厳禁）**:
  - W46–W47: `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`
  - W49–W51: `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了）
  - W52: `GSR-VOLBRK-001`（全3通貨 `REJECT`・単純符号反転禁止）
  - 2027W01: `GSR-CROSSLL-001`（AUDJPY 5分BO `REJECT`）, `GSR-FXVOL-001`（M15 FX 圧縮-SLパラドックス `REJECT`）
  - **2027W02**: **`GSR-LIQSHIFT-001`**（全3通貨5分BO `REJECT`・36対策効率比 `0.919〜1.078`・符号反転/事後フィルター救済禁止）, **`GSR-EVTOPEN-001`**（未踏4イベント72系列 `0/72` `REJECT`・局所スパイク/`M=24`ノイズ救済禁止）
- **Git / Drive 除外対象（厳守）**: 生M1/TICK CSV、`*.parquet`、`*opportunity_ledger*.csv`、全行勝敗CSV、500KB超未承認データ、`_DEPRECATED_*`、`_archived_*`、`* (*).*`、ZIP、`.gdoc`

---

## 1. ガバナンス・統括ドキュメント（`00_Project_Control`）

| ファイル名 | 確認区分 | SHA256 | 用途・状態 |
| :--- | :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | 現行版確認済み | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | 総監督ガバナンス規定 v1.2 |
| `GSR-2027W02_decision.md` | 現行版確認済み | `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede` | **W02 総監督最終裁定書（両候補 `REJECTED`・永久凍結）** |
| `GSR-2027W02_Executive_Audit_and_Weekly_Summary_2026-12-25.md` | 現行版確認済み | `f00645bd32c33f104ef7720f64b0ab5eab941f9e1083634d55426ed2a19f2124` | **W02 週次統合総括書（4本柱統括・5分BO限界・W03転換）** |
| `GSR-202612-W5-FRI_Stage3_to_Next_Monday_Stage1_Handover.md` | 現行版確認済み | `acc48effc594dc519aabd19cf4b4a52c165ed957f09cd6bf8fccaca5a3682dc8` | **`GSR-2027W03` (`GSR-FXSES-001`) 引き継ぎ書（3拠点単一SHA256）** |
| `GSR-2027W02_SHA256_MANIFEST.txt` | 実行確認済み | `c4958186311f606f04fe58d63e5c1e061ee672d0699f134ef44a76f0da238d67` | W02 ローカルSHA-256全件照合マニフェスト（Spark透明性充足・テキスト版） |
| `GSR-2027W02_SHA256_MANIFEST.json` | 実行確認済み | `dc0e63140f968ae7bbf9f575a95e7b5bfc7a61b0f0ce7554fae6f560a4262e1a` | W02 ローカルSHA-256全件照合マニフェスト（厳格JSON版） |
| `01_過去棄却ログ・失敗事例集.md` | 現行版確認済み | `ba05d0e372737dd4c504a237b1c1861fae1a2c0c91fa6d8679179cb2497e3a5a` | 過去棄却・永久凍結リスト（W01・W02 反映済） |
| `GSR-2027W01_decision.md` | アーカイブ確認済み | `aca631a84c9a761935c018f7585f930fac18f185b537de20106a1945939493c9` | W01 最終裁定書（アーカイブ） |
| `GSR-202612-W4-FRI_Stage3_to_Next_Monday_Stage1_Handover.md` | アーカイブ確認済み | `80caee264ef63ac53982996b74af18ec71b67c9ec7bd9104f843fa04903d6240` | W01→W02 引き継ぎ書（アーカイブ） |
| `GSR-2026W52_decision.md` | アーカイブ確認済み | `94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170` | W52 最終裁定書（アーカイブ） |
| `GSR-2026W51_decision.md` | アーカイブ確認済み | `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551` | W51 最終裁定書（アーカイブ） |

---

## 2. 凍結済み共通監査基盤（`gsr_audit_core v1.0.0` ＆ IS専用 Parquet v1.3 — 0バイト非改変）

| 区分 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| SSD マニフェスト | `C:\GSR_EdgeDiscovery\data\parquet_is\parquet_is_manifest.json` (v1.3) | 照合確認済み | `de7655d2f2db250f73d4176b7ec63a6d7e3f1349f5700715212cdb07672e09f7` |
| 凍結コア | `gsr_audit_core/__init__.py` | 0バイト非改変 | `a3b2622e536c9d054252eda52a9b7c9f9d4783941646502e0a4fe2dbc8d49e45` |
| 凍結コア | `gsr_audit_core/contracts.py` | 0バイト非改変 | `81525705c0ac8842b04dc18a8ae9258e9ed38c3c998c21e1d6d29a9601096bcf` |
| 凍結コア | `gsr_audit_core/stats_engine.py` | 0バイト非改変 | `aca4ed3841df35bfb3167e1510e3574ece0f3f03dfd59e1dbf1aea1f5a8b6dbd` |
| 凍結コア | `gsr_audit_core/stress_tests.py` | 0バイト非改変 | `1800a2ca848f69d338cd65ade85b84fba0a9cffcb1d648b3a9104a68df7f6957` |
| 凍結コア | `gsr_audit_core/capital_sim.py` | 0バイト非改変 | `ed3193294dcd168d1630a37d8ce37d336d8a948bb772dc027aae47ee1f201244` |
| 凍結コア | `gsr_audit_core/integrity.py` | 0バイト非改変 | `f01dd6fcf7d286fe39e7d6455a5949cfecefdea75fe4d9f069de32b82ef706fa` |
| 凍結コア | `gsr_audit_core/resource_guard.py` | 0バイト非改変 | `edc2d88a97ff0850ff1657fd638acd16964572bada0604f6779c60d8413e602f` |
| 凍結ビルダー | `tools/build_is_parquet_cache.py` | 0バイト非改変 | `3ba151e4a68319c431616d5c4e93c28c3af4be79bb086ccbb6b31edb1b821e6e` |

---

## 3. `GSR-2027W02` 確定正本資産（`EXECUTED_LOCAL_M1_PRO` / `oos_locked=True` / 全55テスト PASS）

### 3.1 Aegis（Spark）一括独立監査正本

| 区分 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| Spark 独立監査 | `research/gsr_2027w02/GSR-202701-W1-SPARK.md` | 現行版確認済み | `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d` |

### 3.2 候補1：`GSR-LIQSHIFT-001`（Stage 1 / Stage 2 / 負け局所フォレンジック診断）

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w02/stage1_profile_gsr_liqshift_001.py` | 実行確認済み | `7cde49522da952f99d0a85ee88c9758d52e44a898ea9bf0cf1500090c7dc261e` |
| 第1工程 | `research/gsr_2027w02/stage1_to_stage2_handover_manifest_gsr_2027w02.json` | 現行版確認済み | `273b9e4dd3bd3135f4a46fd5abb5f691fc3fa123ec67cf341a1809d7988e7924` |
| 第1工程 | `research/gsr_2027w02/GSR-2027W02_Stage1_Profile_Report.md` | 現行版確認済み | `c8a97356cc43e83d58d2b3787cb59102f130594980e7177250a48cd30d90182d` |
| 第2工程 | `research/gsr_2027w02/stage2_evaluate_gsr_liqshift_001.py` | 実行確認済み | `2326d97c3badb0d92aebbe5726e50521af56e7fb4f506d81fb877dc5d15abaef` |
| 第2工程 | `research/gsr_2027w02/stage2_results_summary_gsr_2027w02.json` | 実行確認済み | `bd7c64aa02bb179e45b9ae44c4b3b2906680661ab7f5f25957b8801a1de82875` |
| 第2工程 | `research/gsr_2027w02/spark_audit_handover_manifest_gsr_2027w02.json` | 現行版確認済み | `61bc1fdc3ddfc0eeea3689ebe7f28ca5e0d06586ab35f5716c509a93cf2ee6b2` |
| 第2工程 | `research/gsr_2027w02/GSR-2027W02_Stage2_LIQSHIFT001_Report.md` | 現行版確認済み | `c96963f24f9b97a29c166e07065c17ce68a162b92790a548140fd0662730b5d3` |
| 第2工程 | `research/gsr_2027w02/stage2_192cell_plateau_gsr_2027w02.csv` | 実行確認済み | `6486d8507371719da30704d7f458afb2ce70f50edc7211a9dfd3f19cf3a01929` |
| 第2工程 | `research/gsr_2027w02/stage2_disjoint_marginals_wf_gsr_2027w02.csv` | 実行確認済み | `a1613810389c7503283e64975f71187a1819a31e6b9de3c2752a96523a260944` |
| 第2工程 | `research/gsr_2027w02/stage2_friction_and_capital_gsr_2027w02.csv` | 実行確認済み | `52d283ee077ddfeeb7511c4cc995617b8a1d90ca27257d08b0c878e6c45f3db7` |
| 診断専用 | `research/gsr_2027w02/diag_loss_forensics_gsr_liqshift_001.py` | 実行確認済み | `7ba88c9ff61007e281bcb9632c342d447eaf7b2e5c9c966a1f3882ae159f8d4e` |
| 診断専用 | `research/gsr_2027w02/diag_loss_forensics_summary_gsr_2027w02.json` | 実行確認済み | `1332a714291f6f20085e86e8f6d63cd7d37ef00ddee9894d3e1c241e0726faed` |
| 診断専用 | `research/gsr_2027w02/GSR-2027W02_Diag_Loss_Forensics_Report.md` | 現行版確認済み | `8053cdab519f3eb10dba42e46692c75760c396b7e12d0cf37ff156a69534ac92` |
| 診断専用 | `research/gsr_2027w02/diag_loss_taxonomy_and_timedecay_gsr_2027w02.csv` | 実行確認済み | `afc6dfaf7718717f5a56a7e91c7d7d4f48f3c4a17d8661491fecff39ddeb0c59` |
| 診断専用 | `research/gsr_2027w02/diag_loss_countermeasures_matrix_gsr_2027w02.csv` | 実行確認済み | `0eaaed7896f827b0d16e7bcab01ed2554dfb46c09d3b395260fa27922147d605` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet` | 記録のみ（Git/Drive除外） | `eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd` |

### 3.3 候補2：`GSR-EVTOPEN-001`（Stage 1 / Stage 2）＆ `TASK_A` 過去 IS 17系列詳細エクスポート

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w02/stage1_profile_gsr_evtopen_001.py` | 実行確認済み | `2b28ceb95f164d1434ce75daa406798186c37951ac712642306460ccf2c882cc` |
| 第1工程 | `research/gsr_2027w02/stage1_to_stage2_handover_manifest_gsr_evtopen_001.json` | 現行版確認済み | `9c8fa35fdee4015e0efd4a6f19d504d618b7278fed9e1160d292232945248479` |
| 第1工程 | `research/gsr_2027w02/GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md` | 現行版確認済み | `9b18e739804a026c55543998f5ffe2215833d4f1d4ca7762c36c95d55a6c58db` |
| 第2工程 | `research/gsr_2027w02/stage2_evaluate_gsr_evtopen_001.py` | 実行確認済み | `aa72c6fee5e8836a99f6f52f8f362d6f0be993c8b06f788f9976abfbf8009cc0` |
| 第2工程 | `research/gsr_2027w02/stage2_results_summary_gsr_evtopen_001.json` | 実行確認済み | `bc335d474d5cd8311fe5f315efcaf8beaef602c8e1b8e968d20abf367d06f3ca` |
| 第2工程 | `research/gsr_2027w02/spark_audit_handover_manifest_gsr_evtopen_001.json` | 現行版確認済み | `e2292d27d5bda02fcb113be86ca192b688e790786c8f72db1bcf3c3e8e43f8ea` |
| 第2工程 | `research/gsr_2027w02/GSR-2027W02_Stage2_EVTOPEN001_Report.md` | 現行版確認済み | `d019fc5fb374873f72cdff77719acf41a08c291998fb29cf1c40045ccaadb457` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_matrix_and_capital_gsr_2027w02.csv` | 実行確認済み | `f8f34ee5d717622d553d20872d7dd07c36e3a837596a5193c523d724ad5922ad` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_9cell_and_marginals_gsr_2027w02.csv` | 実行確認済み | `33872a299fc012bae7c29f535fb3cd797a0a96de3f679923736c2df551ec71ac` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_phase_and_streaks_dd_gsr_2027w02.csv` | 実行確認済み | `2270683a592e1e40a73b1686aa158f23cf85999d22fa9640f1e6f10bc243881e` |
| TASK_A | `tools/export_historical_detailed_stats_is.py` | 実行確認済み | `2bef6203e9398d05f067240518649f7c2b3744f812c3ca53fa2364be945a7176` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_detailed_stats_manifest_is.json` | 実行確認済み | `0a91981e564dea2b29a73ca376b39e720e0d8489a5fbb7c29778b399eb1f2103` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_monthly_winrates_is.csv` | 実行確認済み | `5972876764bded4c78adaef0c6f3e7f3a7d9cda9d3c5efbd63b01596004ed8b0` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_streak_histogram_is.csv` | 実行確認済み | `c5a3d5e0da5fc00f1929a5a694c1d740daa26cd6b36d65e106fa7ae6f1d2a74b` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_drawdown_points_is.csv` | 実行確認済み | `3564cb8e8b279dcfdce5ca623a4ae86998ccfd4db8b3068a7fac87effc58818c` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet` | 記録のみ（Git/Drive除外） | `a188a7dd0fbbc1c6cbdc3a4f48cbb30bd6a4296f7e17159a5f8748c3e9073c1d` |
