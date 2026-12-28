# BO-EA-Edge-Discovery 正本資産台帳（INDEX.md — GSR-2027W04 最終確定版）

- **最終更新日**: 2026-12-29 (JST)
- **更新レコード**: `GSR-202612-W5-TUE`（`GSR-2027W04` / `GSR-2027W04-S3-CLOSE`: **`GSR-FXREG-001` 分離裁定確定** — **`USDJPY` 系統 `REJECTED`・永久凍結（円クロス共通法則反証 `Cochran Q = 8.027 / I^2 = 87.5%`）** / **`AUDJPY` 系統 `CONDITIONAL_PASS_CANDIDATE`（オーナー方針A承認：次週 `GSR-2027W05` 限定 `M=1` 厳格 One-Shot OOS 進行承認）** — Aegis 独立監査 `GSR-202701-W3-SPARK` 正式受入・ローカル SHA-256 18/18 照合完遂・全75回帰テスト PASS）
- **M1 Pro ローカルGit正本**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w04-stage3-close`・`main fe0008d` 非改変・未 Push）
- **OOS保護状態**: `oos_locked=True` / `oos_rows_inspected=0`（W04 第3工程内 OOS 接触ゼロ。**`AUDJPY` 2022–2026 100% 未開封 OOS** は W04 `origin/main` マージ完了後の次週 `GSR-2027W05` 専用オーダーまで完全ロック維持）
- **永久除外リスト（再検証・単純符号反転・事後フィルター・`OUTSIDE`救済・局所スパイク／多重検定ノイズ救済厳禁）**:
  - W46–W47: `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`
  - W49–W51: `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了）
  - W52: `GSR-VOLBRK-001`（全3通貨 `REJECT`・単純符号反転禁止）
  - 2027W01: `GSR-CROSSLL-001`（AUDJPY 5分BO `REJECT`）, `GSR-FXVOL-001`（M15 FX 圧縮-SLパラドックス `REJECT`）
  - 2027W02: `GSR-LIQSHIFT-001`（全3通貨5分BO `REJECT`・36対策効率比 `0.919〜1.078`・符号反転/事後フィルター救済禁止）, `GSR-EVTOPEN-001`（未踏4イベント72系列 `0/72` `REJECT`・局所スパイク/`M=24`ノイズ救済禁止）
  - 2027W03: `GSR-FXSES-001`（50k FX M30アジアレンジブレイク12系統対称評価 `0/12` `REJECT`・`MID_60_90M / ATR14_H1 / 月曜` 事後フィルター救済禁止）
  - **2027W04**: **`GSR-FXREG-001 [USDJPY 系統]`**（`PRIMARY_PASS n=187`, `E[R]=-0.0955R`, `PF=0.810`, `CLB=-0.2671`, `delta_er=-0.1745R`, `Mode1 DD=26.48%`・円クロス共通法則反証 `Cochran Q=8.027 / I^2=87.5%`・ゲート反転/`OUTSIDE`救済・方向反転禁止。※`AUDJPY` 系統は凍結対象外・W05 `M=1` One-Shot OOS 進行）
- **Git / Drive 除外対象（厳守）**: 生M1/TICK CSV、`*.parquet`、`*opportunity_ledger*.csv`、全行勝敗CSV、500KB超未承認データ、`_DEPRECATED_*`、`_archived_*`、`* (*).*`、ZIP、`.gdoc`

---

## 1. ガバナンス・統括ドキュメント（`00_Project_Control`）

| ファイル名 | 確認区分 | SHA256 | 用途・状態 |
| :--- | :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | 現行版確認済み | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | 総監督ガバナンス規定 v1.2 |
| `GSR-2027W04_decision.md` | 現行版確認済み | `ac22047bf10fdd03383f7e4bf49a18b69ba20db83e418b39ef92bcfba4453f7c` | **W04 総監督最終裁定書（`USDJPY` 永久凍結 / `AUDJPY` 条件付きIS合格・方針A承認）** |
| `GSR-2027W04_Executive_Audit_and_Weekly_Summary_2026-12-29.md` | 現行版確認済み | `14cc2fcedcb314e1744ed1776881a9bb5852ff19209c245006f2c3a745084c42` | **W04 週次統合総括書（分離裁定・異質性反証・W05 One-Shot OOS 転換）** |
| `GSR-2027W04_Stage3_to_W05_Stage1_Handover.md` | 現行版確認済み | `0cea07675b0d167d3aa8e962108d6768d061a1f6807136a2562568972849abae` | **`GSR-2027W05` (`AUDJPY` 単独 `M=1` One-Shot OOS) 引き継ぎ書（3拠点5コピー単一SHA256）** |
| `GSR-2027W04_SHA256_MANIFEST.txt` | 実行確認済み | `0b98055b593e82e7172e0507b6fa60317db48e162dc5cb14fbf7f789b9f01c90` | W04 ローカルSHA-256全件照合マニフェスト（Spark透明性充足・テキスト版） |
| `GSR-2027W04_SHA256_MANIFEST.json` | 実行確認済み | `cbe08077734a1d3946d4a9dbdcea34c07d0d876572189417e8c4fbb9e57ca6e1` | W04 ローカルSHA-256全件照合マニフェスト（厳格JSON版） |
| `01_過去棄却ログ・失敗事例集.md` | 現行版確認済み | `c79bafc3ba6b91a5fa24acbe50dc7fb711f4ba7f505ddd8c5c3b8a077e9a4ee4` | 過去棄却・永久凍結リスト（W01・W02・W03・W04 `USDJPY` 反映済） |
| `GSR-2027W03_decision.md` | アーカイブ確認済み | `7ca2108cc0012f6619f9d258c3c5b5a8441c9ff6029f043827bab70aa64b96c8` | W03 総監督最終裁定書（アーカイブ） |
| `GSR-2027W03_Executive_Audit_and_Weekly_Summary_2026-12-26.md` | アーカイブ確認済み | `58a84d6ab4c125412ee19ab5fbb248ab3346396782d14c4b21c9b91541f45930` | W03 週次統合総括書（アーカイブ） |
| `GSR-2027W03_Stage3_to_W04_Stage1_Handover.md` | アーカイブ確認済み | `1a9cf76d28d0709914966bcda920f695579c516bc9655781a174acf03573b42a` | W03→W04 引き継ぎ書（アーカイブ） |
| `GSR-2027W03_SHA256_MANIFEST.txt` | アーカイブ確認済み | `af5d208b3f59ee284413e40405b7394a094e37e226b960b53a78a1d8e0235ded` | W03 SHA-256 マニフェスト（テキスト版） |
| `GSR-2027W03_SHA256_MANIFEST.json` | アーカイブ確認済み | `8de9f987c03b3b91a724e80e843e400d4bdbbae632ee8d7e68e1f1ee29a7b74c` | W03 SHA-256 マニフェスト（厳格JSON版） |
| `GSR-2027W02_decision.md` | アーカイブ確認済み | `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede` | W02 総監督最終裁定書（アーカイブ） |
| `GSR-2027W02_Executive_Audit_and_Weekly_Summary_2026-12-25.md` | アーカイブ確認済み | `f00645bd32c33f104ef7720f64b0ab5eab941f9e1083634d55426ed2a19f2124` | W02 週次統合総括書（アーカイブ） |
| `GSR-202612-W5-FRI_Stage3_to_Next_Monday_Stage1_Handover.md` | アーカイブ確認済み | `acc48effc594dc519aabd19cf4b4a52c165ed957f09cd6bf8fccaca5a3682dc8` | W02→W03 引き継ぎ書（アーカイブ） |
| `GSR-2027W02_SHA256_MANIFEST.txt` | アーカイブ確認済み | `c4958186311f606f04fe58d63e5c1e061ee672d0699f134ef44a76f0da238d67` | W02 SHA-256 マニフェスト（テキスト版） |
| `GSR-2027W02_SHA256_MANIFEST.json` | アーカイブ確認済み | `dc0e63140f968ae7bbf9f575a95e7b5bfc7a61b0f0ce7554fae6f560a4262e1a` | W02 SHA-256 マニフェスト（厳格JSON版） |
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

## 3. `GSR-2027W04` 確定正本資産（`EXECUTED_LOCAL_M1_PRO` / `oos_locked=True` / 全75テスト PASS）

### 3.1 Aegis（Spark）独立監査正本

| 区分 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| Spark 独立監査 | `research/gsr_2027w04/GSR-202701-W3-SPARK.md` | 現行版確認済み | `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64` |

### 3.2 `GSR-FXREG-001`（Stage 1 Pure Label-Free / Stage 2 Full-Tick Bid/Ask `M=2` & 2通貨50k 25x Portfolio / 単体テスト）

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w04/stage1_profile_gsr_fxreg_001.py` | 実行確認済み | `ea083d98b7eafacb0d45ae307f07d64b282c88f04e5094a1492e1bffa37b7ed6` |
| 第1工程 | `research/gsr_2027w04/stage1_to_stage2_handover_manifest_gsr_fxreg_001.json` | 現行版確認済み | `e26889f0b04896c05cbb1a6c87e2c538112e774af9e33900799c739e6e553eeb` |
| 第1工程 | `research/gsr_2027w04/GSR-2027W04_Stage1_FXREG001_Profile_Report.md` | 現行版確認済み | `28d48ba88042a73f8cf64f78346499a644d1f92f4fb40fd3a31b263b84049d30` |
| 第2工程 | `research/gsr_2027w04/stage2_evaluate_gsr_fxreg_001.py` | 実行確認済み | `24472b13bf4caf5204ba994f6049ccecafa5c7c542251b5f906780cc1ed1186b` |
| 第2工程 | `research/gsr_2027w04/stage2_results_summary_gsr_fxreg_001.json` | 実行確認済み | `6f7b88c03f925280f1e0ca9743c4ad9d66d059e35bcc90847b3d4d438e654098` |
| 第2工程 | `research/gsr_2027w04/spark_audit_handover_manifest_gsr_fxreg_001.json` | 現行版確認済み | `e34a978506d32a9dbe2d487412e210a222aefdf197d1dae372a33ba07597e7ee` |
| 第2工程 | `research/gsr_2027w04/GSR-2027W04_Stage2_FXREG001_Report.md` | 現行版確認済み | `f6b005d123db6be6e7b6b2268f45cdcc96cbfd5d67f497591810381ad5679051` |
| 第2工程 | `research/gsr_2027w04/stage2_fxreg001_ablation_and_capital_gsr_2027w04.csv` | 実行確認済み | `a8851ee16a3fb9e96e21d01163af1a81c08b52a5f3155eff5eecf2d2efc83010` |
| 第2工程 | `research/gsr_2027w04/stage2_fxreg001_9cell_yearly_dow_gsr_2027w04.csv` | 実行確認済み | `2d63d88022e3c35655bb19a6fa17ac1e7a7ae618e16d5302546f2a1e23f6961b` |
| 第2工程 | `research/gsr_2027w04/stage2_fxreg001_portfolio_and_streaks_dd_gsr_2027w04.csv` | 実行確認済み | `bce11e3a8c7b6286e28fcec980549a2fa5c07766093183821c71bd73fee49a8f` |
| テスト | `tests/test_stage1_gsr_fxreg_001.py` | 実行確認済み | `8d49feffb8a547c210328c233d8ce5475321af02fb28ef6dd73ab476bbc77dfc` |
| テスト | `tests/test_stage2_gsr_fxreg_001.py` | 実行確認済み | `6600f0b233a29d71e6ef554bbc36099a17aca3f6a7c4ce0106274890bfdfecf3` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_fxreg_001.parquet` | 記録のみ（Git/Drive除外） | `feb1572b07e894fb6528893c5d2965398742a4c678687a28a05ff56a8e0e6c79` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_fxreg_001.csv` | 記録のみ（Git/Drive除外） | `efb9b3d1d1c4bf1d6038205cd3a6713c7b0d94cf5774fc6c1cff9faf2e51450c` |
| SSD専用 | `is_2015_2021_stage2_trade_outcomes_gsr_fxreg_001.parquet` | 記録のみ（Git/Drive除外） | `0298221bf8ec6e919eb8a6bc45c99fc008e1d394e14e71ea2f1ef37df8f05f7b` |

---

## 4. `GSR-2027W03` 確定正本資産（アーカイブ済・`oos_locked=True` / 全65テスト PASS）

### 4.1 Aegis（Spark）独立監査正本

| 区分 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| Spark 独立監査 | `research/gsr_2027w03/GSR-202701-W2-SPARK.md` | アーカイブ確認済み | `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b` |

### 4.2 `GSR-FXSES-001`（Stage 1 Pure Label-Free / Stage 2 Full-Tick Bid/Ask & 50k 25x Portfolio / 単体テスト）

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w03/stage1_profile_gsr_fxses_001.py` | 実行確認済み | `a0c2d4f6e4bf5624eee2e82296d1bfbbc9d52bedf1177b42f54d313cbadc574b` |
| 第1工程 | `research/gsr_2027w03/stage1_to_stage2_handover_manifest_gsr_fxses_001.json` | アーカイブ確認済み | `6253f08ee3e12ea813702547ab0b846631cabb4d96a791cda864dfb15457d90b` |
| 第1工程 | `research/gsr_2027w03/GSR-2027W03_Stage1_FXSES001_Profile_Report.md` | アーカイブ確認済み | `e20caed2cb6f4afc41de4d46b6c30ec98567a2d40dad65407a80af3df129de8e` |
| 第2工程 | `research/gsr_2027w03/stage2_evaluate_gsr_fxses_001.py` | 実行確認済み | `facb6995110f469a665845e5d6eed5d151ae69c19cdc74a7b0e43833ecf9a3c1` |
| 第2工程 | `research/gsr_2027w03/stage2_results_summary_gsr_fxses_001.json` | 実行確認済み | `337524aba2b20635f5b30ccf0063e5a7d549aca6c92ea4e629f0ae91cd817b88` |
| 第2工程 | `research/gsr_2027w03/spark_audit_handover_manifest_gsr_fxses_001.json` | アーカイブ確認済み | `4ec08d8453e6e5cc26c9ded5bab9a1c40d3cf9f13ef075537ac1c9e3f9903134` |
| 第2工程 | `research/gsr_2027w03/GSR-2027W03_Stage2_FXSES001_Report.md` | アーカイブ確認済み | `76a707b1a40ade8c64bef7c9b0e3a8bc76729bb7116274ecad0b02eee59f824b` |
| 第2工程 | `research/gsr_2027w03/stage2_fxses001_matrix_and_capital_gsr_2027w03.csv` | 実行確認済み | `07c1c0c2f84542ca83a1434925ee173eab1a02824fd4826a7f623356292605a9` |
| 第2工程 | `research/gsr_2027w03/stage2_fxses001_9cell_and_marginals_gsr_2027w03.csv` | 実行確認済み | `c28ebe8fe287ef5185d2a0dcf0459a636f45096de6f644a509c80fa1655d9c6c` |
| 第2工程 | `research/gsr_2027w03/stage2_fxses001_portfolio_and_streaks_dd_gsr_2027w03.csv` | 実行確認済み | `7c990a318ab25192ab0804e1e8938f35d971e25db3e6c0744187aecbcc27547f` |
| テスト | `tests/test_stage1_gsr_fxses_001.py` | 実行確認済み | `23ee92e51f88ec864b8457be8d5ba3fcf9f43e5394a1364432538eb034de3253` |
| テスト | `tests/test_stage2_gsr_fxses_001.py` | 実行確認済み | `d2025b88141ed8f1b05f8b452a1fe586c8c25b7f44efb9c49a0769aa36c6e1fc` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_fxses_001.parquet` | 記録のみ（Git/Drive除外） | `d960c216ae4cb0a4b539ca5ccf3570f85b1a551aaa403c52f37e89664c198797` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_fxses_001.csv` | 記録のみ（Git/Drive除外） | `0489e55f1db7b7803d6a65097113452cfc022e6a9627d289922550ade5ed4f7f` |
| SSD専用 | `is_2015_2021_stage2_trade_outcomes_gsr_fxses_001.parquet` | 記録のみ（Git/Drive除外） | `7845fa5d0eaf6d12db909da3972f5f23f81cd56518a08594ced510b8edd1ed99` |

---

## 5. `GSR-2027W02` 確定正本資産（アーカイブ済・`oos_locked=True` / 全55テスト PASS）

### 5.1 Aegis（Spark）一括独立監査正本

| 区分 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| Spark 独立監査 | `research/gsr_2027w02/GSR-202701-W1-SPARK.md` | アーカイブ確認済み | `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d` |

### 5.2 候補1：`GSR-LIQSHIFT-001`（Stage 1 / Stage 2 / 負け局所フォレンジック診断）

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w02/stage1_profile_gsr_liqshift_001.py` | 実行確認済み | `7cde49522da952f99d0a85ee88c9758d52e44a898ea9bf0cf1500090c7dc261e` |
| 第1工程 | `research/gsr_2027w02/stage1_to_stage2_handover_manifest_gsr_2027w02.json` | アーカイブ確認済み | `273b9e4dd3bd3135f4a46fd5abb5f691fc3fa123ec67cf341a1809d7988e7924` |
| 第1工程 | `research/gsr_2027w02/GSR-2027W02_Stage1_Profile_Report.md` | アーカイブ確認済み | `c8a97356cc43e83d58d2b3787cb59102f130594980e7177250a48cd30d90182d` |
| 第2工程 | `research/gsr_2027w02/stage2_evaluate_gsr_liqshift_001.py` | 実行確認済み | `2326d97c3badb0d92aebbe5726e50521af56e7fb4f506d81fb877dc5d15abaef` |
| 第2工程 | `research/gsr_2027w02/stage2_results_summary_gsr_2027w02.json` | 実行確認済み | `bd7c64aa02bb179e45b9ae44c4b3b2906680661ab7f5f25957b8801a1de82875` |
| 第2工程 | `research/gsr_2027w02/spark_audit_handover_manifest_gsr_2027w02.json` | アーカイブ確認済み | `61bc1fdc3ddfc0eeea3689ebe7f28ca5e0d06586ab35f5716c509a93cf2ee6b2` |
| 第2工程 | `research/gsr_2027w02/GSR-2027W02_Stage2_LIQSHIFT001_Report.md` | アーカイブ確認済み | `c96963f24f9b97a29c166e07065c17ce68a162b92790a548140fd0662730b5d3` |
| 第2工程 | `research/gsr_2027w02/stage2_192cell_plateau_gsr_2027w02.csv` | 実行確認済み | `6486d8507371719da30704d7f458afb2ce70f50edc7211a9dfd3f19cf3a01929` |
| 第2工程 | `research/gsr_2027w02/stage2_disjoint_marginals_wf_gsr_2027w02.csv` | 実行確認済み | `a1613810389c7503283e64975f71187a1819a31e6b9de3c2752a96523a260944` |
| 第2工程 | `research/gsr_2027w02/stage2_friction_and_capital_gsr_2027w02.csv` | 実行確認済み | `52d283ee077ddfeeb7511c4cc995617b8a1d90ca27257d08b0c878e6c45f3db7` |
| 診断専用 | `research/gsr_2027w02/diag_loss_forensics_gsr_liqshift_001.py` | 実行確認済み | `7ba88c9ff61007e281bcb9632c342d447eaf7b2e5c9c966a1f3882ae159f8d4e` |
| 診断専用 | `research/gsr_2027w02/diag_loss_forensics_summary_gsr_2027w02.json` | 実行確認済み | `1332a714291f6f20085e86e8f6d63cd7d37ef00ddee9894d3e1c241e0726faed` |
| 診断専用 | `research/gsr_2027w02/GSR-2027W02_Diag_Loss_Forensics_Report.md` | アーカイブ確認済み | `8053cdab519f3eb10dba42e46692c75760c396b7e12d0cf37ff156a69534ac92` |
| 診断専用 | `research/gsr_2027w02/diag_loss_taxonomy_and_timedecay_gsr_2027w02.csv` | 実行確認済み | `afc6dfaf7718717f5a56a7e91c7d7d4f48f3c4a17d8661491fecff39ddeb0c59` |
| 診断専用 | `research/gsr_2027w02/diag_loss_countermeasures_matrix_gsr_2027w02.csv` | 実行確認済み | `0eaaed7896f827b0d16e7bcab01ed2554dfb46c09d3b395260fa27922147d605` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_liqshift_001.parquet` | 記録のみ（Git/Drive除外） | `eef628a56e5144378118e0e660c5c76f38331ae4c69173806416a3e8df150fcd` |

### 5.3 候補2：`GSR-EVTOPEN-001`（Stage 1 / Stage 2）＆ `TASK_A` 過去 IS 17系列詳細エクスポート

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `research/gsr_2027w02/stage1_profile_gsr_evtopen_001.py` | 実行確認済み | `2b28ceb95f164d1434ce75daa406798186c37951ac712642306460ccf2c882cc` |
| 第1工程 | `research/gsr_2027w02/stage1_to_stage2_handover_manifest_gsr_evtopen_001.json` | アーカイブ確認済み | `9c8fa35fdee4015e0efd4a6f19d504d618b7278fed9e1160d292232945248479` |
| 第1工程 | `research/gsr_2027w02/GSR-2027W02_Stage1_EVTOPEN001_Profile_Report.md` | アーカイブ確認済み | `9b18e739804a026c55543998f5ffe2215833d4f1d4ca7762c36c95d55a6c58db` |
| 第2工程 | `research/gsr_2027w02/stage2_evaluate_gsr_evtopen_001.py` | 実行確認済み | `aa72c6fee5e8836a99f6f52f8f362d6f0be993c8b06f788f9976abfbf8009cc0` |
| 第2工程 | `research/gsr_2027w02/stage2_results_summary_gsr_evtopen_001.json` | 実行確認済み | `bc335d474d5cd8311fe5f315efcaf8beaef602c8e1b8e968d20abf367d06f3ca` |
| 第2工程 | `research/gsr_2027w02/spark_audit_handover_manifest_gsr_evtopen_001.json` | アーカイブ確認済み | `e2292d27d5bda02fcb113be86ca192b688e790786c8f72db1bcf3c3e8e43f8ea` |
| 第2工程 | `research/gsr_2027w02/GSR-2027W02_Stage2_EVTOPEN001_Report.md` | アーカイブ確認済み | `d019fc5fb374873f72cdff77719acf41a08c291998fb29cf1c40045ccaadb457` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_matrix_and_capital_gsr_2027w02.csv` | 実行確認済み | `f8f34ee5d717622d553d20872d7dd07c36e3a837596a5193c523d724ad5922ad` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_9cell_and_marginals_gsr_2027w02.csv` | 実行確認済み | `33872a299fc012bae7c29f535fb3cd797a0a96de3f679923736c2df551ec71ac` |
| 第2工程 | `research/gsr_2027w02/stage2_evtopen001_phase_and_streaks_dd_gsr_2027w02.csv` | 実行確認済み | `2270683a592e1e40a73b1686aa158f23cf85999d22fa9640f1e6f10bc243881e` |
| TASK_A | `tools/export_historical_detailed_stats_is.py` | 実行確認済み | `2bef6203e9398d05f067240518649f7c2b3744f812c3ca53fa2364be945a7176` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_detailed_stats_manifest_is.json` | 実行確認済み | `0a91981e564dea2b29a73ca376b39e720e0d8489a5fbb7c29778b399eb1f2103` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_monthly_winrates_is.csv` | 実行確認済み | `5972876764bded4c78adaef0c6f3e7f3a7d9cda9d3c5efbd63b01596004ed8b0` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_streak_histogram_is.csv` | 実行確認済み | `c5a3d5e0da5fc00f1929a5a694c1d740daa26cd6b36d65e106fa7ae6f1d2a74b` |
| TASK_A | `research/gsr_2027w02/historical_ledger_exports/historical_drawdown_points_is.csv` | 実行確認済み | `3564cb8e8b279dcfdce5ca623a4ae86998ccfd4db8b3068a7fac87effc58818c` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_evtopen_001.parquet` | 記録のみ（Git/Drive除外） | `a188a7dd0fbbc1c6cbdc3a4f48cbb30bd6a4296f7e17159a5f8748c3e9073c1d` |
