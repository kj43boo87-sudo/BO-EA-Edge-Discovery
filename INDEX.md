# BO-EA-Edge-Discovery 正本資産台帳（INDEX.md — GSR-2026W52 最終確定版）

- **最終更新日**: 2026-12-18 (JST)
- **更新レコード**: `GSR-202612-W3-FRI`（`GSR-2026W52`: **`GSR-VOLBRK-001` 全3通貨 `REJECT`・永久凍結確定** — Aegis `GSR-202612-W3-THU-SPARK` 監査済・`EPS=1e-9` 恒久規約化）
- **M1 Pro ローカルGit正本**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf`）
- **OOS保護状態**: `oos_locked=True` / `oos_rows_inspected=0`（**AUDJPY 2022–2026 100%未開封OOS** を含む全2022年以降OOS無傷ロック維持）
- **永久除外リスト（再検証・単純反転・事後救済厳禁）**: `GSR-CLIMAX-001`, `GSR-PULLBACK-001`, `GSR-FAKEOUT-001`, `GSR-SURVEY-001`, `BO-EUR-004`, `BO-EUR-005`, `GSR-EXHAUST-001`, `GSR-SHOCKDECAY-001`, `GSR-TKYFIX-001` (`WEAK_SUB`), `GSR-TKYFIX-002`, `GSR-NYCUT-001`, `GSR-LDNFIX-002`（定時フィキシング逆張り5分BO全3戦終了）, **`GSR-VOLBRK-001`（全3通貨REJECT・単純符号反転再挑戦禁止）**
- **Git除外対象（厳守）**: 生M1/TICK CSV、`is_2015_2021_opportunity_ledger_*.csv`、`oos_2022_2026_opportunity_ledger_*.csv`、`_DEPRECATED_*`、`_archived_*`、`* (*).*`、ZIP、`.gdoc`

## 1. ガバナンス・統括ドキュメント（`00_Project_Control`）

| ファイル名 | 確認区分 | SHA256 | 用途・状態 |
| :--- | :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | 現行版確認済み | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | 総監督ガバナンス規定 v1.2 |
| `GSR-2026W51_decision.md` | 現行版確認済み | `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551` | W51 最終裁定書（アーカイブ） |
| `GSR-2026W52_decision.md` | 現行版確認済み | `94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170` | W52 総監督最終裁定書（全3通貨`REJECT`） |
| `GSR-2026W52_Executive_Audit_and_Weekly_Summary_2026-12-18.md` | 現行版確認済み | `5aabc92255cf16e79cb5d83d9fd6ec8db66143dacdd673e60862118fbb175241` | W52 週次統合総括書（ちゃぶ台返し枠付） |
| `GSR-202612-W3-FRI_Stage3_to_Next_Monday_Stage1_Handover.md` | 現行版確認済み | `06723f6801572a19d452631093b106f9ae6a0c357d290657242065d89b75c773` | `GSR-2027W01` 引き継ぎ書（3拠点バイト完全同一） |
| `01_過去棄却ログ・失敗事例集.md` | 現行版確認済み | `6160bfb5c0aa9d0a656f4e2255f58c73999c05524dd6342aafab63518df5cdf3` | 過去棄却・永久除外リスト |
| `git_commit_gsr_2026w52.ps1` | 静的確認済み | `2a84f6b811b53ca570012d7d0eefd1e1e3ddbde2895ac224533ce743250abc77` | M1 Pro対応 同期・隔離・LF強制スクリプト |

## 2. GSR-2026W52 確定正本資産（`EXECUTED_LOCAL_M1_PRO` / `oos_locked=True`）

| 工程 | ファイル名 | 確認区分 | SHA256 |
| :--- | :--- | :--- | :--- |
| 第1工程 | `profile_market_structure_gsr_2026w52_v1_0.py` (`v1.0.2`) | 実行確認済み | `48f754366757e1230e13ddd328c74ddcbbb4e3e74b537d52597f40f79623b9ba` |
| 第1工程 | `stage1_to_stage2_handover_manifest_gsr_2026w52.json` | 現行版確認済み | `fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820` |
| 第1工程 | `GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md` | 現行版確認済み | `17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4` |
| 第1工程 | `HANDOVER_GSR_2026W52_STAGE1.md` | 現行版確認済み | `d1bf1276b6cbe6f4a1ec2e3bfd452a7ddfd60b5ab89c5ca375418e26a3d31290` |
| 第2工程 | `evaluate_stage2_gsr_volbrk001_gsr_2026w52_v1_0.py` (`v1.0.1`) | 実行確認済み | `db5c4c3f8dc81c15d99b18a404037abe9c37e6817573c53b46ed9c933d61b186` |
| 第2工程 | `stage2_results_summary_gsr_2026w52.json` | 実行確認済み | `8a5f6b9f197bc08af121930d03a921cef4ec1ffa9e34a25821bfc18d3d50b3a1` |
| 第2工程 | `stage2_192cell_plateau_gsr_2026w52.csv` | 実行確認済み | `127286650906a912891cb226b48d37a7da23fd21290284423c18408966d87473` |
| 第2工程 | `stage2_disjoint_marginals_gsr_2026w52.csv` | 実行確認済み | `492e7e71dfda313a93de02af5c4121c2030b4c0e2125834d0582b45a7c324890` |
| 第2工程 | `stage2_friction_and_wf_gsr_2026w52.csv` | 実行確認済み | `b9f6824e55289fd813e09e544329905a2df51bec585817860d62e020143a2002` |
| 第2工程 | `spark_audit_handover_manifest_gsr_2026w52.json`（確定版） | 現行版確認済み | `22c953e65e4e586c74c1f679d9bcb8b710f3bb53b0e37b015d648211e7c5e6d3` |
| SSD専用 | `is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv` | 記録のみ（Git/Drive除外） | `ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c` |
