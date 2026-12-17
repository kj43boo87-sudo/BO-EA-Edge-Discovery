# GSR-2026W52 週次統合総括書（GSR-VOLBRK-001 全3通貨 REJECT・永久凍結およびEPS=1e-9恒久規約化）

🏷️ [TRACE: GSR-202612-W3-FRI | 正式棄却・永久凍結確定（REJECT：GSR-VOLBRK-001・OOS完全ロック維持） | GSR-2026W52 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W52; GSR-VOLBRK-001; GSR-202612-W3-THU-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; stage2_results_summary_gsr_2026w52.json
record_id: GSR-202612-W3-FRI
session_title: GSR-2026W52 週次統合総括書（2026-12-18）
case_id: GSR-202612-W3-FRI
decision: REJECT
oos_locked: true
-->

- **作成日**: 2026-12-18 (JST)
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **ローカルGit正本（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf`）
- **監査連携**: M1 Pro 実測（Stage 1 `v1.0.2` / Stage 2 `v1.0.1`）＋ Aegis 最終独立性能監査 **`GSR-202612-W3-THU-SPARK`（`FAIL / 棄却・永久凍結確定`）**

## 1. 通貨別・最終実測サマリー（IS 2015–2021 / Payoff 1.85 / BE 54.0541% / 同値LOSE）

| 通貨ペア | $n$ | +0.0p WR (Draw%) | +0.1p WR / $\text{CLB}_{97.5\%,t}$ | +0.2p WR | +0.3p WR | 64セル正CLB | 年次黒字 | 無摩擦逆張りWR | 裁定 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **AUDJPY** | 26,345 | `46.15%` (`2.21%`) | `45.36%` / `-0.172` | `42.77%` | `42.09%` | `0/64` | `0/7年` | `51.64%` | **REJECT** |
| **EURUSD** | 34,055 | `46.52%` (`3.23%`) | `45.69%` / `-0.165` | `42.06%` | `39.01%` | `0/64` | `0/7年` | `50.25%` | **REJECT** |
| **USDJPY** | 33,577 | `47.04%` (`2.74%`) | `46.15%` / `-0.156` | `43.00%` | `42.27%` | `0/64` | `0/7年` | `50.22%` | **REJECT** |

## 2. 資産統治・旧暫定ファイル隔離＆4段階確認区分

- **旧クラウド暫定版マニフェスト隔離**: 第2工程フォルダ直下の旧 `spark_audit_handover_manifest_gsr_2026w52.json`（SHA256: `d4d91311...`・`unknown` 残存）は `git_commit_gsr_2026w52.ps1` で `_DEPRECATED_GSR2026W52` へ非破壊隔離し、確定版（SHA256: `22c953e65e4e586c74c1f679d9bcb8b710f3bb53b0e37b015d648211e7c5e6d3`）へ同期。
- **退避アーカイブ除外**: `_archived_v1_0_1_profile_market_structure_gsr_2026w52_v1_0.py` および `_archived_v1_0_0_evaluate_stage2_gsr_volbrk001_gsr_2026w52_v1_0.py` は `.gitignore` / `robocopy` で完全除外。
- **ローカルSSD専用台帳**: `is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv`（SHA256: `ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c`）は記録のみとしGit/Driveへ絶対にコミット・コピーしない。

| 資産名 | 確認区分 | 確定SHA256 |
| :--- | :--- | :--- |
| `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | 現行版確認済み | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` |
| `GSR-2026W51_decision.md` | 現行版確認済み | `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551` |
| `profile_market_structure_gsr_2026w52_v1_0.py` (`v1.0.2`) | 実行確認済み | `48f754366757e1230e13ddd328c74ddcbbb4e3e74b537d52597f40f79623b9ba` |
| `stage1_to_stage2_handover_manifest_gsr_2026w52.json` | 現行版確認済み | `fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820` |
| `GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md` | 現行版確認済み | `17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4` |
| `HANDOVER_GSR_2026W52_STAGE1.md` | 現行版確認済み | `d1bf1276b6cbe6f4a1ec2e3bfd452a7ddfd60b5ab89c5ca375418e26a3d31290` |
| `evaluate_stage2_gsr_volbrk001_gsr_2026w52_v1_0.py` (`v1.0.1`) | 実行確認済み | `db5c4c3f8dc81c15d99b18a404037abe9c37e6817573c53b46ed9c933d61b186` |
| `stage2_results_summary_gsr_2026w52.json` | 実行確認済み | `8a5f6b9f197bc08af121930d03a921cef4ec1ffa9e34a25821bfc18d3d50b3a1` |
| `stage2_192cell_plateau_gsr_2026w52.csv` | 実行確認済み | `127286650906a912891cb226b48d37a7da23fd21290284423c18408966d87473` |
| `stage2_disjoint_marginals_gsr_2026w52.csv` | 実行確認済み | `492e7e71dfda313a93de02af5c4121c2030b4c0e2125834d0582b45a7c324890` |
| `stage2_friction_and_wf_gsr_2026w52.csv` | 実行確認済み | `b9f6824e55289fd813e09e544329905a2df51bec585817860d62e020143a2002` |
| `spark_audit_handover_manifest_gsr_2026w52.json`（確定版） | 現行版確認済み | `22c953e65e4e586c74c1f679d9bcb8b710f3bb53b0e37b015d648211e7c5e6d3` |

## 3. 【🧪 数理キュリオシティ＆ちゃぶ台返し枠（v1.2）】

- **ちゃぶ台返し①：「順張り `46.5%` → なら逆張りなら `53.5%` なのでは？」という錯覚の完全論破**:
  - 人間もAIも「勝率 `46.15%〜47.04%`（`+0.0p`）」を見ると即座に `100% - 46.5% = 53.5%` と暗算し、逆張り反転すればBE（`54.0541%`）に肉薄すると錯覚しがちである。しかし同値LOSEルールでは Draw（AUDJPY `2.21%` / EURUSD `3.23%` / USDJPY `2.74%`）が **両方向とも負け側に回る**。その結果、無摩擦逆張り勝率ですら `51.64% / 50.25% / 50.22%` という「コイントス同等」であり、`B4`（大ブレイク）や `S4`（高スプレッド）の低勝率も両側摩擦デッドゾーン `[-f, +f]` の自己破壊が生んだ幻影だった。Aegisによるこの数理的反証が、W53での無駄な「符号反転再検証」を未然に防いだ。
- **ちゃぶ台返し②：IEEE-754 浮動小数点 `net_pips > 0.0` の見えない楽観バイアスと `EPS = 1e-9` の重み**:
  - 例えば `1.10002 - 1.10001 - 0.00001` のような演算は IEEE-754 倍精度浮動小数点で `1.1e-16` のような極小の正残差を生み、`net_pips > 0.0` が本来 Draw（LOSE）であるべきトレードを WIN と誤認して `draws_at_friction == 0` を引き起こしていた。次週 `GSR-2027W01` からの共通監査コア `gsr_audit_core` における `EPS = 1e-9`（`wins_mask = net_pips > EPS`, `draws_count = np.sum(np.abs(net_pips) <= EPS)`）義務化は、この極小ノイズによる数%単位の勝率偽装を根絶する重要なガバナンス進化である。

<!-- RESEARCH_TRACE_END -->
