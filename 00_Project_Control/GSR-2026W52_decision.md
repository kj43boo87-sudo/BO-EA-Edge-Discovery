# GSR-2026W52 Decision Record — GSR-VOLBRK-001 全3通貨 正式棄却（REJECT）・永久凍結確定・EPS=1e-9恒久規約化

- **Pipeline Case ID**: `GSR-2026W52`（第3工程レコードID: `GSR-202612-W3-FRI` / 親ライン: `Gemini側必勝調査報告`）
- **Evaluated Candidate ID**: **`GSR-VOLBRK-001`**（BO_STANDARD 5分満期・非定時Parkinson圧縮ブレイクアウト / IS: `2015-01-01 〜 2021-12-31 UTC`, $n=93,977$, Payoff `1.85` / BE `54.0541%` / 同値LOSE）
- **Governance**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **Aegis（Spark）最終独立性能監査**: **`GSR-202612-W3-THU-SPARK`（`FAIL / 棄却・永久凍結確定`）**
- **Decision Date**: `2026-12-18 JST`
- **Final Status**: **全3通貨 `REJECT`（正式棄却・永久凍結確定）**
- **OOS Protection**: **`oos_locked=True` / `oos_rows_inspected=0`**（**AUDJPY 2022–2026 100%未開封 OOS** を含む全2022年以降OOSデータの無傷ロック維持）
- **MQL4 / EA 工学ステータス**: `GSR_VOLBRK_001.mq4` / Antigravity 実装は **未作成（実装中止・永久凍結）**
- **Local Git Canonical Path（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery\00_Project_Control\GSR-2026W52_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W3-FRI | 正式棄却・永久凍結確定（REJECT：GSR-VOLBRK-001 全3通貨・OOS完全ロック維持・EPS=1e-9恒久規約化） | GSR-2026W52 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W52; GSR-VOLBRK-001; GSR-202612-W3-WED; GSR-202612-W3-THU-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; stage2_results_summary_gsr_2026w52.json
record_id: GSR-202612-W3-FRI
session_title: GSR-2026W52 総監督最終裁定書（GSR-2026W52_decision.md）
case_id: GSR-202612-W3-FRI
decision: REJECT (GSR-VOLBRK-001 All 3 Symbols Permanently Frozen; Inversion Retry Prohibited)
oos_locked: true (oos_rows_inspected: 0; AUDJPY 100% Untouched)
-->
```

---

## 1. 通貨別 最終合否裁定（`GSR-VOLBRK-001` / IS 2015–2021）

| 通貨ペア | $n$ | +0.0p WR (Draw%) | +0.1p WR / $\text{CLB}_{97.5\%,t}$ | +0.2p WR | +0.3p WR | 64セル $\text{CLB}>0$ | 年次黒字 | 無摩擦逆張りWR（Draw除） | 裁定 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **AUDJPY** | 26,345 | `46.15%` (`2.21%`) | `45.36%` / **`-0.172`** | `42.77%` | `42.09%` | `0/64` | `0/7年` | `51.64%` (< BE) | **REJECT** |
| **EURUSD** | 34,055 | `46.52%` (`3.23%`) | `45.69%` / **`-0.165`** | `42.06%` | `39.01%` | `0/64` | `0/7年` | `50.25%` (< BE) | **REJECT** |
| **USDJPY** | 33,577 | `47.04%` (`2.74%`) | `46.15%` / **`-0.156`** | `43.00%` | `42.27%` | `0/64` | `0/7年` | `50.22%` (< BE) | **REJECT** |

---

## 2. Aegis独立監査（`GSR-202612-W3-THU-SPARK`）確定事項および恒久規約

1. **偽棄却バグ完全否定（`CLEAN`）**: Stage 1（`v1.0.2`）/ Stage 2（`v1.0.1`）全コード検閲により、符号反転・時刻ズレ・結合欠損はゼロ。
2. **「逆張り反転の錯覚」完全反証・単純符号反転禁止**: Draw を差し引いた無摩擦逆張り勝率すら AUDJPY `51.64%`・EURUSD `50.25%`・USDJPY `50.22%` と損益分岐点 `54.0541%` を大きく下回る。`B4` / `S4` の低勝率は両側摩擦デッドゾーン `[-f, +f]` と高スプレッド自滅による錯覚であるため、**単純符号反転による再挑戦・事後救済を永久禁止** とする。
3. **OOS完全ロック維持**: `oos_locked=True` / `oos_rows_inspected=0` を全工程で厳守。**AUDJPY（2022–2026 100%未開封 OOS）** を含む全2022年以降OOSデータの無傷ロック維持を公式記録する。
4. **次期コーディング恒久規約の追加（IEEE-754 浮動小数点比較バグ対策）**: `compute_trade_stats` における `net_pips > 0.0` 比較の楽観側バイアス（`draws_at_friction == 0` 現象）を受け、次週以降の全検証スクリプトでは **`EPS = 1e-9` を用いた `wins_mask = net_pips > EPS` および `draws_count = np.sum(np.abs(net_pips) <= EPS)`** を必須仕様とする。

---

## 3. 確定正本 SHA256 一覧（ローカルSSD専用台帳は記録のみ）

- `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`
- `GSR-2026W51_decision.md`: `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551`
- `profile_market_structure_gsr_2026w52_v1_0.py` (`v1.0.2`): `48f754366757e1230e13ddd328c74ddcbbb4e3e74b537d52597f40f79623b9ba`
- `stage1_to_stage2_handover_manifest_gsr_2026w52.json`: `fa7cfcf8903b5bf6722b1511884bad031c9f9ba5aba444ab74ba89dc171cf820`
- `GSR-2026W52_Stage1_VOLBRK001_Profile_Report.md`: `17cc3aedd0796148137578077fe17d777e51ce7d744f8c16407ab7f3e5b097c4`
- `HANDOVER_GSR_2026W52_STAGE1.md`: `d1bf1276b6cbe6f4a1ec2e3bfd452a7ddfd60b5ab89c5ca375418e26a3d31290`
- `evaluate_stage2_gsr_volbrk001_gsr_2026w52_v1_0.py` (`v1.0.1`): `db5c4c3f8dc81c15d99b18a404037abe9c37e6817573c53b46ed9c933d61b186`
- `stage2_results_summary_gsr_2026w52.json`: `8a5f6b9f197bc08af121930d03a921cef4ec1ffa9e34a25821bfc18d3d50b3a1`
- `stage2_192cell_plateau_gsr_2026w52.csv`: `127286650906a912891cb226b48d37a7da23fd21290284423c18408966d87473`
- `stage2_disjoint_marginals_gsr_2026w52.csv`: `492e7e71dfda313a93de02af5c4121c2030b4c0e2125834d0582b45a7c324890`
- `stage2_friction_and_wf_gsr_2026w52.csv`: `b9f6824e55289fd813e09e544329905a2df51bec585817860d62e020143a2002`
- `spark_audit_handover_manifest_gsr_2026w52.json`（確定同期版）: `22c953e65e4e586c74c1f679d9bcb8b710f3bb53b0e37b015d648211e7c5e6d3`
- ※ローカルSSD専用機会台帳 `is_2015_2021_opportunity_ledger_gsr_volbrk001_gsr_2026w52.csv`（SHA256: `ecb2b0a8734a4098fd4b089cf06607e0f2dac992e60cbc9c75ed1940ef405f2c`）は記録のみとし、Git / Googleドライブには絶対にコミット・コピーしない。

<!-- RESEARCH_TRACE_END -->
