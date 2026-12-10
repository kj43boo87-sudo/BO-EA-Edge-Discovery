# GSR-2026W51 Decision Record — GSR-LDNFIX-002 One-Shot OOS 正式棄却（FAIL）・永久凍結および定時フィキシング5分BOシリーズ終了宣言

- **Pipeline Case ID**: `GSR-2026W51`（第3工程レコードID: `GSR-202612-W2-FRI` / 親ライン: `Gemini側必勝調査報告`）
- **Evaluated Candidate ID**: **`GSR-LDNFIX-002`**（EURUSD / GBPUSD M1 ロンドン16:00無フィルター・ベースライン、One-Shot OOS: `2022-01-03 〜 2026-10-14`、Payoff 1.85 / BE 54.054054% / 同値LOSE）
- **Governance**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **Decision Date**: `2026-12-11 JST`
- **Upstream Canonical Audit**:
  - 第1工程：`profile_market_structure_gsr_2026w51_v1_0.py`（SHA256: `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0`）、`stage1_to_stage2_handover_manifest_gsr_2026w51.json`（SHA256: `5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728`）、`exclusions_log_gsr_2026w51.csv`（12行, SHA256: `f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577`）
  - 第2工程（`2026-12-09 19:19:09 JST` ローカル517MB確定版）：`gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py`（SHA256: `011298bbf7f3a29c98069bdf9a54a44806919e54ce9daa3538ff0621ec18582f`）、`oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv`（SHA256: `9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43`）、`oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv`（SHA256: `8a3f004603ac4e30996dd48bb154c5111214c49b2cd069a85abea39e8e034976`）、`spark_audit_handover_manifest_gsr_2026w51.json`（`6,363 B`, `LOCAL_OOS_517MB_FULL_VERIFIED`）
  - 独立監査：Aegis（Spark）最終独立性能監査ログ **`GSR-202612-W2-THU-SPARK`（`FAIL / 棄却・永久凍結確定`）**
- **Final Status**: **`FAIL（正式棄却・永久凍結確定）`**
- **MQL4 / EA 工学ステータス**: `GSR_LDNFIX_002.mq4` 実装および『実装GO待機_EA化パッケージ』への格納を **正式中止** とする。
- **Series Termination & Viewed Lock**: **「定時フィキシング逆張り5分BO」シリーズ全3戦（`GSR-TKYFIX-002` / `GSR-NYCUT-001` / `GSR-LDNFIX-002`）の完全終了** を公式宣言し、EURUSD / GBPUSD の 2022–2026 ロンドン16:00帯を **既閲覧（`VIEWED_EVAL`）** へ永久ロック登録する。
- **Local Git Canonical Path**: `C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery\00_Project_Control\GSR-2026W51_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W2-FRI | 正式棄却・永久凍結確定（FAIL：GSR-LDNFIX-002 One-Shot OOS・定時フィキシング5分BOシリーズ終了） | GSR-2026W51 総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-202612-W2-WED; GSR-202612-W2-THU-SPARK; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; spark_audit_handover_manifest_gsr_2026w51.json
record_id: GSR-202612-W2-FRI
session_title: GSR-2026W51 総監督最終裁定書（GSR-2026W51_decision.md）
case_id: GSR-202612-W2-FRI
decision: FAIL (GSR-LDNFIX-002 正式棄却・永久凍結確定 / 定時フィキシング5分BOシリーズ完全終了)
oos_locked: false (VIEWED_EVAL: 2022-2026 ロンドン16:00帯 永久ロック登録)
-->
```

---

## 1. 最終5ゲート審査結果（`GSR-LDNFIX-002` One-Shot OOS ➔ `FAIL / 永久凍結確定`）

| ゲート | 審査項目 | 判定 | 確定実測根拠（`2026-12-09 19:19:09 JST` ローカル517MB実測・Aegis `GSR-202612-W2-THU-SPARK` 監査確定） |
| :--- | :--- | :---: | :--- |
| **Gate 1** | 機会台帳一致・連続性・SHA256 | **PASS** | 入力8資産SHA256完全一致（`sha256_all_match: true`）。OOS全1,439行（EURUSD 728 + GBPUSD 711 / ユニーク957日 / 同時発火482日）、除外12行一致。※第2工程05:50〜05:55クラウド暫定ファイル群は `_DEPRECATED_GSR2026W51` へ隔離し、19:19確定版（`011298bb...`）を正本化。 |
| **Gate 2** | HAC統計下限（$	ext{CLB}_{97.5\%} > 0$） | **FAIL** | 一次評価主契約 `Scheme 1: EURUSD_ALL_POOLED`（$n=728$, 固定1,000円, 初期5万円）が `+0.1p` 勝率 `55.77%`（`55.7692%`, 406勝322敗, $	ext{EV}=+0.0317$, $	ext{SE}_{	ext{HAC}}=0.0367$, **$t=+0.87$**）で **$	ext{CLB}_{97.5\%,t}=-0.040245 \le 0$**。副次 `Scheme 4`（$n=957$日）も `+0.1p` $	ext{CLB}_t=-0.0469$（`-0.046870`）で不合格。 |
| **Gate 3** | 非累積Disjoint Plateau・年次安定性 | **FAIL** | 4重の構造的非定常性（2024–2026年 3年連続 `+0.2p` BE割れ・2025年 `50.30%` 単年 `-11,600円〜-15,300円`、IS最強 `BST` の赤字転落 `53.38%`、`w_twap_5m_ratio` 完全符号反転、WMR前半2分エッジ消失）を検出。 |
| **Gate 4** | 厳密5分満期・リーク防止 | **PASS** | `Open[t+1]`（16:00:00 London）➔ `Open[t+6]`（16:05:00 London, 厳密300秒）・同値LOSE、Label-Free台帳。事前登録済み診断およびWMR位相ズレ経路分解を完全実行。 |
| **Gate 5** | 摩擦耐性・資金管理DD（$\le 25\%$） | **FAIL** | `Scheme 1` は `+0.2p` 勝率 `53.85%`（`53.8462%`, 392勝336敗, $	ext{EV}=-0.0038$, BE `54.0541%` 割れ, 純損 `-2,800円`）、`+0.3p` `52.20%`（`52.1978%`）、順行中央値 `+0.60 pips`（IS `+1.10p` から急減）。最大DDも `+0.1p` ピーク比 **`29.62%`**（初期比 `55.0%`, 27,500円, Boot $	ext{MDD}_{95\%}=72.65\%$）、`+0.2p` ピーク比 **`44.20%`**（初期比 `71.3%`, 35,650円, Boot $	ext{MDD}_{95\%}=105.73\%$）で規定上限 `25.0%` を大幅超過。`Scheme 4` も `+0.1p` DD `35.83%`、`+0.2p` 純損 `-8,875円`・DD `52.11%` で失格。 |

---

## 2. Aegis（Spark）独立敗因解剖：4重の構造的非定常性（`GSR-202612-W2-THU-SPARK`）

1. **① 2024–2026年 3年連続 `+0.2p` BE割れ**: 2024年 `53.59%`、2025年 `50.30%`（`+0.1p` でも `50.30%`・中央値 `+0.20p`・単年 `-11,600円` [`+0.1p`] 〜 `-15,300円` [`+0.2p`] の壊滅）、2026年 `52.14%` と直近3年連続で実運用コスト下限を割り込んだ。
2. **② IS最強だった夏時間 `BST` の赤字転落**: EURUSD の夏時間 `BST` が IS `62.07%`（$	ext{CLB}_t=+0.0793$）から OOS `53.38%`（$n=429$, $	ext{EV}=-0.0125$, BE割れ）へ急落（参考 GBPUSD も OOS `51.86%`）。
3. **③ `w_twap_5m_ratio` の完全符号反転（Sign-Flip）**: IS最強だった低TWAP比率群 Q1/Q2 が、OOSでは全標本の **`77.6%`**（565/728件）を占めつつ **`53.89% / 51.22%`** へ赤字転落する一方、IS赤字（`53.55%`）だった Q4（$n=59$, 比率 `8.10%`）が **`67.80%`** へ逆転する完全符号反転が発生した。
4. **④ WMR 5分計測窓前半2分（`16:00–16:02`）のエッジ完全消失**: EURUSD 前半2分中央値 `+0.10p`（順行率 `50.14%`）、GBPUSD 前半2分 `0.00p`（順行率 `48.80%`）となり、ISで期待した「16:00直後の即時リバウンド」がOOSで完全に消滅した。

---

## 3. 永久凍結・事後救済厳禁・既閲覧ロック宣言

- **永久凍結**: `GSR-LDNFIX-002` を永久除外リストへ登録し、`GSR_LDNFIX_002.mq4` 実装および『実装GO待機_EA化パッケージ』格納を正式中止する。
- **シリーズ終了**: **「定時フィキシング逆張り5分BO」シリーズ全3戦（`GSR-TKYFIX-002` / `GSR-NYCUT-001` / `GSR-LDNFIX-002`）を完全終了** とする。
- **既閲覧ロック（`VIEWED_EVAL`）**: EURUSD / GBPUSD の 2022–2026 ロンドン16:00帯を既閲覧へ永久ロック登録し、Q4・GMT・後半3分（16:02エントリー）・月末等の局所黒字切り出しによる事後救済（`GSR-LDNFIX-003` 等）を絶対禁止とする。

<!-- RESEARCH_TRACE_END -->
