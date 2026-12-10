# GSR-2026W51 Decision Record — GSR-LDNFIX-002（ロンドン16:00無フィルター・ベースライン）One-Shot OOS 正式棄却・永久凍結（REJECTED）

- **Pipeline Case ID**: `GSR-2026W51`（第3工程レコードID: `GSR-202612-W2-FRI` / 親ライン: `Gemini側必勝調査報告`）
- **Evaluated Candidate ID**: **`GSR-LDNFIX-002`**（EURUSD / GBPUSD M1 ロンドン16:00無フィルター・ベースライン、Payoff 1.85 / BE 54.054054% / 同値LOSE）
- **Governance**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **Decision Date**: `2026-12-11 JST`
- **Upstream Canonical Audit**:
  - 第1工程：`profile_market_structure_gsr_2026w51_v1_0.py`（SHA256: `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0`）、`stage1_to_stage2_handover_manifest_gsr_2026w51.json`（SHA256: `5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728`）、`oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv`（1,439行, SHA256: `aa808f341433f5405d713f4e02a4b4d6811698d2706fe0dc31a6c7c0b0c8f6eb`）
  - 第2工程：`spark_audit_handover_manifest_gsr_2026w51.json`（`2026-12-09 19:19:09 JST`, `6,363 B`, `LOCAL_OOS_517MB_FULL_VERIFIED`, SHA256: `f8a377f0ef4e58c8a716ec52453a5475b006610c7df14540eb6f5bb74bfbd152`）、`oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv`（SHA256: `9b60075c419d08876cfaf1c47296ec27bc6ea85c37488b7e8522c45f2ef82e43`）、`oos_ldnfix002_disjoint_slices_and_yearly_gsr_2026w51.csv`（SHA256: `8a3f004603ac4e30996dd48bb154c5111214c49b2cd069a85abea39e8e034976`）
  - 独立監査：Aegis（Spark）`GSR-2026W51` 独立監査ログは **`unknown`（Google Drive未確認）**
- **Final Status**: **`REJECTED`（正式棄却・永久凍結）** — One-Shot OOS（2022–2026）にて Gate 2・Gate 3・Gate 5 が不合格（`OOS_FAIL`）。事後再調整（`GMT` 限定、`w_twap_5m_ratio` Q3/Q4 限定、`16:02` 遅延エントリー等による OOS 救済）を永久禁止する。
- **MQL4 / EA 工学ステータス**: `GSR_LDNFIX_002.mq4`（および Antigravity デモ実装）は **実装中止・永久凍結（未作成）**。
- **Local Git Canonical Path**: `C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery\00_Project_Control\GSR-2026W51_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W2-FRI | 正式棄却・永久凍結（REJECTED：GSR-LDNFIX-002 One-Shot OOS FAIL） | GSR-2026W51 第3工程最終裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-202612-W2-WED; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; spark_audit_handover_manifest_gsr_2026w51.json
record_id: GSR-202612-W2-FRI
session_title: GSR-2026W51 総監督最終裁定書（GSR-2026W51_decision.md）
case_id: GSR-202612-W2-FRI
decision: REJECTED (GSR-LDNFIX-002 One-Shot OOS FAIL — Scheme 1 & Scheme 4 永久凍結)
oos_locked: false (One-Shot OOS 2022-2026 開封消費済み)
-->
```

---

## 1. 最終5ゲート審査結果（`GSR-LDNFIX-002` One-Shot OOS 2022–2026 ➔ `REJECTED`）

| ゲート | 審査項目 | 判定 | 確定実測根拠（`2026-12-09 19:19:09 JST` `LOCAL_OOS_517MB_FULL_VERIFIED`） |
| :--- | :--- | :---: | :--- |
| **Gate 1** | 機会台帳一致・連続性・SHA256 | **PASS（※付記あり）** | `sha256_all_match: true`（入力8資産完全一致）。OOS全1,439行（EURUSD 728 + GBPUSD 711 / ユニーク957日 / 同時発火482日）、除外12行一致。※第2工程スクリプトのDriveルート版（`32287f21...`）とJSON記録値（`011298bb...`）に版差あり（ローカル実行版が未同期）。Aegis（Spark）W51監査は `unknown`。 |
| **Gate 2** | HAC統計下限（$	ext{CLB}_{97.5\%} > 0$） | **FAIL** | 一次主契約 `Scheme 1: EURUSD_ALL_POOLED`（$n=728$）は `+0.1p` 勝率 `55.7692%`（406勝322敗, $	ext{EV}=+0.031731$, $	ext{SE}_{	ext{HAC}}=0.036662$）だが、**$	ext{CLB}_{97.5\%,t}=-0.040245$**（norm `-0.040125`, $t=+0.8655$）でゼロ未満。副次 `Scheme 4`（$n=957$）も `+0.1p` $	ext{CLB}_{97.5\%,t}=-0.046870$（$t=+0.3998$）で不合格。 |
| **Gate 3** | 非累積Disjoint Plateau・年次安定性 | **FAIL** | EURUSD `BST`（$n=429$）が `+0.1p` `53.3800%`（< BE `54.0541%`, $	ext{CLB}_t=-0.1024$）、`2025年`（$n=167$）が `50.2994%`（PnL `-11,600円`）。さらにISで弱点だった `w_twap_5m_ratio` Q1–Q2がOOSでBE割れ（`53.89%` / `51.22%`）する一方、ISで崩壊していたQ4が `67.7966%`（$n=59$）へ**構造反転**し、IS/OOS間のレジーム非定常性が露呈。 |
| **Gate 4** | 厳密5分満期・リーク防止 | **PASS** | `Open[t+1]`（16:00:00 London）➔ `Open[t+6]`（16:05:00 London, 厳密300秒）・同値LOSE、Label-Free台帳。値幅中央値 `+0.60p`（EURUSD）/ `+0.70p`（GBPUSD）。事前登録のWMR位相ズレ診断も整合実行済み。 |
| **Gate 5** | 摩擦耐性（+0.2p/+0.3p）・資金DD $\le 25\%$ | **FAIL** | `Scheme 1` は `+0.2p` で勝率 **`53.8462%`**（< BE `54.0541%`, $	ext{EV}=-0.003846$, 純損益 `-2,800円`）、`+0.3p` で `52.1978%`（$	ext{EV}=-0.034341$）。最大DDも `+0.1p` で **ピーク比 `29.6177%`**（`27,500円` > 上限 `25.0%`）・初期5万円比 `55.0%`・ブートストラップ $	ext{MDD}_{95\%}=72.6451\%$ で失格。`Scheme 4` もピーク比 `35.8346%` で失格。 |

---

## 2. One-Shot OOS 実測比較（Primary vs Secondary vs Reference）

| 契約区分 / スキーム | $n$ | +0.1p 勝率 / EV | +0.1p $	ext{CLB}_{97.5\%,t}$ ($t$) | +0.2p 勝率 / EV | +0.1p 最終残高 / ピークDD% / 初期5万円比DD% | ブートストラップ $	ext{MDD}_{95\%}$ | 判定 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Scheme 1: `EURUSD_ALL_POOLED`** | **728** | **55.7692%** / +0.0317 | **-0.040245** (+0.8655) | **53.8462%** / -0.0038 | **73,100円 / 29.6177% / 55.0%** | **72.6451%** | **OOS_FAIL（一次主契約失格）** |
| **Scheme 4: `2通貨リスク平価`** | **957** | EV +0.0120 | **-0.046870** (+0.3998) | EV -0.0093 | **61,475円 / 35.8346% / 58.5%** | **96.0912%** | **OOS_FAIL（副次枠失格）** |
| Reference: `GBPUSD_ALL_POOLED` | 711 | 53.4459% / -0.0113 | -0.083624 (-0.3052) | 53.0239% / -0.0191 | — | — | **参考（BE割れ）** |

---

## 3. 棄却後の事後解剖（今後の新規探索に向けた純粋知見・OOS救済厳禁）

1. **WMR 5分窓位相ズレ仮説の実証と収益減衰**:
   - EURUSDの16:00–16:02前半2分中央値 `+0.10p`（順行率 `50.14%`）に対し、16:02–16:05後半3分中央値 `+0.55p`（順行率 `55.36%`）。GBPUSDも前半2分 `0.00p`（`48.80%`）に対し後半3分 `+0.40p`（`52.74%`）。IS（`+1.10p`〜`+1.30p`）対比で OOS の逆張りリバウンド幅が半減（`+0.60p`）し、スプレッド `+0.2p` 耐性を喪失した。
2. **ボラティリティ＆TWAP比率の共変量シフトと順位反転**:
   - `w_twap_5m_ratio` 中央値が IS `0.388` → OOS `0.306`（`-21.06%`）、Q4（`>0.470`）比率が `24.84%` → `8.10%` へ激減したうえ、ISで勝率最低（`53.55%`）だったQ4がOOSでは最高（`67.80%`）に反転した。固定時間＋単一閾値逆張りの構造的脆さを示す知見として記録し、`GSR-LDNFIX-002` への後付け適用は一切禁止する。
3. **凍結対象**: `GSR-LDNFIX-002` および `GSR_LDNFIX_002.mq4` は永久凍結リストへ正式編入する。

<!-- RESEARCH_TRACE_END -->
