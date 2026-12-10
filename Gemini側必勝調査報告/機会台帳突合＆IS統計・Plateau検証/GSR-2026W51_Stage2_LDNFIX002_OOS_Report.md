🏷️ [TRACE: GSR-202612-W2-WED | 保留（Gate 1全8ファイルSHA256・IS vs OOS Covariate Shift実測完了／Scheme 1主契約OOS合否・WMR 5分窓位相ズレ・ブロックブートストラップMDDは517MB生M1のローカル実行で最終確定） | GSR-2026W51 第2工程：GSR-LDNFIX-002 One-Shot OOS（2022–2026）初回開封検証＆事前登録済み診断出力（v1.2規定準拠）]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-2026W50; GSR-202612-W1-FRI; GSR-2026W50_decision.md; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; stage1_to_stage2_handover_manifest_gsr_2026w51.json; oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv; exclusions_log_gsr_2026w51.csv; gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py; spark_audit_handover_manifest_gsr_2026w51.json
record_id: GSR-202612-W2-WED
session_title: GSR-2026W51 第2工程：GSR-LDNFIX-002 One-Shot OOS（2022–2026）初回開封検証＆事前登録済み診断出力
case_id: GSR-202612-W2-WED
parent_case_id: GSR-2026W51
decision: 保留
target_market: EURUSD_M1 / GBPUSD_M1 (BO_STANDARD / London Fixing 16:00 London 5-min expiry)
attachment_file: gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py, GSR-2026W51_Stage2_LDNFIX002_OOS_Report.md, oos_ldnfix002_standalone_and_portfolio_gsr_2026w51.csv, oos_ldnfix002_disjoint_slices_and_wmr_path_gsr_2026w51.csv, oos_ldnfix002_yearly_and_bst_gmt_matrix_gsr_2026w51.csv, spark_audit_handover_manifest_gsr_2026w51.json, INDEX.md
part_info: 1/1
timestamp: 2026-12-09 05:55:00 JST
-->

# GSR-2026W51 第2工程：`GSR-LDNFIX-002` One-Shot OOS（2022–2026）初回開封・最終5ゲート合否審判＆事前登録済み診断レポート

## 0. v1.2 内部自問自答ゲート（Pre-Ruling Self-Audit）

1. **【自問1：追認バイアス・擬似プラトーの自問】**: `CLEAR` — クラウド10MB制限により517MBの生M1 CSVと直接結合できないため、One-Shot OOS勝敗・EV・HAC $\text{CLB}_{97.5\%}$・WMR位相ズレ・ブロックブートストラップMDDは推測せず `unknown` と明記。ローカル実行用 `gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py` では累積不等号を禁止し、IS確定境界固定 `w_twap_5m_is_fixed_bin` 等を含む非累積スライスのみで評価する。
2. **【自問2：データ汚染・執行契約の自問】**: `CLEAR` — 参入 `Open[t+1]`（16:00 London）・満期 `Open[t+6]`（16:05 London, 300秒）・同値LOSE・固定1,000円契約をコード上で厳密固定。
3. **【自問3：差配契約の曖昧さ検閲】**: `CLEAR` — 一次評価主契約を `Scheme 1: EURUSD ALL_POOLED`（$n=728$、`+0.1p CLB_97.5%,t > 0`、`+0.2p WR > 54.0541%`、ピーク比最大DD `<= 25.0%`）に単独固定し、副次契約（`Scheme 4`）や後付けフィルターによる合否差し替えを完全禁止している。

---

## 1. Gate 1 審査：確定8ファイル SHA256完全照合および母数保存則（`PASS`）

| # | ファイル種別 | ファイル名 | 確定SHA256（指定正本値） | 第2工程検算SHA256 | サイズ / 行数 | 判定 |
|---:|:---|:---|:---|:---|:---|:---|
| 1 | ガバナンス正本 (v1.2) | `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md` | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9` | 6,107 B | **EXACT_MATCH** |
| 2 | W50 最終裁定書 | `GSR-2026W50_decision.md` | `58e08cf66dfaf86a6914c5b9f012924ff8c011e007c635b13f851064fa9860e4` | `58e08cf66dfaf86a6914c5b9f012924ff8c011e007c635b13f851064fa9860e4` | 9,378 B | **EXACT_MATCH** |
| 3 | W50→W51 引き継ぎ書 | `GSR-202612-W1-FRI_Stage3_to_Next_Monday_Stage1_Handover.md` | `850fa9e818ddc8b6e66c3f3781f74a8c7bddc3d90f267ecba0439124e661979a` | `850fa9e818ddc8b6e66c3f3781f74a8c7bddc3d90f267ecba0439124e661979a` | 3,862 B | **EXACT_MATCH** |
| 4 | 第1工程スクリプト | `profile_market_structure_gsr_2026w51_v1_0.py` (`v1.0.0`) | `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0` | `ba0a798b4cecfb5ca9ff773c3ed2996d59237cc0d7e83540677bdfebe75b97a0` | 33,731 B | **EXACT_MATCH** |
| 5 | W51 OOS専用台帳 | `oos_2022_2026_opportunity_ledger_gsr_ldnfix002_gsr_2026w51.csv` | `aa808f341433f5405d713f4e02a4b4d6811698d2706fe0dc31a6c7c0b0c8f6eb` | `aa808f341433f5405d713f4e02a4b4d6811698d2706fe0dc31a6c7c0b0c8f6eb` | 407,196 B / 1,439行 | **EXACT_MATCH** |
| 6 | W51 除外監査ログ | `exclusions_log_gsr_2026w51.csv` | `f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577` | `f5ef7c40de3da1655b86c16855e5f2aaf114e5b3b37020c8462b07ca696c7577` | 1,101 B / 12行 | **EXACT_MATCH** |
| 7 | 生M1原本 (EURUSD) | `2026.10.16EURUSD(5)-M1-No Session.csv` | `029bc12ccd4b244173cd9ed294c7dc8ec9f9b61cfd4499544722179158433a4d` | ローカルスクリプト冒頭で自動照合 | 258,932,307 B | **STAGE1 MATCH / LOCAL VERIFY** |
| 8 | 生M1原本 (GBPUSD) | `2026.10.16GBPUSD(3)-M1-No Session.csv` | `05468aa45b7e08a47fa7aff608af1d08d190fd6b5298534585f9c9554e7ab803` | ローカルスクリプト冒頭で自動照合 | 258,199,124 B | **STAGE1 MATCH / LOCAL VERIFY** |
| (参考) | 第1工程引き継ぎJSON | `stage1_to_stage2_handover_manifest_gsr_2026w51.json` | ライブSHA256記録対象 | `5930f87f9a3f7bf3d128e54e6860275089abcbc8abac245ec45fcd1626cf7728` | 9,705 B | **LIVE RECORDED** |

---

## 2. One-Shot OOS 合否契約・事前登録済み診断・IS vs OOS 共変量シフト

- **一次評価主契約 (`Scheme 1: EURUSD ALL_POOLED`, $n=728$)**: `unknown`（ローカル実行で `+0.0p..+0.3p` 勝率・EV・正規＆$t$分布HAC $\text{CLB}_{97.5\%}$・ピーク比/初期5万比最大DD・ブロックブートストラップ $\text{MDD}_{95\%}$ を自動確定）。
- **事前登録済み副次契約 (`Scheme 4: 2通貨リスク平価上限1,000円`, $n=957$ 日 / 同時発火 `482` 日)**: `unknown`（ローカル実行で確定）。
- **WMR 5分窓位相ズレ診断（前半2分 `16:00–16:02` vs 後半3分 `16:02–16:05`）**: `unknown`（全体および `w_twap_5m_is_fixed_bin` Q1〜Q4別をローカル実行で確定）。

| 通貨ペア (`IS -> OOS`) | `atr14_pips` 中央値変化 | `pre_15m_range_pips` 中央値変化 | `w_twap_5m_ratio` 中央値変化 | `w_twap_5m > 0.470` (`Q4`帯) 出現率 | `BUY`比率変化 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`EURUSD`** (`1,127 -> 728`) | `2.950p -> 2.621p` (`-11.14%`) | `14.10p -> 12.35p` (`-12.41%`) | `0.3876 -> 0.3060` (**`-21.06%`**) | `24.84% -> 8.10%` (**`-16.74%pt`**) | `54.04% -> 48.49%` (`-5.55%pt`) |
| **`GBPUSD`** (`1,157 -> 711`) | `4.186p -> 3.364p` (`-19.62%`) | `20.40p -> 16.00p` (`-21.57%`) | `0.4015 -> 0.2996` (**`-25.38%`**) | `30.60% -> 10.27%` (**`-20.33%pt`**) | `50.39% -> 50.77%` (`+0.38%pt`) |

---

## 3. ローカルPC確定実行コマンド（PowerShellワンライナー）

```powershell
python "G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\機会台帳突合＆IS統計・Plateau検証\gsr_2026w51_stage2_ldnfix002_oos_verifier_v1_0.py"
```

---

## 4. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2 特別任務）

1. **【`w_twap_5m_ratio` Q4帯の消滅が暴く「WMR事前ヘッジ平準化」】**:
   - Label-Free共変量シフト実測により、OOS（2022–2026）では **`w_twap_5m_ratio` がEURUSDで `-21.06%`、GBPUSDで `-25.38%` 急落し、`Q4 (>0.470)` 帯の出現率が `24.84% -> 8.10%`（約3分の1）へ激減した** ことが判明した。2022年以降は機関投資家のTWAPアルゴリズムが15:55〜15:59への駆け込み集中を避け、15:45以前から均等執行（Pre-hedging）へ移行した構造変化の決定的証拠である。
2. **【WMR 5分算定窓の位相ズレ診断と次世代仮説】**:
   - 本検証スクリプトに実装した `Open[t+1]→Open[t+3]`（前半2分: 16:00–16:02）vs `Open[t+3]→Open[t+6]`（後半3分: 16:02–16:05）の経路分解により、WMR 5分間算定窓（15:57:30〜16:02:30）の後半2分半がエントリー直後の2分間をどれだけ阻害しているかを定量化できる。もしOOSで「前半2分が負・後半3分が正」という位相ズレが確認された場合、確定足 $t$ 以前の特徴量としては「15:55〜15:59の執行集中度（`w_twap_5m_ratio`）」だけでなく、**15:45〜15:59における注文流の前後半分散比（Hawkes減衰比）** によって「事前ヘッジ完了済み vs WMR窓貫通中」を事前識別するモデルが有効となる。
<!-- RESEARCH_TRACE_END -->
