# GSR-2026W50 Decision Record — GSR-LDNFIX-002（EURUSD / GBPUSD ロンドン16:00無フィルター・ベースライン）IS全5ゲート完全合格（PASS_CANDIDATE）および W51 One-Shot OOS 不変契約書

- **Pipeline Case ID**: `GSR-2026W50`（第3工程レコードID: `GSR-202612-W1-FRI` / 親ライン: `Gemini側必勝調査報告`）
- **Evaluated Candidate ID**: **`GSR-LDNFIX-002`**（EURUSD / GBPUSD M1 ロンドン16:00無フィルター・ベースライン、Payoff 1.85 / BE 54.054054% / 同値LOSE）
- **Governance**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **Decision Date**: `2026-12-04 JST`
- **Upstream Canonical Audit**:
  - 第1工程：`profile_market_structure_gsr_2026w50_v1_0.py`（`3112339fe5a0d04bd2abc2ee4140eb920ed2a6adba6f4ffeffe99c7a3227f213`）、`stage1_to_stage2_handover_manifest_gsr_2026w50.json`（`30c5b0e24c26030ffcd4ca81bcb2c80dd88f02d46d386b0a4020cd987e05bc4f`）
  - 第2工程：`gsr_2026w50_stage2_ldnfix002_verifier_v1_0.py`（`265ac6ff23d0cb6e2af1be04b38c74521d43c8e04097d3773de86071ab0865b4`）、`spark_audit_handover_manifest_gsr_2026w50.json`（`2026-12-03 14:11:23 JST`, `18,671 B`, `LOCAL_517MB_IS_ONLY_FULL_VERIFIED`, SHA256: `53f05d245acfc11f54f257262e13f7deea64a8bacc5067833cf289500d7d557b`）
  - 独立再監査：Aegis（Spark）`GSR-202612-W1-THU-SPARK-REAUDIT`（`PASS / PASS_CANDIDATE`）
- **Final Status**: **採用候補（`PASS_CANDIDATE` — ALL 5 GATES PASS・W51 One-Shot OOS 開封契約登録）**
- **Holdout Protection**: EURUSD / GBPUSD Out-of-Sample（`2022-01-01 00:00:00 UTC` 以降、`3,561,970` 行）は **完全未開封ロック継続中（`oos_locked: true`）**。金曜時点でのフライングOOS開封は厳禁とし、次週 `GSR-2026W51` にて一度限り（One-Shot）開封する。
- **MQL4 / EA 工学ステータス**: `GSR_LDNFIX_002.mq4`（および Antigravity デモ実装）は **`未作成（仕様凍結：W51 One-Shot OOS 合格後に実装GO）`**。
- **Local Git Canonical Path**: `C:\Users\kj43b\Desktop\BO-EA-Edge-Discovery\00_Project_Control\GSR-2026W50_decision.md`

---

## 0. 公式TRACE記録ブロック

```text
🏷️ [TRACE: GSR-202612-W1-FRI | 採用候補（PASS_CANDIDATE：ALL 5 GATES PASS・Scheme 1 一次主契約 / Scheme 4 副次枠・W51 One-Shot OOS不変契約登録） | GSR-2026W50（GSR-LDNFIX-002）総監督確定裁定]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W50; GSR-LDNFIX-002; GSR-202612-W1-WED; GSR-202612-W1-THU-SPARK-REAUDIT; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; spark_audit_handover_manifest_gsr_2026w50.json
record_id: GSR-202612-W1-FRI
session_title: GSR-2026W50 総監督最終裁定書（GSR-2026W50_decision.md）
case_id: GSR-202612-W1-FRI
decision: PASS_CANDIDATE (Scheme 1 Primary / Scheme 4 Secondary) / DISQUALIFIED (Scheme 2, Scheme 3)
oos_locked: true
-->
```

---

## 1. 最終5ゲート審査結果（`GSR-LDNFIX-002` ➔ `ALL 5 GATES PASS`）

| ゲート | 審査項目 | 判定 | 確定実測根拠（`2026-12-03 14:11:23 JST` 単一正本・`unknown` 0件） |
| :--- | :--- | :---: | :--- |
| **Gate 1** | OOS物理遮断・全11資産SHA256一致 | **PASS** | 入力6資産＋第1工程マニフェスト（`30c5b0e2...`）＋第2工程単一正本4資産（`265ac6ff...`, `1c4fc0f0...`, `413cd216...`, `6df5cfd7...`）＋確定JSON（`18,671 B`, `53f05d24...`）の完全一致および旧系統の `_DEPRECATED_GSR2026W50_20261202` 隔離を確認。全2,284行（EURUSD 1,127 + GBPUSD 1,157 / ユニーク1,530日 / 同時発火754日）、`allow_oos=False`（2022+ `3,561,970` 行物理スキップ、`oos_locked: true`）。 |
| **Gate 2** | 統計的有意性・HAC信頼下限 | **PASS** | 一次主契約 `Scheme 1: EURUSD ALL_POOLED`（$n=1,127$）が `+0.1p` 勝率 **`60.7808%`**（685勝442敗, $	ext{EV}=+0.124445$, $	ext{CLB}_{97.5\%,t}=+0.070170$, $t=+4.4987$）、`+0.2p` **`59.7161%`**（$	ext{CLB}_t=+0.050274>0$）、`+0.3p` **`57.8527%`**（$	ext{CLB}_t=+0.016594>0$）。副次 `Scheme 4`（日次クラスタ $n=1,530$）も `+0.1p` $	ext{CLB}_t=+0.073083$（$t=+5.45$）、`+0.3p` $	ext{CLB}_t=+0.034158>0$。同時発火754日相関 $ho_{	ext{outcome}}=+0.2322$（同方向626日 $ho=+0.3713$, 両敗 `24.28%`）。 |
| **Gate 3** | 非累積Disjoint Plateau・年次安定性 | **PASS** | EURUSD の非累積 `move15m_atr` 4区間・BST（`62.07%`, $	ext{CLB}_t=+0.0793$）& GMT（`58.91%`, $	ext{CLB}_t=+0.0038$）・BUY（`61.08%`）& SELL（`60.42%`）・全5曜日・IS全7年（2015–2021, `+0.1p`/`+0.2p`）すべてBE超過。最良年2015除外6年計（$n=955$）も `+0.1p` **`59.8953%`**（$	ext{CLB}_t=+0.048585, t=+3.57$）、`+0.2p` **`58.8482%`**（$	ext{CLB}_t=+0.029187>0$）で単一年依存ゼロ・TRAP-03ゼロ。 |
| **Gate 4 & 5** | 厳密5分満期・摩擦耐性・資金DD | **PASS** | `Open[t+1]`（16:00:00 London）➔ `Open[t+6]`（16:05:00 London, 厳密300秒）・同値LOSE、値幅中央値 `+1.10 pips`。Scheme 1・Scheme 4 が全摩擦で最大DD $\le 25\%$ を達成（Scheme 2・Scheme 3 は上限25%超過で公式除外）。 |

---

## 2. 資金配分4スキーム最終裁定（初期50,000円・固定1,000円・マーチンなし・DD上限25%）

| スキーム | 対象・ベット規則 | +0.1p 最終残高 / 最大DD | +0.2p 最大DD | +0.3p 最大DD | 最終裁定 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Scheme 1** | **EURUSD 単独（1,000円）** | **190,250円 / `8.95%`（12,900円）** | **`10.59%`（14,750円）** | **`15.87%`（17,900円）** | **採用候補（一次評価主契約）** |
| **Scheme 4** | **2通貨リスク平価（上限1,000円）** | **224,775円 / `20.17%`（12,125円）** | **`20.85%`（13,200円）** | **`21.21%`** | **採用候補（事前登録済み副次枠）** |
| Scheme 2 | GBPUSD 単独（1,000円） | 162,100円 / `43.15%`（2015年赤字直撃） | `>43%` | `43.35%` | **公式除外（DD上限25%超過で失格）** |
| Scheme 3 | 2通貨独立（1,000円×2） | 302,350円 / `30.80%` | `>30%` | `32.72%` | **公式除外（DD上限25%超過で失格）** |

---

## 3. Aegis摘発2大リスクの公式記録（隠蔽禁止）
1. **順序依存DDリスク**: Scheme 1 の最大DD幅（`12,900〜17,900円`）は初期資本50,000円比 **`25.8%〜35.8%`** に相当する。IS期間では序盤の利益蓄積後にドローダウンが発生したためピーク比 `8.95%〜15.87%` に収まったが、運用開始直後に同規模の連敗が直撃するリスクがあるため、W51 OOS で「初期5万円比最大DD%」および「定常ブロックブートストラップ（$b=5$, 10,000回）$	ext{MDD}_{95\%}$」を必ず評価する。
2. **`w_twap_5m_ratio` Q4 崩壊および WMR 5分計測窓（15:57:30–16:02:30）位相ズレリスク**: EURUSD `w_twap_5m_ratio` Q4（`> 0.470`, $n=282$）は `+0.1p` `53.55%`（BE `54.05%` 割れ, $	ext{EV}=-0.0094$）を示した。**開封前の後付け除外は厳禁**とし、IS確定境界固定のまま W51 OOS の事前登録済み診断軸へ固定登録する。

---

## 4. 次週 `GSR-2026W51` One-Shot OOS（2022–2026）不変契約
1. **一次評価主契約（唯一の合否基準・改変および事後救済厳禁）**:
   - **`Scheme 1: EURUSD ALL_POOLED`**（無フィルター、`move15m_atr >= 1.5`, `15:59 London` 確定 ➔ `16:00 London Open[t+1]` ➔ `16:05 London Open[t+6]` 厳密300秒、同値LOSE、固定1,000円）。
   - 合格基準：`+0.1p` $	ext{CLB}_{97.5\%,t} > 0$、かつ `+0.2p` 勝率 `> 54.0541%`、かつ最大DD $\le 25\%$。
   - **開封前に `w_twap_5m_ratio` や `phi_urp` でフィルターを足すことを厳禁**とする。
2. **事前登録済み副次契約**:
   - **`Scheme 4: 2通貨リスク平価（上限1,000円）`**（主契約 FAIL 時の合否差し替え厳禁）。
3. **事前登録済み診断出力（W51 OOS 同時出力必須）**:
   - IS vs OOS 共変量シフト比較（`atr14_pips`, `pre_15m_range_pips`, `move15m_atr`, `w_twap_5m_ratio`, `phi_urp`, BUY/SELL比率）
   - EURUSD 非累積診断：BST vs GMT、BUY vs SELL、年次（2022–2026）、**IS確定境界固定の `w_twap_5m_ratio` 4区間（`<=0.304`, `(0.304,0.388]`, `(0.388,0.470]`, `>0.470`）**
   - **WMR 5分窓位相ズレ診断**: 保有5分間の分足経路分解（前半2分 `Open[t+1]→Open[t+3]` [16:00–16:02] vs 後半3分 `Open[t+3]→Open[t+6]` [16:02–16:05] の順行中央値・勝率）
   - **順序リスク診断**: ピーク比最大DD%・初期5万円比最大DD%・定常ブロックブートストラップ（$b=5$, 10,000回）$	ext{MDD}_{95\%}$

---

## 5. ガバナンス公式見解（12/1 監査メモ：OOS物理分離方式）
- 現行の `allow_oos=False`（2022-01-01以降の行をOHLC数値変換前に物理スキップ）方式は、現行ガバナンス v1.2 に適合しており **OOS汚染なし・過去研究の再実行不要** と正式認定する。
- 次期ガバナンス **v1.3（W51以降の新規探索・物理分離スクリプト整備）** にて、IS専用・OOS専用CSVの物理ファイル分離および厳格JSON `null` 出力規約へ移行する。
