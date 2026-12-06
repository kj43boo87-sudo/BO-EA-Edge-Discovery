# GSR-202612-W1-FRI 第3工程 → 次週月曜（GSR-2026W51）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202612-W1-FRI | 次週月曜引き継ぎ（GSR-2026W51） | GSR-LDNFIX-002 One-Shot OOS（2022–2026）不変契約登録・フライング開封厳禁およびv1.3物理分離準備]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W50; GSR-LDNFIX-002; GSR-202612-W1-FRI; GSR-202612-W1-THU-SPARK-REAUDIT; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202612-W1-FRI
session_title: 第3工程から次週月曜（GSR-2026W51）第1工程への引き継ぎ指示書
case_id: GSR-202612-W1-FRI
decision: PASS_CANDIDATE (W51 One-Shot OOS Contract Registered)
oos_locked: true
-->

- **発行日**: 2026-12-04 (JST)
- **配布原則**: 本書は `00_Project_Control`・第3工程フォルダ・第1工程フォルダの3拠点すべてに **バイト完全同一・単一SHA256** で同期する。
- **フライング開封厳禁**: 2026-12-04（金）時点では `oos_locked: true` を維持し、OOS開封は次週 `GSR-2026W51` 工程でのみ実行する。

## 1. 永久除外・失格リスト（再検証・延命・事後救済厳禁）
- `GSR-CLIMAX-001` / `GSR-PULLBACK-001` / `GSR-FAKEOUT-001` / `GSR-SURVEY-001` / `BO-EUR-004` / `BO-EUR-005`（W46以前）
- `GSR-EXHAUST-001` / `GSR-SHOCKDECAY-001`（W47）
- `GSR-TKYFIX-001` の `WEAK_SUB`（TRAP-06）、`GSR-TKYFIX-002`（W49 OOS棄却・`GSR_TKYFIX_002.mq4` 凍結）、`GSR-NYCUT-001`（W49 永久凍結）
- **`GSR-LDNFIX-002` における `Scheme 2`（GBPUSD単独: DD 43.15%〜43.35%）および `Scheme 3`（2通貨独立1,000円×2: DD 30.80%〜32.72%）**: DD上限25%超過のため公式除外（失格）

## 2. 次週 `GSR-2026W51` 最優先ミッション：`GSR-LDNFIX-002` One-Shot OOS（2022–2026）不変契約
1. **一次評価主契約（唯一の合否基準・改変および事後救済厳禁）**:
   - **`Scheme 1: EURUSD ALL_POOLED`**（無フィルター、`move15m_atr >= 1.5`, `15:59 London`確定 ➔ `16:00 London Open[t+1]` ➔ `16:05 London Open[t+6]` 厳密300秒、同値LOSE、固定1,000円）。
   - 合格基準：`+0.1p` $	ext{CLB}_{97.5\%,t} > 0$、かつ `+0.2p` 勝率 `> 54.0541%`、かつ最大DD $\le 25\%$。
   - **開封前に `w_twap_5m_ratio` や `phi_urp` でフィルターを追加することを厳禁**とする。
2. **事前登録済み副次契約**:
   - **`Scheme 4: 2通貨リスク平価（上限1,000円）`**（主契約 FAIL 時の合否差し替え厳禁）。
3. **事前登録済み診断出力（W51 OOS 同時出力必須）**:
   - **IS vs OOS 共変量シフト比較**: `atr14_pips`, `pre_15m_range_pips`, `move15m_atr`, `w_twap_5m_ratio`, `phi_urp`, BUY/SELL比率。
   - **EURUSD 非累積診断**: BST vs GMT、BUY vs SELL、年次（2022–2026）、**IS確定境界固定の `w_twap_5m_ratio` 4区間（`<=0.304`, `(0.304,0.388]`, `(0.388,0.470]`, `>0.470`）**。
   - **WMR 5分窓位相ズレ診断**: 保有5分間の分足経路分解（前半2分 `Open[t+1]→Open[t+3]` [16:00–16:02] vs 後半3分 `Open[t+3]→Open[t+6]` [16:02–16:05] の順行中央値・勝率）。
   - **順序リスク診断**: ピーク比最大DD%・初期5万円比最大DD%・定常ブロックブートストラップ（$b=5$, 10,000回）$	ext{MDD}_{95\%}$。

## 3. v1.3 物理分離ガバナンスへの移行準備（W51以降）
- 現行 `allow_oos=False` 方式は v1.2 適合（OOS汚染なし・過去再実行不要）と総監督認定済み。
- W51 以降の新規探索およびデータ基盤整備において、IS専用・OOS専用CSVの物理ファイル分離および厳格JSON `null` 出力規約（v1.3）へ移行する。

<!-- RESEARCH_TRACE_END -->
