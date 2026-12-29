# GSR-202701-W1-TUE 第3工程 → 次週（GSR-2027W06 パラダイム転換・未踏フロンティア）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202701-W1-TUE | 次週引き継ぎ（GSR-2027W06 パラダイム転換：Frontier A [H4/D1 マルチデイ経済リスクプレミアム] vs Frontier B [3通貨クロスセクショナル相対強度]） | `GSR-FXREG-001 [AUDJPY]` OOS_FAIL_PERMANENT_FREEZE 確定・3領域完全撤退・KC01実運用稼働]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W05; GSR-FXREG-001; GSR-202701-W4-SPARK; GSR-2027W05_decision.md; GSR-2027W05_Executive_Audit_and_Weekly_Summary_2026-12-29.md; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0
record_id: GSR-202701-W1-TUE
session_title: 第3工程から次週（GSR-2027W06 パラダイム転換）第1工程への引き継ぎ指示書
case_id: GSR-202701-W1-TUE
parent_case_id: GSR-2027W05
decision: OOS_FAIL_PERMANENT_FREEZE (GSR-FXREG-001 AUDJPY permanently frozen; AUDJPY 2022-2026 London M30 CONSUMED_VIEWED_EVAL_LOCKED) -> GSR-2027W06 PARADIGM SHIFT (Owner Selection: Frontier A vs Frontier B)
oos_locked: true (Stage 3 re-locked; USDJPY/EURUSD non-fixing bands UNTOUCHED_LOCKED)
-->

- **発行日**: `2026-12-29 JST`
- **配布原則**: 本書は M1 Pro `00_Project_Control`・Repo 第3工程ミラー・Repo 第1工程ミラー・Google Drive 第3工程フォルダ（`執行監査・週次総括・Git資産整理`）・Google Drive 第1工程フォルダ（`トレード手法の市場調査＆データ点検`）の **3 拠点計 5 コピーすべてにバイト完全同一・単一 SHA-256** で同期する。
- **参照裁定書**: `GSR-2027W05_decision.md`（SHA-256: `41115737d419acfd56d35543b217c1daecaa13b4e1979ec0a8a271f451396c9d`）
- **参照週次総括書**: `GSR-2027W05_Executive_Audit_and_Weekly_Summary_2026-12-29.md`（SHA-256: `992acbe7eb5a7060d16eb272014eb4f175495fe63406a2f168e3118a0d8761cf`）
- **参照独立監査**: `GSR-202701-W4-SPARK.md`（Aegis / Spark, `audit_verdict: FAIL`, SHA-256: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`）
- **参照 SHA-256 マニフェスト**: `GSR-2027W05_SHA256_MANIFEST.json` / `.txt`（第3工程確定版）

---

## 1. 完全撤退・永久凍結領域（再検証・単純反転・事後フィルター・小標本スライス救済 永久禁止）

W46〜W05（通算 19+1 戦・3 度の一発 OOS 全敗）を経て、以下の **3 大領域からの完全撤退** を正式確定する：

1. **5 分バイナリーオプション（`BO_STANDARD`）全般**: W46–W02 全 IS 棄却 ＋ 2 回の One-Shot OOS 敗退（W49 `GSR-TKYFIX-002`・W51 `GSR-LDNFIX-002`）。
2. **定時フィキシング逆張り全般**: 東京仲値 09:55 (`TKYFIX-001/002`)、NY カット 10:00 (`NYCUT-001`)、ロンドン 16:00 (`LDNFIX-002`)。
3. **イントラデイ ロンドン M30 アジアレンジブレイク順張り全般**: W03 `GSR-FXSES-001`、W04 `GSR-FXREG-001 [USDJPY]`、および W05 **`GSR-FXREG-001 [AUDJPY]`**（One-Shot OOS `n=130`, `+0.1p E[R] = -0.0484 R`, `CLB = -0.2424 R`, `+0.2p E[R] = -0.0533 R`, 黒字年 `1/5`, `SENS10 = -0.1782 R`, `OOS_FAIL_PERMANENT_FREEZE`）。
   - **W05 永久禁止の事後救済抜け道**: 金曜単独（`+0.4068 R, CLB -0.3709`）、`MID_60_90M`（`+0.1589 R, CLB -0.2318`）、`z in (0.00, 0.10]`（`+0.0814 R, CLB -0.3028`）、Mode 2-A 固定ロット（`+153円`）、パラメータ微修正、および `AUDJPY 2022–2026` ロンドン M30 帯域の OOS 再利用。

---

## 2. OOS 消費台帳（資産統治・不可逆遷移記録）

| 資産・帯域 | OOS 保護状態 | 消費履歴・統治ルール |
| :--- | :---: | :--- |
| `USDJPY` 2022–2026 東京 09:55 帯 | **`CONSUMED_VIEWED_EVAL_LOCKED`** | W49 `GSR-TKYFIX-002` で消費済・未使用 OOS 主張永久禁止 |
| `EURUSD / GBPUSD` 2022–2026 ロンドン 16:00 帯 | **`CONSUMED_VIEWED_EVAL_LOCKED`** | W51 `GSR-LDNFIX-002` で消費済・未使用 OOS 主張永久禁止 |
| **`AUDJPY` 2022–2026 ロンドン M30 アジアレンジブレイク帯** | **`CONSUMED_VIEWED_EVAL_LOCKED`** | **W05 `GSR-FXREG-001` で消費済・不可逆ロック完了・未使用 OOS 主張永久禁止** |
| `USDJPY / EURUSD` 2022–2026 非フィキシング帯域 | **`UNTOUCHED_LOCKED`** | W05 まで一切非接触・完全温存維持 |
| `AUDJPY` 2022–2026 非ロンドン M30（H4/D1 スイング・クロスセクショナル等） | **`CAREFUL_GOVERNANCE_NOTE`** | W05 用に `AUDJPY` 2022–2026 生データ自体はローカル隔離構築済。ロンドン M30 イントラデイ窓を未使用と主張することを永久禁止し、別時間軸で扱う際も厳格な汚染開示を義務化 |

---

## 3. 次週 `GSR-2027W06` 未踏フロンティア選択肢（オーナー選定待ち）

W06 以降は **「既閲覧 IS の派生改良（V2/V3）」を全面禁止** し、以下のいずれかの **完全新規・ゼロベース事前登録（`M = 1..2`, IS 2015–2021 のみ開封・`oos_locked = True`）** へパラダイム転換する：

### 選択肢 A — Frontier A: マルチデイ H4 / D1 スイング経済リスクプレミアム（Multi-Day Economic Risk Premium）
- **物理的動機**: イントラデイ 20:30 UTC 強制決済のノイズと `4〜6% R` のスプレッド税から構造的に脱却する。
- **基本構造**: H4 / D1 時間軸でのマルチデイ保有（SL `>= 30〜50 pips`、スプレッド税 `<= 2% R`）、ボラティリティ目標型トレンド継続／キャリー整合モメンタム／週次リバランスフローを、IS（2015–2021）上でゼロベース事前登録（`M = 1..2`）する。
- **検証留意点**: オーバーナイト・週末ギャップ・スワップコスト（またはスワップ中立性ストレステスト）と 50,000円 国内 25 倍レバレッジにおける 0.01 lot 実効リスク上限を Stage 1 事前設計に組み込むこと。

### 選択肢 B — Frontier B: 3 通貨クロスセクショナル相対強度・レジーム中立（Cross-Sectional 3-Pair Relative Strength / Regime-Neutral）
- **物理的動機**: 単一通貨のチャート形状ブレイクアウトから脱却し、一方向の円安／円高・ドル高／ドル安といったマクロ金利レジーム変化を構造的に相殺する。
- **基本構造**: 既存 IS 3 通貨（`AUDJPY`, `USDJPY`, `EURUSD`）の相対モメンタム／無次元化リターン乖離／通貨強弱スプレッドを用い、どのマクロレジームでも機能する相対価値・レジーム中立型シグナルをゼロベース事前登録（`M = 1..2`）する。
- **検証留意点**: 同時 2 ポジション（ロング＋ショート）の証拠金維持率・相関リスクを 50,000円 国内 25 倍の厳格枠内で事前計算し、Stage 1 Pure Label-Free で稼働率と相関構造を先に確定すること。

---

## 4. 次週 `GSR-2027W06` 第1工程 必須運用契約（KC01 ＆ 不変基盤）

1. **KC01 知識ベース（Stage 1 参照義務）**: W06 第1工程の設計・探索開始前に必ず `knowledge/compiled/stage1_label_free_brief.md` および `knowledge/compiled/explored_space_matrix.md` を参照し、既凍結 20 戦略・9 敗因（今回追加の `GSR-FXREG-001-AUDJPY_V2` および `FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT` 含む）との重複・再発を機械的に排除すること（Stage 1 で `director_audit_outcomes` の成績数値を参照してはならない）。
2. **不変実行基盤（0 バイト非改変）**: 凍結済み `gsr_audit_core v1.0.0` および IS 専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2...72e09f7`）をそのまま利用し、`oos_locked = True`（IS 2015–2021 限定・`oos_rows_inspected = 0`）を厳守すること。
3. **リソース共存制約**: `max_workers <= 4`・内部スレッド全 `"1"` 固定、親・子合算 RSS 警戒 `22.0 GiB` / 上限 `24.0 GiB`、システム空き RAM 下限 `10.0 GiB`。

<!-- RESEARCH_TRACE_END -->
