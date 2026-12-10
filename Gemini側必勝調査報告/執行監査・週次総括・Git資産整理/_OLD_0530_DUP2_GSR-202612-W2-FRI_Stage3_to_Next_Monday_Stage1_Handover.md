# GSR-202612-W2-FRI 第3工程 → 次週月曜（GSR-2026W52）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202612-W2-FRI | 次週月曜引き継ぎ（GSR-2026W52） | GSR-LDNFIX-002 永久凍結・v1.3物理IS/OOS分離移行および新規IS仮説探索]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2026W51; GSR-LDNFIX-002; GSR-202612-W2-FRI; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md
record_id: GSR-202612-W2-FRI
session_title: 第3工程から次週月曜（GSR-2026W52）第1工程への引き継ぎ指示書
case_id: GSR-202612-W2-FRI
decision: REJECTED (GSR-LDNFIX-002 Permanently Frozen) -> New IS Exploration (GSR-2026W52)
oos_locked: true (次週新規仮説のOOSは物理分離・完全未開封)
-->

- **発行日**: 2026-12-11 (JST)
- **配布原則**: 本書は `00_Project_Control`・第3工程フォルダ・第1工程フォルダの3拠点すべてに **バイト完全同一・単一SHA256** で同期する。
- **最重要原則**: W51で棄却された `GSR-LDNFIX-002` に対するOOSデータを用いた事後救済・再チューニング（`GMT` 限定、`w_twap_5m` フィルタ追加、`16:02` 遅延エントリー化等）は **永久禁止** とする。

## 1. 永久除外・失格リスト（再検証・延命・事後救済厳禁）
- `GSR-CLIMAX-001` / `GSR-PULLBACK-001` / `GSR-FAKEOUT-001` / `GSR-SURVEY-001` / `BO-EUR-004` / `BO-EUR-005`（W46以前）
- `GSR-EXHAUST-001` / `GSR-SHOCKDECAY-001`（W47）
- `GSR-TKYFIX-001` の `WEAK_SUB`（TRAP-06）、`GSR-TKYFIX-002`（W49 OOS棄却・`GSR_TKYFIX_002.mq4` 凍結）、`GSR-NYCUT-001`（W49 永久凍結）
- **`GSR-LDNFIX-002`（EURUSD / GBPUSD ロンドン16:00無フィルター・ベースライン、Scheme 1〜4 全枠）**: W51 One-Shot OOS（2022–2026）にて Gate 2・Gate 3・Gate 5 不合格（`OOS_FAIL`）。**永久凍結・`GSR_LDNFIX_002.mq4` 実装中止**。

## 2. 次週 `GSR-2026W52` 第1工程ミッション（v1.3物理IS/OOS分離＆新規仮説探索）

1. **v1.3 物理ファイル分離ガバナンスの適用（必須）**:
   - 生M1データ（517MB）からの機会台帳生成にあたり、**IS専用（2015-01-01〜2021-12-31 UTC）** と **OOS専用（2022-01-01以降）** を物理的に別ファイル（およびOOS暗号化／アクセス隔離）として分離する。第1工程（IS探索）ではOOS物理ファイルを一切読み込まない。
   - JSON出力は `unknown` 文字列の混入を廃し、未実行・未確定項目は厳格に `null` または `status` 列挙型で出力する。
2. **新規探索候補（IS 2015–2021 限定・事前登録ベースライン比較）**:
   - **候補A（`GSR-NYOPEN-001` 仮称）**: NY勢参入・ロンドン昼休み明け（13:30–14:30 UTC / 指標発表非重複枠）の流動性急変後の平均回帰 vs 順張りブレイクアウト構造（EURUSD / USDJPY）。
   - **候補B（`GSR-COMPR-001` 仮称）**: アジア時間〜ロンドン序盤の極小ボラティリティ圧縮（ATR圧縮分位）からのロンドンオープン初動（08:00 London）順張りブレイクアウト（5分満期・トレンド追随型により、固定時刻フィキシング逆張りの共変量シフト脆弱性を回避する設計）。
3. **W51 からの運用是正事項**:
   - ローカル実行により第2工程スクリプト（`.py`）を微修正した場合は、必ず **ローカル最新 `.py` を Google Drive 第2工程フォルダへ上書き同期** し、マニフェスト記載SHA256との不一致（今回 `011298bb...` vs `32287f21...`）を再発させないこと。

<!-- RESEARCH_TRACE_END -->
