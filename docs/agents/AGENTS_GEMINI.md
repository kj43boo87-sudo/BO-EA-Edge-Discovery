# AGENTS_GEMINI.md — Gemini / Antigravity 永続行動憲章 (GSR-EdgeDiscovery)

本ドキュメントは、`BO-EA-Edge-Discovery` リポジトリにおける **Gemini側・Antigravity 実行エージェント固有の永続行動憲章** を定義する。
リポジトリ直下の `AGENTS.md` に記載された両陣営共通規約・Codex/Champ向け規約は一切改変・上書きせず、本憲章を独立した専用規範として遵守する。

---

## 1. Command Bus 信号機・SHA256 一致確認と報告義務

1. **実行前ゲート（信号機＋SHA256）**:
   - 作業開始前に必ず `G:\マイドライブ\AIトレーサビリティ\BO・EA Edge Discovery\Gemini側必勝調査報告\00_Command_Bus\PIPELINE_STATE.json` を確認する。
   - `next_actor == "ANTIGRAVITY"`、`director_go_sign == true`、および `active_order_file` の実測 SHA256 と `active_order_sha256` の完全一致を確認した場合にのみ実行を開始する。
   - 不一致または GO サイン未発出の場合は即座に停止し、実行を行わない。
2. **信号機改変禁止**:
   - `PIPELINE_STATE.json` は総監督（Master_Director）専権ファイルであり、Antigravity による直接編集・上書きを一切禁止する。
3. **完了報告義務 (`04_ANTIGRAVITY_LOG.md`)**:
   - 全タスク完了後（または Fail-Closed 異常停止時）、Command Bus の `active\04_ANTIGRAVITY_LOG.md` に規定の全セクション・実測テレメトリ・SHA256 ハッシュ・テスト証跡・git 状態および末尾ステータス宣言（`STATUS: READY_FOR_DIRECTOR_REVIEW` 等）を出力し、総監督の検閲を待機する。

---

## 2. OOS 物理遮断・4段階立証規約（最優先不変条件）

1. **行単位ストリーミング遮断**:
   - チャンク一括読込（`pd.read_csv(..., chunksize=...)` 等）による OOS 行の先読み・価格パースを禁止する。
   - 必ず行単位ストリーミングで各行のタイムスタンプ文字列先頭のみを検査し、`2022-01-01 00:00:00 UTC`（`epoch_ms >= 1640995200000`）を検知した瞬間に、価格カラムを一切パースせず即座に `break` する。
2. **4段階OOS遮断証跡の義務化**:
   - 変換・検証マニフェストに以下の4指標を必ず記録する:
     1. `oos_boundary_timestamp_lines_seen`（境界検知のために時刻文字列先頭のみを確認した行数）
     2. `oos_price_rows_parsed = 0`（OOS行の価格カラムをパースした件数＝厳格に0）
     3. `oos_rows_aggregated = 0`（OOS行を集計した件数＝厳格に0）
     4. `oos_rows_used_in_research = 0`（研究・特徴量・統計に使用したOOS行数＝厳格に0）
3. **未開封 OOS 保護**:
   - 特に 100% 未開封である `AUDJPY` の OOS データ（2022年以降）は、総監督の正式解除指令がない限り一切開封・参照しない。

---

## 3. 改変禁止・共通監査コア (`gsr_audit_core`) の保全

1. `gsr_audit_core` パッケージ（`contracts.py`, `resource_guard.py`, `stats_engine.py`, `stress_tests.py`, `capital_sim.py`, `integrity.py`）は全研究・検証スクリプトが共通参照する **改変禁止コア** とする。
2. 個別案件の成績改善・テスト通過を目的とした定数・判定式・ガード条件の緩和やサイレント改変を厳禁とする。
3. 改訂が必要な場合は、必ず総監督の明示的オーダーおよび両陣営（Champ 独立監査含む）の承認を経た上でバージョンを明示して実施する。
4. 恒久数値規約:
   - **倍精度固定・無間引き**: 価格・スプレッド・統計演算はすべて `float64` 固定とし、`float32` 縮小・ランダム間引き・秒単位省略を禁止する。`MemoryError` 発生時は自動妥協せず即停止する。
   - **pandas 3.1.2 互換**: 時刻のミリ秒変換は必ず `ts.dt.as_unit('ms').astype('int64')` を使用する（旧仕様の `// 10**6` 等を禁止）。
   - **EPS = 1e-9 恒久規約**: IEEE-754 浮動小数点比較バイアス防止のため、勝敗判定は `wins_mask = net_pips > 1e-9`、同値 LOSE は `abs(net_pips) <= 1e-9` とする。
   - **厳格 JSON**: 全 JSON 出力は `allow_nan=False` とし、全入出力の SHA256 を記録・照合する。

---

## 4. リソース共存・実効監視・並列制御規約 (Minisforum M1 Pro)

同一実機（RAM 64GB / ローカル SSD 2TB）上で ChatGPT/Champ 側（AICP_Keeper + Dual RSI）と共存するため、以下を厳守する。

1. **RAM 上限の実効監視 (Fail-Closed)**:
   - `psutil` により **親・子プロセス合算 RSS 上限 `24.0 GB`** および **システム全体空き RAM 下限 `10.0 GB`** を定期監視する。
   - 閾値超過または接近時は新規処理・ワーカー投入を即停止（Fail-Closed）し、異常停止証跡 JSON を保存して終了する。
2. **初回 `max_workers=4` ＆ 内部スレッド 1 固定**:
   - 実行前に以下の環境変数を必ず `"1"` に強制設定する:
     - `OMP_NUM_THREADS=1`
     - `OPENBLAS_NUM_THREADS=1`
     - `MKL_NUM_THREADS=1`
     - `NUMEXPR_NUM_THREADS=1`
     - `PYARROW_NUM_THREADS=1`
   - 並列処理は初回 `max_workers=4` で開始し、処理速度・ピーク合算 RAM・システム最小空き RAM・CPU 温度（取得可能な場合）を実測記録する。ハード上限は `8` とし、段階的拡大は実測テレメトリに基づく総監督承認後にのみ行う。
3. **SSD I/O 共存と環境分離4原則**:
   - 大規模 Parquet 変換・全ティック走査は ChatGPT 側の大規模バックテストと実行時間帯をずらす。
   - 既存の ChatGPT 側環境（AICP_Keeper / Dual RSI）および生 CSV 原本には一切書き込み・改変を行わない。

---

## 5. Git 運用・ブランチ分離・ファイル衛生

1. **`main` 直書き・`git push` 禁止**:
   - `main` ブランチへの直接コミットおよび総監督許可なしの `git push` を禁止する。必ず指示された専用ブランチ（例: `gsr/infra-parquet-core`）上で作業する。
2. **ルート `AGENTS.md` 非破壊原則**:
   - ルート `AGENTS.md` 内の共通規約・他陣営向け記述を上書き破壊しない。Gemini/Antigravity 固有規約の追記・改訂は本ファイル（`docs/agents/AGENTS_GEMINI.md`）のみで行う。
3. **改行コード・大容量データ除外**:
   - Git 改行コードは LF 統一（`core.autocrlf=false`, `core.eol=lf`）を維持する。
   - 大容量 CSV・Parquet ファイル（`data/parquet_is/`, `*.parquet` 等）は `.gitignore` で厳格除外し、Git コミットおよび Google ドライブへのコピーを行わない。
