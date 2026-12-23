# GSR-2027W01 第2工程 独立性能監査レポート（Aegis / Spark）

🏷️ [TRACE: GSR-2027W01 | ai_id: spark | audit_verdict: FAIL (REJECT確定・恒久凍結) | Track A (GSR-CROSSLL-001) & Track B (GSR-FXVOL-001) 第2工程 IS結果 独立性能監査]

- **監査対象案件**: `GSR-2027W01`（Track A: `GSR-CROSSLL-001` ／ Track B: `GSR-FXVOL-001`）
- **監査エージェント**: Aegis（ペルソナ：Spark / 独立監査・反証特化）
- **監査日時**: `2026-12-24 JST`
- **OOS保護状態**: `oos_locked = TRUE`（`00_GSR_Command_Bus_Dashboard` 実物確認済 / AUDJPY・EURUSD・USDJPY 2022–2026 OOS 100% 未開封ロック維持）

## 1. 監査総括・独立判定（Audit Verdict）
- **`audit_verdict`**: **`FAIL`**（両トラック完全棄却・恒久凍結 `REJECT` を全面支持）
- **Track A (`GSR-CROSSLL-001`) 判定**: **`FAIL`**（完全棄却・恒久凍結）
- **Track B (`GSR-FXVOL-001`) 判定**: **`FAIL`**（完全棄却・恒久凍結）
- **裁定要旨**:
  1. Google Drive 上から実物取得した第2工程確定 CSV 4本（`stage2_track_a_plateau_gsr_2027w01.csv`, `stage2_track_a_marginals_wf_gsr_2027w01.csv`, `stage2_track_b_fx_summary_wf_gsr_2027w01.csv`, `stage2_track_b_fx_marginals_wf_gsr_2027w01.csv`）の独立再計算により、報告された全主要指標・母数保存則（Track A）・全スライス赤字の事実が小数点桁レベルで完全一致（`EXACT_MATCH`）することを確認した。
  2. Track A は `+0.0p` 時点で勝率 `48.257%`・平均純獲得値幅 `-0.01511 pips` の完全なランダムウォーク（ドリフトゼロ近傍）であり、符号反転バグによる偽陰性の可能性は数理的に完全に否定される（符号完全反転でも `+0.0p` 勝率 `49.9631%`・EV `-0.07568`）。
  3. Track B は 3通貨合計・全7年間・全セッション・全特徴量四分位・両方向すべてで `mean_r < 0`・`clb_pass = False` であり、RR 1:2.0 の損益分岐勝率（コスト0で `33.333%`）に対して実測勝率 `30.065%`・`E[R] = -0.26031 R` と構造的に破綻している。さらに `+0.1p` 当たり `-0.02489 R` の線形コスト勾配から逆算される SL 幅の調和平均は **`4.017 pips`**（AUDJPY `5.034p` / EURUSD `3.697p` / USDJPY `3.989p`）であり、ボラティリティ圧縮条件が SL 幅を極小化させてスプレッド税を自滅的に増幅させる「圧縮-SLパラドックス」を確認した。
  4. **【監査透明性注記（環境制約）】**: Spark 側セッションの Google Drive 検索 API 制約により `.py` / `.json` バイナリ SHA-256 実測は未実施のため、Track B 残余 `138` 件の除外内訳確認および全9資産のローカル SHA-256 証跡保全を第3工程の必須完了条件として付記する（※第3工程の総監督一次JSON精査により、残余 `138` 件はすべて `skipped_missing_entry_m1`＝AUDJPY `51`＋EURUSD `31`＋USDJPY `56` であることが確定済）。

## 2. 必須監査ポイント 5項目の独立検算結果

### 2.1 Gate 1：SHA-256 ＆ 実装コード監査（偽陰性チェック含む）
- **CSV 4本の実物数値突合**: `EXACT_MATCH`（Track A / Track B の全報告値・EV・HAC CLB・PnL・PF が小数点桁レベルで一致）
- **OOS物理ロック確認**: `VERIFIED`（`oos_locked = TRUE`、`main_head_short = d55aff6`、`health_status = HEALTHY`）
- **偽陰性（符号反転バグ等）反証**: `DISPROVEN`（Track A 逆方向 `+0.0p` 勝率 `49.9631%` / `+0.1p` 推定約 `48.28%` ≪ BE `54.0541%`、`EPS = 1e-9` 同値LOSE処理も `2,651` / `2,463` 件として正常動作）
- **`.py` / `.json` ローカル SHA-256 実測**: `DEFERRED_TO_STAGE3`（第3工程ローカル検証にて全資産ハッシュ保全を実施）

### 2.2 母数保存則の厳格突合
- **Track A (`GSR-CROSSLL-001`)**: `69,413 (Win) + 77,068 (Strict Lose) + 2,463 (Draw->LOSE) = 148,944`（`EXACT_MATCH`）。`eurusd_confirm_sign` 分割（`27,105 + 121,839`）、全1Dマージナル、年次（2015–2021）、WF分割（`82,458 + 66,486`）、および 192セル（ALL 64 / sign+1 64 / sign-1 64）すべて 1件の脱落もなく完全一致。
- **Track B (`GSR-FXVOL-001`)**: 実行母数 `10,371`（AUDJPY `2,266` + EURUSD `5,041` + USDJPY `3,064`）内の全軸完全一致。残余 `138` 件（`11,285 - 10,371 - 776`）は `skipped_missing_entry_m1`（AUDJPY `51` + EURUSD `31` + USDJPY `56` = `138`、`skipped_invalid_sl = 0`）と一致（仮に全138件が `+2.0 R` 全勝でも全体 `E[R] = -0.2306 R` で FAIL 不変）。

### 2.3 非累積3D Plateau ＆ サブスライスの抜け道チェック
- **Track A**: 非累積3D Plateau 全64セル（ALL / `sign=+1` / `sign=-1`）で `clb_pass_p01 = False`（`0/64`）・`EV > 0` も `0/64`。ALL 最良セルでも `+0.1p` 勝率 `50.087%`（EV `-0.07340` / CLB `-0.10573`）、`+0.0p` でも `EV > 0` は `0/64`。
- **Track B**: 全3通貨・全7年間・全特徴量四分位・全5セッション・BUY/SELL両方向すべてで `mean_r < 0`・`clb_pass = False`。最良スライス（`LONDON_OPEN`, $n=1,315$）ですら勝率 `34.221%`・`mean_r = -0.08373 R`・`clb_97_5_r = -0.16231 R`。

### 2.4 資金管理（方式1 vs 方式2）および執行契約チェック
- **破産後負エクイティ表記の注記**: `m1_max_dd_pct = 5413.09%`（Track B）および `max_dd_pct = 41063.30%`（Track A）は、破産後も固定リスクを加算し続けた理論損益カーブ表記。次週以降の `gsr_audit_core` v1.0 本格適用では `ruin_flag`（残高0到達・DD 100%上限の公式審査モード）を標準適用すること。
- **方式2（国内25倍・50,000円資金）**: `fixed001` 純損益 `-124,333.47円`（Max DD `249.02%`）、`capped003` 純損益 `-372,253.63円`（Max DD `745.56%`）で完全失格。
- **同一バーSL/TP同時到達（SL先行 5件 / `0.048%`）**: 規定準拠。仮に全5件を `+2.0 R` 勝ちへ反転しても `mean_r` 改善幅は `+0.00145 R` に過ぎず判定不変。

## 3. 次週 `GSR-2027W02`（凍結済み `gsr_audit_core` v1.0 ＋ 15秒 IS Parquet 基盤）への構造的提言
1. **【5分BO向け】「全時間帯・対称リード・ラグ」からの完全撤退と、既知イベント境界における秒単位・マイクロ位相構造への集中**（ただし過去永久凍結済みの定時フィキシング逆張り3戦＝`GSR-TKYFIX-002` / `GSR-NYCUT-001` / `GSR-LDNFIX-002` および既閲覧OOS帯域の焼き直しは厳禁）。
2. **【FX向け】「M15圧縮ブレイク＋タイトSL（調和平均4.0p）＋固定RR 1:2.0」の完全撤退と、スプレッドコストがSL幅の2%以下に収まる中〜長時間軸（M30〜H4保有）・非固定TP（時間決済／トレーリング）または流動性ショック後のH1〜H4回帰への構造転換**。
