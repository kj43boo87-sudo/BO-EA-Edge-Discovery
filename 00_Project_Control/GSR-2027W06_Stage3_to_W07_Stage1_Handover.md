# GSR-202701-W2-TUE 第3工程 → 次週（GSR-2027W07 Frontier B 最終価格オンリー決戦）第1工程 引き継ぎ書

🏷️ [TRACE: GSR-202701-W2-TUE | 次週引き継ぎ（GSR-2027W07 Frontier B: 3通貨クロスセクショナル相対強度・ファクター分解 `GSR-FXCS-001`［FX主要3通貨・価格オンリー最終決戦］＆ W08 ピボット卒業ゲート刻印） | `GSR-FXSWG-001` `IS_FAIL_PERMANENT_FREEZE` 確定・KC01 21+10更新]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W06; GSR-FXSWG-001; GSR-2027W06_decision.md; GSR-2027W06_Executive_Audit_and_Weekly_Summary_2026-12-29.md; OWNER_FAST_CLOSE_AND_DIRECTOR_DISCRETION_APPROVED_2026-12-29_JST; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0
record_id: GSR-202701-W2-TUE
session_title: 第3工程から次週（GSR-2027W07 Frontier B 最終決戦）第1工程への引き継ぎ指示書
case_id: GSR-202701-W2-TUE
parent_case_id: GSR-2027W06
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-FXSWG-001 permanently frozen; zero OOS touched; Spark audit waived by owner fast-close with Director independent Python reconciliation; W07 pivots to Frontier B Cross-Sectional GSR-FXCS-001 as final price-only FX milestone with explicit W08 graduation/pivot gate)
oos_locked: true (IS 2015-2021 only; oos_rows_inspected=0; USDJPY/EURUSD untouched)
-->

- **発行日**: `2026-12-29 JST`
- **配布原則**: 本書は M1 Pro `00_Project_Control`・Repo 第3工程ミラー・Repo 第1工程ミラー・Google Drive 第3工程フォルダ（`執行監査・週次総括・Git資産整理`）・Google Drive 第1工程フォルダ（`トレード手法の市場調査＆データ点検`）の **3 拠点計 5 コピーすべてにバイト完全同一・単一 SHA-256** で同期する。
- **参照裁定書**: `GSR-2027W06_decision.md`（SHA-256: `3057a5c52e2b8e9d7fab42d4d85d51f66f1c0272faa8bb7808d77c1e8a11b02e`）
- **参照週次総括書**: `GSR-2027W06_Executive_Audit_and_Weekly_Summary_2026-12-29.md`（SHA-256: `6c6679af85552df0565104bc2e1f1a6e3d7c457bd7d047dafd3cd0809fb9c7fe`）
- **Spark 独立監査ステータス**: **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**（オーナー承認ファストクローズにより省略・ゼロ捏造原則厳守。IS `0/2` 不通過・OOS 未開封・EA 不採用の単独棄却につき許容／総監督 Python 独立検算で全保存則・HAC/Bonf・Cochran Q・WF・Mode 1 一致確認済）
- **参照 SHA-256 マニフェスト**: `GSR-2027W06_SHA256_MANIFEST.json` / `.txt`（第3工程確定版）

---

## 1. 完全撤退・永久凍結領域（通算 21 戦略・10 敗因：再検証・単純反転・事後救済 永久禁止）

W46〜W06（通算 21 戦略・10 構造敗因）を経て、以下の **4 大領域からの完全撤退** を確定する：

1. **5 分バイナリーオプション（`BO_STANDARD`）全般**: W46–W02 全 IS 棄却 ＋ 2 回の One-Shot OOS 敗退。
2. **定時フィキシング逆張り全般**: 東京仲値 09:55・NY カット 10:00・ロンドン 16:00。
3. **イントラデイ ロンドン M30 アジアレンジブレイク順張り全般**: W03 `FXSES-001`・W04 `FXREG-001 [USDJPY]`・W05 `FXREG-001 [AUDJPY]`（One-Shot OOS 敗退）。
4. **単一通貨・価格オンリー D1 マルチデイ方向当て TSMOM（Frontier A 初陣）**: W06 **`GSR-FXSWG-001`**（Track A ブレイク継続 `n=211, s01_base +0.0461 R, CLB -0.2780, Bonf(2) -0.3251, WF後半 -0.1398, 正通貨 1/3, Mode 1 DD 27.85%, Mode 2-A DD 26.42%, 最大連敗 23`／Track B 押し目再開 `n=209, s01_base -0.0825 R, CLB -0.3393, DD 37.91%`／`EXIT_B` も `0/2` 不通過 → **`IS_FAIL_PERMANENT_FREEZE`**）。
   - **W06 永久禁止の事後救済抜け道**: `AUDJPY` 単独（`+0.4171 R, CLB -0.1949`）、`|z_mom_60d| < 0.50`（`+0.5289 R`）、`n=9` 孤立セル（`+2.8521 R`, `PSEUDO_PLATEAU_WARNING=True`）、NY冬時間 `EST` 単独（`+0.6341 R`）、`SELL` 単独（`+0.3209 R`）、単純符号反転（`+0.0985 R, CLB -0.1348`）、SL / Donchian / z 閾値の微修正。

---

## 2. OOS 消費台帳（W06 完全非接触・無傷維持）

| 資産・帯域 | OOS 保護状態 | 消費履歴・統治ルール |
| :--- | :---: | :--- |
| `USDJPY` 2022–2026 東京 09:55 帯 | **`CONSUMED_VIEWED_EVAL_LOCKED`** | W49 で消費済・未使用主張永久禁止 |
| `EURUSD / GBPUSD` 2022–2026 ロンドン 16:00 帯 | **`CONSUMED_VIEWED_EVAL_LOCKED`** | W51 で消費済・未使用主張永久禁止 |
| `AUDJPY` 2022–2026 ロンドン M30 帯 | **`CONSUMED_VIEWED_EVAL_LOCKED`** | W05 で消費済・未使用主張永久禁止 |
| **`USDJPY / EURUSD` 2022–2026 非フィキシング帯域** | **`UNTOUCHED_LOCKED`** | **W06 も完全非接触（`oos_rows_inspected = 0`）・完全温存維持** |
| `AUDJPY` 2022–2026 非ロンドン M30 帯域 | **`CAREFUL_GOVERNANCE_NOTE`** | W06 は完全非接触（`oos_rows_inspected = 0`）。将来別時間軸で扱う場合も厳格な汚染開示を義務化 |

---

## 3. 次週 `GSR-2027W07` ミッション：Frontier B 3通貨クロスセクショナル相対強度（`GSR-FXCS-001`）— 【FX主要3通貨・価格オンリー最終決戦】

オーナー委任方針（`OWNER_FAST_CLOSE_AND_DIRECTOR_DISCRETION_APPROVED_2026-12-29_JST`）に基づき、次週 **`GSR-2027W07`** は以下を正式実行する：

- **候補ID（仮）**: **`GSR-FXCS-001`**（`FRONTIER_B_CROSS_SECTIONAL_3PAIR_RELATIVE_STRENGTH_AND_FACTOR_DECOMPOSITION`）
- **戦略的位置づけ**: **FX 主要 3 通貨（`AUDJPY / USDJPY / EURUSD`）・既存価格データのみ（IS 42 本番 Parquet、追加外部データなし）からのエッジ探索における【最終決戦（1戦区切り）】**。
- **コア仮説（単一通貨の方向当てからの完全卒業）**:
  - W46〜W06 で全敗した「単一通貨の絶対方向当て」を完全に終了し、3 通貨の同時リターンから共通マクロ波（円要因・ドル要因）を構造的に相殺する **クロスセクショナル相対強度（強い通貨ロング × 弱い通貨ショート / 合成 `AUDUSD`・`EURJPY` 相当の相対 Z スコア乖離・レジーム中立スプレッド）** をゼロベース事前登録（`M = 1..2`, IS 2015–2021 限定, `oos_locked = True`）で検証する。
- **Stage 1 事前設計の必須確認項目**:
  1. 同時 2 ポジション（ロング＋ショート・各 `0.01 lot`）における 50,000円・国内 25 倍必要証拠金（目安 `8,000〜10,500円`・維持率 `~500%`）および 2 脚同時スプレッド＋スワップ税比率の Pure Label-Free 事前計測。
  2. 2 脚合算の合成リターン分散・相関構造（共通円/ドルファクター相殺率）および 10 営業日非重複クールダウン下の検出力（理論 SE）事前診断。
  3. 3 通貨同時タイムスタンプ整合（完全因果 `available_at <= decision_ts_ms`、未来参照ゼロ、欠損日同時除外の母数保存則）。

### 3.1 明示的卒業 ＆ ピボットゲート（W08 意思決定契約）

> **【公式卒業・ピボットゲート（事前凍結）】**
> もし **`GSR-2027W07` Frontier B（`GSR-FXCS-001`）でも IS 不通過（0 通過）となった場合**、オーナー委任方針に基づき **「FX 主要 3 通貨・価格データオンリー探索」を正式卒業** とする。W08 以降は既存 FX 価格データへのさらなる派生焼き直しを一切禁止し、以下のいずれかへ明確に戦略ピボットする：
> 1. **フェーズ 2（外部経済・キャリーファクター結合）**: FRED 日米豪金利差・実スワップ（プラススワップ側キャリー整合）・クロスアセット指標（VIX / S&P500 / 金価格連動）を因果結合したマクロ・キャリー検証。
> 2. **フェーズ 3（別市場への防弾検証工場横展開）**: 本プロジェクトで完成した防弾検証インフラ（`gsr_audit_core` + KC01 + Command Bus）を、構造的リスクプレミアムが存在する別市場（株価指数・金 `XAUUSD`・日本/米国株・暗号資産等）へ横展開。

---

## 4. 次週 `GSR-2027W07` 第1工程 必須運用契約（KC01 ＆ 不変基盤）

1. **KC01 知識ベース（Stage 1 参照義務）**: W07 第1工程の設計・探索開始前に必ず `knowledge/compiled/stage1_label_free_brief.md` および `knowledge/compiled/explored_space_matrix.md` を参照し、既凍結 **21 戦略・10 敗因**（今回追加の `GSR-FXSWG-001` および `FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG` 含む）との重複・再発を機械的に排除すること（Stage 1 で成績数値を参照してはならない）。
2. **不変実行基盤（0 バイト非改変）**: 凍結済み `gsr_audit_core v1.0.0` および IS 専用 `float64` Parquet 42本（v1.3 SHA-256: `de7655d2...72e09f7`）をそのまま利用し、`oos_locked = True`（IS 2015–2021 限定・`oos_rows_inspected = 0`）を厳守すること。
3. **リソース共存制約**: `max_workers <= 4`・内部スレッド全 `"1"` 固定、親・子合算 RSS 警戒 `22.0 GiB` / 上限 `24.0 GiB`、システム空き RAM 下限 `10.0 GiB`。

---

## 5. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「なぜ Frontier B（クロスセクショナル相対強度）だけが、FX 価格オンリー最後の理論的防波堤なのか？」**:
  - 単一通貨ペア（例：`USDJPY` や `AUDJPY`）のリターンは `r_AUDJPY = f_AUD - f_JPY + eps` であり、米金利・日銀政策・世界株リスクオン/オフといった巨大な共通マクロ波が分散の過半を占める。W06 で 23 連敗と `SE = 0.164` を生んだ主因もこの単一通貨マクロ分散にある。一方、同時刻に 3 通貨から相対最強ロング × 相対最弱ショートを組めば（例：`AUDJPY` ロング ＋ `USDJPY` ショート = 実質 `AUDUSD` クロス、あるいは `EURUSD` ＋ `USDJPY` = 実質 `EURJPY`）、共通ファクターが相殺され、真の通貨間相対モメンタム／平均回帰だけが低分散で抽出できるか否かを 1 戦で白黒つけられる。
- **ちゃぶ台返し②：「W07 が不通過でも『卒業ゲート』により研究は前進する」**:
  - 価格オンリー FX 3 通貨のあらゆる時間軸（5分BO・定時フィキシング・M15・M30ロンドン・D1マルチデイ・3通貨クロスセクショナル）を完全ゼロリーク・フルティック Bid/Ask で踏破した事実は、世界でも稀な完全反証済みベースラインとなる。W07 でエッジが出れば OOS へ、出なければ迷わず外部金利差/別市場へ進む——この明確な分岐設計こそが次週最大の武器である。

<!-- RESEARCH_TRACE_END -->
