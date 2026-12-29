# GSR-2027W06 週次統合総括書（Frontier A 初陣 `GSR-FXSWG-001`：`IS_FAIL_PERMANENT_FREEZE` 確定・オーナー承認ファストクローズ・KC01 21+10 更新・W07 Frontier B 最終決戦へ移行）

🏷️ [TRACE: GSR-202701-W2-TUE | 最終裁定（REJECTED / IS_FAIL_PERMANENT_FREEZE 確定・GSR-FXSWG-001 永久凍結・OOS完全未開封・オーナー承認ファストクローズ・KC01 21+10更新・W07 Frontier B最終決戦） | GSR-2027W06 週次統合総括]
<!-- RESEARCH_TRACE_START
ai_id: gemini
project_id: edge-discovery
project_name: BO・EA Edge Discovery (Gemini側必勝調査報告)
trace_namespace: BOEA
source_trace_refs: GSR-2027W06; GSR-FXSWG-001; GSR-2027W06-S1-FXSWG-001; GSR-2027W06-S2-FXSWG-001; GSR-2027W06-S3-CLOSE; GSR-2027W06_decision.md; MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md; gsr_audit_core v1.0.0
record_id: GSR-202701-W2-TUE
session_title: GSR-2027W06 週次統合総括書（2026-12-29）
case_id: GSR-202701-W2-TUE
parent_case_id: GSR-2027W06
decision: REJECTED / IS_FAIL_PERMANENT_FREEZE (GSR-FXSWG-001 permanently frozen; zero OOS touched; Spark audit waived by owner fast-close with Director independent Python reconciliation; KC01 updated to 21+10; W07 Frontier B final price-only FX milestone mandated)
oos_locked: true (IS 2015-2021 only; oos_rows_inspected=0; USDJPY/EURUSD untouched)
-->

- **作成日**: `2026-12-29 JST`
- **準拠規定**: `MASTER_DIRECTOR_ROLE_PROMPT_v1.2.md`（SHA-256: `0caca9b9759cc28dfad5a50ef3952f2fac9b868d933b68b11d5592b36345dae9`）
- **参照公式裁定書**: `GSR-2027W06_decision.md`（SHA-256: `3057a5c52e2b8e9d7fab42d4d85d51f66f1c0272faa8bb7808d77c1e8a11b02e`）
- **Spark 独立監査ステータス**: **`WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY`**（オーナー承認ファストクローズにより省略・ゼロ捏造原則厳守。IS `0 / 2` 不通過・OOS 未開封・EA 不採用のため許容／総監督 Python 独立検算で全保存則・HAC/Bonf・Cochran Q・WF・Mode 1 一致確認済）
- **ローカルGit正本（M1 Pro）**: `C:\GSR_EdgeDiscovery\BO-EA-Edge-Discovery`（`core.autocrlf false` / `core.eol lf` / 統合ブランチ `gsr/2027w06-stage3-close`・`main 255eb83` 非改変・未 Push）
- **OOS 統治状態**: `oos_locked = True` / `oos_outcomes_locked = True` / `oos_rows_inspected = 0`（IS 2015–2021 42本 Parquet 専用、`USDJPY`・`EURUSD` OOS 非接触維持）

---

## 1. `GSR-2027W06` 全工程総括（Frontier A 初陣・IS 2015–2021 限定・完全ゼロベース `M=2`）

`GSR-2027W06` は、W05 完了後のオーナー Frontier A 選定を受け、既凍結 3 領域（5分BO・定時フィキシング・ロンドン M30 ブレイク）から完全に離脱した **NY クローズ `17:00 America/New_York` 5日制 D1 マルチデイ・スイング（最長 10 営業日保有）** にて、対照的 2 仮説 `M = 2`（Track A: D1 TSMOM ブレイク継続 vs Track B: D1 TSMOM 押し目再開）を完全ゼロベース事前登録で検証した。

### 1.1 第1工程（Pure Label-Free 構造プロファイリング・コミット `33b0137`）要約
- **NY クローズ 5日制 D1 リサンプリング品質**: 3 通貨（`AUDJPY`, `EURUSD`, `USDJPY`）すべて有効 D1 足 **`1,816`** 本（NY夏時間 `1,190` / 冬時間 `626`、M1 構成中央値 `1,438〜1,440` 本）、全 D1 ベースライン **`1,739`** 日/通貨（計 **`5,217`** 行・100% 母数保存則 PASS・右側打ち切り防止 `is_end_horizon_truncated` 各 `11` 日）。
- **ゼロベース `M=2` シグナル構造**: Track A CORE **`417`** 件（10営業日非重複 `181`）、Track B CORE **`292`** 件（10営業日非重複 `155`）、両トラック同日重複は全 5,217 日中わずか **`1`** 件と構造的にほぼ完全直交。
- **スプレッド税目標達成 (`p50 <= 2.0% R`)**: `AUDJPY` `1.15% / 1.17%`, `EURUSD` `0.58% / 0.56%`, `USDJPY` `0.65% / 0.61%` と全通貨・両トラックで目標大幅達成（`ATR14_D1_075X` が `99.0%〜100.0%` 支配）。
- **50,000円国内25倍 3通貨同時稼働制約の事前発見**: 無制限積増しでは Track A CORE が最大 `13` ポジ・必要証拠金 `56,847` 円（維持率 `88.0%`）で破綻する一方、1ポジ/通貨ルール下では最大 `3` ポジ・ピーク証拠金 `13,681〜13,824` 円（維持率 `361.7%〜365.5%`）に収束することを Label-Free で事前立証。

### 1.2 第2工程（IS 2015–2021 フルティック厳密 Bid/Ask 統計＆資金検証・コミット `fd6112b`）要約
全 3 通貨 21 本の IS ティック Parquet（**`554,954,088`** ティック、年跨ぎ Dec→Jan 連続走査、欠損参入 `0`、`18.107 s`、ピーク RSS `7.8548 GiB`、最小空き RAM `43.5041 GiB`、`breached=False`）上で、厳密 Bid/Ask・SL 優先・ギャップ貫通実ティック約定・実測水曜3倍スワップ日数を完全計測した。

| 評価系統 (3通貨 1ポジ/通貨ライブ解放) | 区分 | `n` | WR (`s01_base`) | PF | `s01_noswap` | **`s01_base` (`-0.3p/日`)** | **`s02_stress` (`-0.6p/日`)** | `CLB_97.5%(t)` | `Bonf(2)` | WF 前半 / 後半 | 正通貨 | Mode 1 DD% | Mode 2-A 残高 / DD% | 公式判定 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| **Track A × `EXIT_A`** | 公式 `M=2` | 211 | 24.64% | 1.060 | `+0.0780` | **`+0.0461`** | `+0.0121` | `-0.2780` | `-0.3251` | `+0.2267 / -0.1398` | `1/3` | `27.85%` | `56,485円 / 26.42%` | **`REJECT`** |
| **Track B × `EXIT_A`** | 公式 `M=2` | 209 | 27.27% | 0.886 | `-0.0483` | **`-0.0825`** | `-0.1185` | `-0.3393` | `-0.3767` | `-0.1570 / -0.0043` | `2/3` | `37.91%` | `39,420円 / 40.45%` | **`REJECT`** |
| Track A × `EXIT_B` | 事前登録診断 | 242 | 27.69% | 1.049 | `+0.0430` | `+0.0264` | `+0.0079` | `-0.2001` | `-0.2330` | `-0.0103 / +0.0670` | `2/3` | `25.67%` | `54,248円 / 30.44%` | **`REJECT`** |
| Track B × `EXIT_B` | 事前登録診断 | 220 | 28.64% | 0.820 | `-0.0794` | `-0.0988` | `-0.1200` | `-0.2900` | `-0.3177` | `-0.1912 / -0.0081` | `0/3` | `36.81%` | `35,541円 / 43.02%` | **`REJECT`** |

- **マルチデイ固有監査**: 週末直後ギャップ貫通 SL は Track A `3` 件（最大単発損失 `-1.5789 R`、平均ギャップ滑り `-0.00981 R`）・Track B `0` 件（最大 `-1.1121 R`）、祝日フォールバック `0` 件、実測スワップ平均 `5.65 / 6.07` 日（スワップ税 `+0.0320 R / +0.0341 R`）。
- **通貨間異質性 & 逆方向反証 & 9セル**: Cochran `Q` は Track A `2.838 (p=0.2419, I^2=29.5%)`・Track B `2.814 (p=0.2449, I^2=28.9%)`。逆方向シグナル反証（`s01_base`）も Track A 逆 `+0.0985 R (CLB -0.1348)`・Track B 逆 `-0.1189 R (CLB -0.3564)` で有意な逆エッジなし。9セルでは両トラックとも `|z_mom_60d| >= 1.00` が `-0.3128 R / -0.3446 R` へ崩壊。

### 1.3 総監督独立検算 ＆ オーナー承認ファストクローズ
- オーナーより W06 即クローズおよび次期手順一任の正式承認（`OWNER_FAST_CLOSE_AND_DIRECTOR_DISCRETION_APPROVED_2026-12-29_JST`）を受領。
- IS `0 / 2` 不通過・OOS 未開封・EA 不採用の単独棄却につき Spark 独立監査は省略（ゼロ捏造厳守）とし、総監督独立 Python 検算にて全保存則・HAC CLB / Bonf・Cochran Q・WF・Mode 1 資金曲線の完全一致を確認した。

---

## 2. KC01 Append-Only 実運用更新（21戦略＋10敗因）＆ 全回帰・SHA-256 監査

- **Append-Only 実運用更新（既存 29 枚は 0 バイト完全不変・可変ローリング文書参照ゼロ）**:
  - `knowledge/cards/cases/GSR-FXSWG-001.json`（`REJECTED_PERMANENT_FREEZE`, `UNTOUCHED_100PCT_LOCKED`）
  - `knowledge/cards/failures/FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG.json`
  - `compile_knowledge.py` 再コンパイル ＋ `lint_knowledge.py` **5 / 5 PASS (`cases=21, failures=10, total_errors=0`)**。
- **全回帰テスト & SHA-256 固定**: **`101 / 101 PASS`**（Warning 0）＋凍結コア 8 ファイル ＆ 既存 29 KC01 カード 0 バイト差分 ＋ `GSR-2027W06_SHA256_MANIFEST.json / .txt` 完全固定。

---

## 3. 【🧪 数理ちゃぶ台返し＆好奇心枠】（Math-Driven Curiosity Box — v1.2）

- **ちゃぶ台返し①：「Frontier A が証明した『摩擦除去だけでは FX 単一通貨価格オンリーにエッジは生まれない』という冷徹な事実」**:
  - W46–W05 までは「スプレッドと 5分/当日決済のノイズがエッジを殺している」という逃げ道が理論上残っていた。W06 でスプレッド税を `0.56〜1.17% R` へ圧縮し 10営業日マルチデイへ広げてもなお 0/2 不通過となったことで、残る価格オンリー仮説は「単一通貨の方向当て」ではなく「3通貨間の共通マクロ波を相殺するクロスセクショナル相対強度（Frontier B）」ただ一つに絞り込まれた。
- **ちゃぶ台返し②：「次戦 W07 Frontier B（最終決戦）と W08 卒業・ピボットゲートの戦略的意義」**:
  - オーナー一任方針に基づき、次戦 `GSR-2027W07` の Frontier B（`GSR-FXCS-001`）を **FX 主要 3 通貨・価格データオンリー探索の最終 1 戦** と位置づける。通過すれば未開封 OOS 検証へ進み、不通過なら迷わず **外部経済・金利差ファクター（フェーズ2）または別市場（フェーズ3）** へ防弾検証工場を横展開する明確な意思決定ゲートを W07 引き継ぎ書に刻印した。

<!-- RESEARCH_TRACE_END -->
