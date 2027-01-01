<!-- GENERATED_DO_NOT_EDIT | view=failure_dictionary.md | source_cards_sha256=1635fc191563285b6f32cb9f42a1377c3497f8fdc0838404afec0dc55594d9cb -->
# Structural Failure Dictionary (Anti-False-Rejection Scoped Catalog)

> **GENERATED_DO_NOT_EDIT**: This file is deterministically compiled by `tools/knowledge_compiler/compile_knowledge.py`.
> **source_cards_sha256**: `1635fc191563285b6f32cb9f42a1377c3497f8fdc0838404afec0dc55594d9cb`
> **Authority Hierarchy**: `PRIMARY_CANONICAL (00_Project_Control / research)` > `KNOWLEDGE_CARDS (knowledge/cards/*.json)` > `COMPILED_VIEWS (knowledge/compiled/*.md)`

- **Active Structural Failure Cards**: `16` | **Superseded**: `0`

| Failure ID | Title | Payoff Scope | Timeframe Scope | Linked Cases |
|---|---|---|---|---|
| `FAIL-BO5M-BE-WALL` | 5分BO 固定ペイオフ右裾切り捨て障壁 (Fixed-Payout 5m Binary Truncated Right Tail) | Fixed binary payout (~1.85x) with draw-as-loss settlement | M1 / TICK entries with fixed 5-minute (300s) expiry | `BO-EUR-005, GSR-CLIMAX-001, GSR-PULLBACK-001, GSR-FAKEOUT-001, GSR-EXHAUST-001, GSR-SHOCKDECAY-001, GSR-VOLBRK-001, GSR-CROSSLL-001, GSR-LIQSHIFT-001, GSR-EVTOPEN-001` |
| `FAIL-COMPRESSION-SL-PARADOX` | 圧縮-SLパラドックス (Volatility Compression Stop-Loss Shrinkage Paradox) | FX stop-loss strategies with volatility-proportional SL and no absolute/spread floor | M15 or lower-timeframe compression breakout entries | `GSR-FXVOL-001` |
| `FAIL-EQIDX-OVERNIGHT-FRICTION-AND-20D-FUNDING-PINCER` | 株価指数CFD 短期オーバーナイト摩擦税 vs 20日長期保有累積金利税の構造挟み撃ち (Equity Index CFD Two-Sided Cost Pincer: Overnight Friction vs 20d Cumulative Funding Drag) | US500 (^GSPC) and JP225 (^N225) retail domestic 10x MICRO CFD positions across 1-night overnight, intermediate 4-to-5-day swing, and 20-trading-day trend horizons under conservative zero dividend credit | 1-night overnight (Close[d] to Open[d+1]), 4-to-5-day daily swing, and 20-trading-day low-turnover daily trend horizons | `GSR-EQIDX-002` |
| `FAIL-EQIDX-SHORT-SWING-CFD-FRICTION-AND-DRIFT-DOMINANCE` | 株価指数CFD 4-5日高回転スイングにおける摩擦・金利ドラグ圧縮および受動ドリフト優位 (Equity Index CFD 4-5d Short-Swing Turnover Friction Drag & Passive Drift Dominance) | US500 (^GSPC) and JP225 (^N225) daily-bar 4-to-5-trading-day long-only CFD swings under domestic 10x MICRO sizing with volatility-floored stops, time-stop or next-bar trailing exits, and conservative zero dividend credit | Daily cash-open 4-trading-day Turn-of-the-Month and 5-trading-day SMA200 plus RSI(2) pullback horizons | `GSR-EQIDX-001` |
| `FAIL-EURUSD-HOME-ADVERSE-SELECTION` | EURUSD ロンドン自国市場ストップ掃討・先着逆選択 (EURUSD Home-Market Liquidity Sweep & First-In Adverse Selection) | FX Asia-to-London breakout continuation with shared multi-pair portfolio risk cap | M30 London opening breakout window | `GSR-FXSES-001` |
| `FAIL-FIXING-COVARIATE-SHIFT` | 定時フィキシング構造的非定常・共変量シフト崩壊 (Scheduled Fixing Regime & Covariate Shift) | Fixed 5-minute binary contrarian settlement around benchmark fixing timestamps | M1 pre-15m excursion triggers at fixed clock timestamps | `GSR-TKYFIX-002, GSR-LDNFIX-002` |
| `FAIL-FX-CARRY-LOW-SN-AND-SPOT-DOMINANCE` | 主要3通貨FX金利差キャリー超低S/N・スポット変動支配崩壊 (Major FX 2Y Carry Low Signal-to-Noise & Spot Volatility Dominance) | Single-pair multi-day FX carry alignment and JPY risk-off unwind with volatility stop and 5 to 10 weekday time-stop or BE-trail under 50,000 JPY domestic 25x capital cap | NY-Close D1 bars joined causally (D 22:00 UTC to next weekday 02:00 UTC) with 5 to 10 weekday holding horizons | `GSR-FXCARRY-001` |
| `FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT` | 既閲覧ISレジーム過適合×ロンドンM30順張り行き過ぎ崩壊 (London M30 Breakout IS-Regime Overfit & Overextension Collapse) | Intraday FX continuation breakout with BE + ATR trailing stop and same-day 20:30 UTC forced close | M30 London breakout gated by H4 30-bar OLS trend and H1 480-bar volatility ratio | `GSR-FXREG-001-AUDJPY_V2, GSR-FXREG-001-USDJPY, GSR-FXSES-001` |
| `FAIL-MICRO-FRICTION-COLLAPSE` | 微細値幅・スプレッド摩擦崩壊 (TRAP-05 Micro-Move Friction Collapse) | 5-minute binary options or ultra-tight stop FX strategies | M1 / sub-minute tick triggers with 5-minute horizon | `GSR-EXHAUST-001, GSR-SHOCKDECAY-001, GSR-NYCUT-001, GSR-VOLBRK-001, GSR-LIQSHIFT-001` |
| `FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG` | 単一通貨D1マルチデイTSMOM高分散・負スワップ税・伸長失速崩壊 (Single-Pair Multi-Day D1 TSMOM Dispersion, Negative Swap Drag & Extended-Trend Decay) | Single-pair directional FX multi-day swing with volatility-floored stop-loss max(30p, 20*spread, 0.75*ATR14_D1) <= 80p and 10-trading-day time-stop or BE-plus-ATR trail under 50,000 JPY 25x capital cap | NY-Close 17:00 America/New_York 5-day D1 bars entering 02:00 UTC next weekday with 10-weekday holding horizon | `GSR-FXSWG-001` |
| `FAIL-MULTIPLE-TESTING-NOISE` | 多重検定ノイズ・局所スパイク錯覚 (Multiple-Testing Type-I Error & Concentration Illusion) | Both BO_STANDARD and FX_EXPANSION multi-variant scans | All timeframes | `GSR-EVTOPEN-001, GSR-FXSES-001` |
| `FAIL-PRICE-ONLY-FX-CROSS-SECTIONAL-ZERO-ALPHA` | 価格オンリー主要3通貨FXクロスセクショナル・ゼロアルファ崩壊 (Price-Only Major 3-Pair FX Cross-Sectional Zero-Alpha Exhaustion) | 2-leg market-neutral cross-sectional FX spreads (SYN_AUDUSD, SYN_EURJPY) with synthetic volatility stop max(50bp, 1.25*sigma_20d) <= 150bp and 5-weekday time-stop or BE-plus-1.5R take-profit under 50,000 JPY domestic 25x capital cap | NY-Close 17:00 America/New_York 5-day strictly synchronized common D1 bars entering 02:00 UTC next weekday with 5-weekday holding horizon | `GSR-FXCS-001` |
| `FAIL-PSEUDO-PLATEAU-CUMULATIVE` | 累積不等号格子による擬似プラトー錯覚 (Cumulative-Grid Pseudo-Plateau Artifact) | Any BO or FX parameter-grid stability evaluation | All timeframes | `GSR-FAKEOUT-001, GSR-CLIMAX-001` |
| `FAIL-USDJPY-H4-OVEREXTENSION-REVERSION` | USDJPY H4トレンド伸長×H1高ボラ時のロンドン追いかけ失速 (USDJPY Late-Stage Trend Overextension Trap) | FX continuation breakout with BE + ATR trailing stop | M30 London breakout gated by H4 30-bar OLS trend and H1 480-bar volatility expansion | `GSR-FXREG-001-USDJPY` |
| `FAIL-XAUUSD-D1-POWER-WALL-AND-1OZ-DISCRETE-DD` | 金スポットD1長期保有の標本検定力壁＆最小1oz離散ロット資本振幅増幅 (Gold Spot D1 Multi-Week Statistical Power Wall & 1oz Discrete Lot Capital Amplification) | Single-position Gold spot XAUUSD CFD (0.01 lot = 1 troy oz minimum) with daily ATR volatility stop and 5 to 10 weekday time-stop or trailing exit under a 50,000 JPY domestic 20x account cap | NY-Close D1 bars joined causally (D 22:00 UTC to next weekday 02:00 UTC) with 5 to 10 weekday holding horizons | `GSR-XAUUSD-001` |
| `FAIL-XAUUSD-H1H4-FRICTION-COMPRESSION-SN-COLLAPSE` | 金スポットH1/H4 SL圧縮による1oz DD壁解消と引き換えの摩擦比率膨張・S/N崩壊 (Gold Spot H1/H4 Stop Compression Friction Dominance & Signal-to-Noise Collapse) | XAUUSD spot CFD at 50,000 JPY domestic 20x leverage (0.01 lot = 1 troy oz minimum) with H1/H4 volatility stops capped at 5 to 10 USD/oz and 24h/48h Friday-capped time-stop or trailing exits | UTC H1 London/NY Asia range breakout (24h horizon) and UTC H4 EMA20 pullback reclaim (48h horizon) gated by causal daily US Treasury 10Y real-yield 20-day shifts | `GSR-XAUUSD-002` |

## `FAIL-BO5M-BE-WALL` — 5分BO 固定ペイオフ右裾切り捨て障壁 (Fixed-Payout 5m Binary Truncated Right Tail)

- **Physical Mechanism (Label-Free)**: Fixed-payout 5-minute binary options truncate upside tail returns at a fixed cap while charging full downside loss on ties and micro-adverse moves. Over a 300-second horizon, baseline directional drift in FX spot markets is small relative to 5-minute noise dispersion plus execution friction, creating a severe structural hurdle.
- **Applicability Scope**:
  - `payoff_structure`: Fixed binary payout (~1.85x) with draw-as-loss settlement
  - `timeframe`: M1 / TICK entries with fixed 5-minute (300s) expiry
  - `execution_contract`: Open[t+1] entry to strict Open[t+6] settlement under +0.1p to +0.3p friction
  - `market_scope`: Major FX spot pairs (EURUSD, USDJPY, AUDJPY, GBPUSD) across all-session and non-structural triggers
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Switch payoff structure from truncated fixed binary payout to asymmetric FX stop/trailing payoff that captures right-tail excursions
  - Extend holding horizon beyond 5-minute microstructure noise into multi-hour institutional session flows
- **Linked Case IDs**: `BO-EUR-005, GSR-CLIMAX-001, GSR-PULLBACK-001, GSR-FAKEOUT-001, GSR-EXHAUST-001, GSR-SHOCKDECAY-001, GSR-VOLBRK-001, GSR-CROSSLL-001, GSR-LIQSHIFT-001, GSR-EVTOPEN-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W02_decision.md` (SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`) — W02 final synthesis formally concluding the 5-minute BO structural ceiling

## `FAIL-COMPRESSION-SL-PARADOX` — 圧縮-SLパラドックス (Volatility Compression Stop-Loss Shrinkage Paradox)

- **Physical Mechanism (Label-Free)**: Selecting entries specifically when short-horizon volatility (M15 ATR) is compressed and simultaneously setting stop-loss proportional to that compressed ATR shrinks the stop-loss distance to ~3.7-5.0 pips. This magnifies spread-to-SL cost tax dramatically while exposing positions to routine microstructure stop-hunts.
- **Applicability Scope**:
  - `payoff_structure`: FX stop-loss strategies with volatility-proportional SL and no absolute/spread floor
  - `timeframe`: M15 or lower-timeframe compression breakout entries
  - `execution_contract`: SL = 1.0 * ATR14_M15 without minimum pip floor or spread-multiple guard
  - `market_scope`: AUDJPY, EURUSD, USDJPY spot FX
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Impose an explicit structural SL floor max(15p, 15*median_spread_60s, 1.0*ATR14_H1) to decouple stop distance from compressed M15 noise
  - Require volatility expansion (v_regime_h1 >= 1.0) rather than volatility compression at entry time
- **Linked Case IDs**: `GSR-FXVOL-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W01_decision.md` (SHA-256: `aca631a84c9a761935c018f7585f930fac18f185b537de20106a1945939493c9`) — 2027W01 Track B ruling establishing Compression-SL Paradox on GSR-FXVOL-001

## `FAIL-EQIDX-OVERNIGHT-FRICTION-AND-20D-FUNDING-PINCER` — 株価指数CFD 短期オーバーナイト摩擦税 vs 20日長期保有累積金利税の構造挟み撃ち (Equity Index CFD Two-Sided Cost Pincer: Overnight Friction vs 20d Cumulative Funding Drag)

- **Physical Mechanism (Label-Free)**: Retail leveraged equity index CFDs (US500 and JP225) face a two-sided structural cost pincer across holding horizons when evaluated conservatively without dividend credits: (1) On 1-night overnight sessions (Close to next Open), a genuine gross overnight risk premium exists relative to intraday noise, but nightly retail CFD round-trip spread and slippage alone exceed the entire gross overnight premium even before overnight sovereign-plus-broker funding markups, with multi-day weekend and holiday holds amplifying the financing burden further. (2) Stretching the holding horizon to 20 trading days compresses entry-exit spread drag to a minor fraction of stop width, yet cumulative multi-week overnight financing across roughly 28 calendar days consumes the gross trend gain while calm-volatility gating misses high-return post-drawdown rebounds relative to passive unconditional index exposure. Together with intermediate 4-to-5-day swings and deeply adverse short-side drift, retail leveraged equity index CFDs cannot structurally outperform passive zero-funding spot index vehicles.
- **Applicability Scope**:
  - `payoff_structure`: US500 (^GSPC) and JP225 (^N225) retail domestic 10x MICRO CFD positions across 1-night overnight, intermediate 4-to-5-day swing, and 20-trading-day trend horizons under conservative zero dividend credit
  - `timeframe`: 1-night overnight (Close[d] to Open[d+1]), 4-to-5-day daily swing, and 20-trading-day low-turnover daily trend horizons
  - `execution_contract`: Realistic retail round-trip spread plus slippage (US500 0.7pt / JP225 12pt), causal daily US 2Y / Japan 2Y sovereign funding plus retail broker markup, conservative daily OHLC SL-first and honest gap-through-SL fills, and zero dividend credit
  - `market_scope`: Major developed-market equity index CFDs (US500 and JP225) traded via retail leveraged CFD contracts on a 50,000 JPY domestic 10x account
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Only via zero-funding and low-fee spot index ETFs or institutional index futures with full dividend capture and institutional execution costs (outside the retail leveraged CFD vehicle scope)
  - Pivot primary exploration to higher-volatility alternative asset classes with stronger structural inefficiencies, starting with Phase 3 Step 3-C crypto BTCUSD on verified IS-only historical data under strict domestic leverage and micro-lot economics auditing
- **Linked Case IDs**: `GSR-EQIDX-002`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W12_decision.md` (SHA-256: `55133411e4aa5cec99f6688745af1a46595da4f2dc97c9fd65a56012f6cbfa7e`) — 2027W12 Director final ruling proving the overnight friction versus 20-day cumulative funding cost pincer and graduating Equity Index CFD
  - `[IS_MEASURED_JSON]` `research/gsr_2027w12/stage2_results_summary_gsr_eqidx_002.json` (SHA-256: `e52a612df953d957830871cda71d6e5dc7fb3d1eadcb32f6e95bddc2c0949d34`) — Measured Stage 2 IS summary quantifying gross-to-friction-to-funding decomposition across 16 overnight and 20-day trend series
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W12_Stage3_to_W13_Stage1_Handover.md` (SHA-256: `2c73b488754c2b9eb98624e4290c0969cdde48724a1323b1d4c95de842d151c7`) — W12 Stage 3 handover documenting Equity Index CFD formal graduation and W13 pivot to Phase 3 Step 3-C Crypto BTCUSD

## `FAIL-EQIDX-SHORT-SWING-CFD-FRICTION-AND-DRIFT-DOMINANCE` — 株価指数CFD 4-5日高回転スイングにおける摩擦・金利ドラグ圧縮および受動ドリフト優位 (Equity Index CFD 4-5d Short-Swing Turnover Friction Drag & Passive Drift Dominance)

- **Physical Mechanism (Label-Free)**: Although major equity indices (US500 and JP225) carry a genuine structural long-run equity risk premium and domestic 10x MICRO CFD contract sizing resolves the discrete-lot account distortion observed in spot Gold, rotating short 4-to-5-trading-day cash-open CFD swings repeatedly incurs round-trip spread, slippage, and daily sovereign-plus-broker overnight funding markups while conservatively omitting dividend credits. Under realistic volatility stop-losses and honest next-open gap-through-stop fills, high-turnover entry filters based on short-horizon daily RSI(2) pullbacks or month-end calendar windows struggle to separate statistically from passive unconditional index exposure, suffer adverse stop-outs during volatility expansions, and depend heavily on isolated favorable calendar years.
- **Applicability Scope**:
  - `payoff_structure`: US500 (^GSPC) and JP225 (^N225) daily-bar 4-to-5-trading-day long-only CFD swings under domestic 10x MICRO sizing with volatility-floored stops, time-stop or next-bar trailing exits, and conservative zero dividend credit
  - `timeframe`: Daily cash-open 4-trading-day Turn-of-the-Month and 5-trading-day SMA200 plus RSI(2) pullback horizons
  - `execution_contract`: Conservative daily OHLC SL-first evaluation with honest next-open gap-through-SL fills, realistic spread plus round-trip slippage, and causal daily US 2Y / Japan 2Y sovereign funding plus retail broker markup
  - `market_scope`: Major developed-market equity index CFDs (US500 and JP225) traded via short-horizon high-turnover daily swings on a 50,000 JPY domestic 10x account
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Shift to structurally distinct session or holding horizons that avoid high-turnover 4-to-5-day CFD drag, such as pure overnight-versus-intraday session decomposition or low-turnover 20+ trading-day trend and volatility-targeting on domestic 10x MICRO CFDs
  - Pivot primary exploration to higher-volatility alternative markets with stronger retail flow inefficiencies (such as Phase 3 Step 3-C crypto BTCUSD on verified IS-only historical data) or external cross-asset macro data fusion
- **Linked Case IDs**: `GSR-EQIDX-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W11_decision.md` (SHA-256: `67453574a500d4c23c49d7d4b8727631cb77c61134047c358e842953ea3c5706`) — 2027W11 Director final ruling documenting short-swing CFD drag and passive drift dominance on US500 and JP225
  - `[IS_MEASURED_JSON]` `research/gsr_2027w11/stage2_results_summary_gsr_eqidx_001.json` (SHA-256: `a7a157e0376ca996a2aafcaa14e1f14473eaac3a1ed80b4fe4216f24a1e69b2d`) — Measured Stage 2 IS summary quantifying gross-to-friction-to-funding compression and unconditional long benchmark comparisons
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W11_Stage3_to_W12_Stage1_Handover.md` (SHA-256: `f9c8091df713211ed76ce739c176f92ea751c516e6dc43de876b6c3e62c34ae3`) — W11 Stage 3 handover to DIAG-TECH-SWING-001 and W12 alternative markets and external data fusion

## `FAIL-EURUSD-HOME-ADVERSE-SELECTION` — EURUSD ロンドン自国市場ストップ掃討・先着逆選択 (EURUSD Home-Market Liquidity Sweep & First-In Adverse Selection)

- **Physical Mechanism (Label-Free)**: Because London is the primary domestic liquidity session for EUR, thin Asia-session ranges on EURUSD function as stop-sweep liquidity pools rather than sustained breakout anchors. Furthermore, EURUSD triggers earlier inside the London open window than Yen crosses, causing risk-capped multi-pair portfolios to allocate scarce risk budget preferentially to the structurally weaker pair.
- **Applicability Scope**:
  - `payoff_structure`: FX Asia-to-London breakout continuation with shared multi-pair portfolio risk cap
  - `timeframe`: M30 London opening breakout window
  - `execution_contract`: First-come risk-capped multi-pair portfolio including EURUSD alongside Yen crosses
  - `market_scope`: EURUSD during Asia-to-London session transition
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Exclude EURUSD from Asia-range London continuation portfolios and focus exclusively on pairs where Asia represents a domestic liquidity anchor
  - Evaluate any future EURUSD session mechanism under a distinct economic anchor (e.g., non-Asia European/US macro flow) rather than Asia-range continuation
- **Linked Case IDs**: `GSR-FXSES-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W03_decision.md` (SHA-256: `7ca2108cc0012f6619f9d258c3c5b5a8441c9ff6029f043827bab70aa64b96c8`) — W03 ruling documenting EURUSD home-market liquidity sweep and FIRST2 adverse selection
  - `[SPARK_AUDIT]` `research/gsr_2027w03/GSR-202701-W2-SPARK.md` (SHA-256: `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`) — Aegis independent audit confirming EURUSD structural mismatch in W03

## `FAIL-FIXING-COVARIATE-SHIFT` — 定時フィキシング構造的非定常・共変量シフト崩壊 (Scheduled Fixing Regime & Covariate Shift)

- **Physical Mechanism (Label-Free)**: Scheduled benchmark fixing contrarian patterns (Tokyo 09:55 JST, London 16:00 WMR) depend on institutional execution conventions and macro volatility regimes. Post-2022 macro volatility expansion (~1.7x ATR shift), directional flow asymmetry, daylight-saving behavior shifts, and TWAP window execution changes invalidate static 2015-2021 fixing mean-reversion profiles.
- **Applicability Scope**:
  - `payoff_structure`: Fixed 5-minute binary contrarian settlement around benchmark fixing timestamps
  - `timeframe`: M1 pre-15m excursion triggers at fixed clock timestamps
  - `execution_contract`: Unfiltered or wick-filtered single-clock 300s settlement without adaptive macro volatility normalization
  - `market_scope`: USDJPY 09:55 JST and EURUSD/GBPUSD 16:00 London fixing windows
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Move away from static clock-fixing 5-minute contrarian bets into non-fixing session-transition breakout/trend mechanisms with volatility-adaptive sizing and stops
  - Pre-register explicit IS-vs-OOS covariate-shift diagnostics (ATR, spread, intervention dates) before any fresh untouched OOS evaluation
- **Linked Case IDs**: `GSR-TKYFIX-002, GSR-LDNFIX-002`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W49_decision.md` (SHA-256: `2063deb23cfb5740f87c2917db48dd6439415a559fea19b00942658be581ee5d`) — W49 One-Shot OOS failure of GSR-TKYFIX-002 under 1.74x ATR covariate shift
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W51_decision.md` (SHA-256: `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551`) — W51 One-Shot OOS 4-fold non-stationarity collapse of GSR-LDNFIX-002

## `FAIL-FX-CARRY-LOW-SN-AND-SPOT-DOMINANCE` — 主要3通貨FX金利差キャリー超低S/N・スポット変動支配崩壊 (Major FX 2Y Carry Low Signal-to-Noise & Spot Volatility Dominance)

- **Physical Mechanism (Label-Free)**: Even when integrating real daily primary sovereign 2-year yield differentials across USD, JPY, AUD, and EUR to flip overnight holding carry from a persistent drag into a positive structural tailwind after conservative retail swap haircuts, major G10 FX spot price dispersion over 5 to 10 weekday holding windows vastly dominates the small per-trade interest accrual. This severe signal-to-noise mismatch yields near-symmetric forward and reverse outcomes on carry-aligned portfolios, deep capital swings under 50,000 JPY domestic 25x sizing, and pronounced regime fragility on low-frequency VIX and S&P 500 risk-off unwinds where calm macro years generate zero triggers and multi-year subperiods suffer prolonged deterioration.
- **Applicability Scope**:
  - `payoff_structure`: Single-pair multi-day FX carry alignment and JPY risk-off unwind with volatility stop and 5 to 10 weekday time-stop or BE-trail under 50,000 JPY domestic 25x capital cap
  - `timeframe`: NY-Close D1 bars joined causally (D 22:00 UTC to next weekday 02:00 UTC) with 5 to 10 weekday holding horizons
  - `execution_contract`: Strict Bid/Ask sequential tick execution with conservative 50 to 100 bp/year retail swap haircut and 1-position-per-symbol live-slot-release portfolio
  - `market_scope`: Major G10 FX spot pairs (AUDJPY, USDJPY, EURUSD) traded with 2Y sovereign yield carry and CBOE VIX / S&P 500 risk-off gates
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Pivot to genuinely different non-FX asset classes with structural non-zero-sum risk premia (Phase 3: Gold spot XAUUSD, equity indices US500/JP225, equities, or crypto) reusing the validated audit factory and W08 primary US 2Y / VIX / S&P 500 IS macro cache
  - Only reconsider FX carry under fundamentally different institutional instruments and horizons (e.g., diversified G10 plus EM multi-currency carry basket with substantially larger capital base beyond 50,000 JPY and multi-month rebalancing)
- **Linked Case IDs**: `GSR-FXCARRY-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W08_decision.md` (SHA-256: `badc2bb844ed90ab1093686dd20c5b5d3cfb9b6d03ce08ba74fb16ee16fe4bf3`) — 2027W08 Director final ruling documenting spot volatility dominance over 2Y carry and formal major FX graduation
  - `[IS_MEASURED_JSON]` `research/gsr_2027w08/stage2_results_summary_gsr_fxcarry_001.json` (SHA-256: `f29e0f615b993ff5bda7a61fb395b82aebb1f1b4b5facc2a27c48ee0d72f606c`) — Measured Stage 2 IS 2015-2021 full-tick summary showing +0.0414R swap tailwind overwhelmed by spot dispersion and reverse symmetry
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W08_Stage3_to_W09_Stage1_Handover.md` (SHA-256: `9797197089fbf0c2b4125ef8e95c432cd15c71a6109c6873303bcc31ed5b4e40`) — W08 to W09 Phase 3 Step 3-A Gold spot XAUUSD handover contract

## `FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT` — 既閲覧ISレジーム過適合×ロンドンM30順張り行き過ぎ崩壊 (London M30 Breakout IS-Regime Overfit & Overextension Collapse)

- **Physical Mechanism (Label-Free)**: Designing multi-timeframe breakout gates (causal H4 30-bar drift alignment and H1 480-bar volatility expansion) on a previously inspected low-rate historical regime (2015 to 2021) and retaining a single surviving currency pair induces structural selection bias. When transitioning into a high-volatility, shifting interest-rate differential macro regime, intraday London M30 breakouts following already-extended H4 drift suffer late-stage exhaustion and mean reversion rather than persistent session continuation, collapsing both upper-tail trend bands and full-cohort drift under fixed same-day forced close.
- **Applicability Scope**:
  - `payoff_structure`: Intraday FX continuation breakout with BE + ATR trailing stop and same-day 20:30 UTC forced close
  - `timeframe`: M30 London breakout gated by H4 30-bar OLS trend and H1 480-bar volatility ratio
  - `execution_contract`: Strict Bid/Ask sequential tick execution on single-pair Asia-to-London range breakouts
  - `market_scope`: Yen-cross and major FX intraday London open breakouts (AUDJPY, USDJPY, EURUSD)
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Abandon single-session intraday M30 breakout structures and shift to multi-day H4/D1 economic risk premium horizons (carry-aligned trend or volatility-targeted rebalancing) free from same-day 20:30 UTC forced-close truncation
  - Shift from single-pair chart pattern selection to cross-sectional multi-pair relative strength or spread-divergence structures that structurally neutralize one-way macro rate-regime shifts
  - Enforce zero-base pre-registration (M=1..2) on a completely uninspected structural family rather than second-generation filtering on a previously observed historical regime
- **Linked Case IDs**: `GSR-FXREG-001-AUDJPY_V2, GSR-FXREG-001-USDJPY, GSR-FXSES-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W05_decision.md` (SHA-256: `41115737d419acfd56d35543b217c1daecaa13b4e1979ec0a8a271f451396c9d`) — 2027W05 Director ruling permanently freezing GSR-FXREG-001 AUDJPY and retiring London M30 breakout domain
  - `[SPARK_AUDIT]` `research/gsr_2027w05/GSR-202701-W4-SPARK.md` (SHA-256: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`) — Aegis independent audit diagnosing IS-regime overfit and upper-tail SENS10 collapse

## `FAIL-MICRO-FRICTION-COLLAPSE` — 微細値幅・スプレッド摩擦崩壊 (TRAP-05 Micro-Move Friction Collapse)

- **Physical Mechanism (Label-Free)**: Short-horizon M1 reversal and micro-breakout setups exhibit tiny median price displacement (~0.0 to 0.2 pips over 5 minutes). Because bid-ask spread and slippage sit on the exact same order of magnitude as the signal displacement, the symmetric friction deadzone [-f, +f] absorbs almost the entire raw price movement.
- **Applicability Scope**:
  - `payoff_structure`: 5-minute binary options or ultra-tight stop FX strategies
  - `timeframe`: M1 / sub-minute tick triggers with 5-minute horizon
  - `execution_contract`: Realistic bid-ask spread plus +0.1p/+0.2p/+0.3p execution slippage with EPS=1e-9 tie boundary
  - `market_scope`: FX spot pairs where typical 5-minute signal amplitude is below 0.5 pips
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Target higher-timeframe session catalysts whose median price excursion exceeds realistic spread by at least an order of magnitude
  - Enforce an explicit spread-proportional stop-loss floor (e.g., max(15p, 15*spread, 1.0*ATR14_H1)) to bound friction ratio
- **Linked Case IDs**: `GSR-EXHAUST-001, GSR-SHOCKDECAY-001, GSR-NYCUT-001, GSR-VOLBRK-001, GSR-LIQSHIFT-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W47_decision.md` (SHA-256: `0e0ece1dee66e1869ad438760f1b7f24565282d21d5c2ed5a28d9500e129e78e`) — W47 TRAP-05 friction collapse ruling on EXHAUST/SHOCKDECAY
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W52_decision.md` (SHA-256: `94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170`) — W52 deadzone illusion proof and EPS=1e-9 permanent rule
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W02_decision.md` (SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`) — W02 LIQSHIFT forensics proving zero-information micro filtering

## `FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG` — 単一通貨D1マルチデイTSMOM高分散・負スワップ税・伸長失速崩壊 (Single-Pair Multi-Day D1 TSMOM Dispersion, Negative Swap Drag & Extended-Trend Decay)

- **Physical Mechanism (Label-Free)**: Even after compressing microstructure bid-ask spread friction to <= 1.17% of stop distance via NY-Close 5-day D1 bars and 02:00 UTC next-weekday entry, single-pair directional time-series momentum (both 10-day breakout continuation and 5-day pullback resumption) breaks down on major FX spot pairs due to three coupled mechanisms: (1) low hit frequency (~25% to 27%) combined with large single-pair macro regime dispersion produces elevated standard error (~0.16) and prolonged losing sequences (up to 23 consecutive losses) that breach tight 50,000 JPY domestic 25x drawdown caps; (2) realized multi-day rollover accrual across ~5.6 to 6.1 swap-day equivalents (including Wednesday triple-swap crossings) under conservative negative-carry stress introduces a persistent ~0.032 to 0.034 stop-unit holding-cost floor replacing spread friction; and (3) extended 60-day trend regimes (|z_mom_60d| >= 1.00) exhibit late-stage exhaustion and reversal across both breakout and pullback tracks alongside weekend reopen gap-through-stop tail risk.
- **Applicability Scope**:
  - `payoff_structure`: Single-pair directional FX multi-day swing with volatility-floored stop-loss max(30p, 20*spread, 0.75*ATR14_D1) <= 80p and 10-trading-day time-stop or BE-plus-ATR trail under 50,000 JPY 25x capital cap
  - `timeframe`: NY-Close 17:00 America/New_York 5-day D1 bars entering 02:00 UTC next weekday with 10-weekday holding horizon
  - `execution_contract`: Strict Bid/Ask sequential tick execution with honest gap-through-SL fills and conservative negative-swap penalty (-0.3p to -0.6p per realized swap-day equivalent) on 3-pair 1-position-per-symbol live-slot-release portfolio
  - `market_scope`: Major G10 FX spot pairs (AUDJPY, EURUSD, USDJPY) evaluated strictly on price-only OHLC and tick feeds without external interest-rate carry or macro factor inputs
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Shift from single-pair absolute directional bets to cross-sectional multi-pair relative strength and factor-neutral long-short baskets (Frontier B) that structurally cancel common JPY/USD macro variance
  - Integrate genuine external macro and interest-rate differential data (e.g., central-bank rate spreads and verified positive-carry swap alignment) rather than price-only negative-swap single-pair signals
  - Deploy the validated multi-day audit pipeline to non-FX asset classes with established structural risk premia (equity indices, gold, equities, or digital assets)
- **Linked Case IDs**: `GSR-FXSWG-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W06_decision.md` (SHA-256: `3057a5c52e2b8e9d7fab42d4d85d51f66f1c0272faa8bb7808d77c1e8a11b02e`) — 2027W06 Director final ruling diagnosing single-pair multi-day TSMOM dispersion, swap drag, and extended-trend decay
  - `[IS_MEASURED_JSON]` `research/gsr_2027w06/stage2_results_summary_gsr_fxswg_001.json` (SHA-256: `1f865a873ce158a31a3616a12358d8940b7fb4c1cd2603684d1400bdb715fb12`) — Measured Stage 2 IS 2015-2021 full-tick Bid/Ask summary documenting swap drag, losing streaks, weekend gap-through-SL, and |z_mom_60d|>=1.00 collapse
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W06_Stage3_to_W07_Stage1_Handover.md` (SHA-256: `74c5bd3d3c761e3e0e8ce48f4154ec2021f4cd06c19653fa08e577c8d5a73cb5`) — W06 to W07 Frontier B handover and explicit W08 graduation/pivot gate

## `FAIL-MULTIPLE-TESTING-NOISE` — 多重検定ノイズ・局所スパイク錯覚 (Multiple-Testing Type-I Error & Concentration Illusion)

- **Physical Mechanism (Label-Free)**: Scanning dozens of symmetric event/pair/direction/cohort combinations (M=12 to M=24, or 216 grid cells) inevitably produces isolated apparent peaks driven by sampling variance or single-weekday/single-year concentration rather than persistent market structure.
- **Applicability Scope**:
  - `payoff_structure`: Both BO_STANDARD and FX_EXPANSION multi-variant scans
  - `timeframe`: All timeframes
  - `execution_contract`: Simultaneous evaluation of M >= 12 hypothesis families without pre-committed single-mechanism focus
  - `market_scope`: Multi-event and multi-symbol exploratory matrices
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Pre-register a single physically motivated mechanism with minimal degrees of freedom (M <= 2) before touching IS evaluation
  - Enforce Bonferroni adjustment, best-year-excluded stability, and weekday-concentration stress audits alongside tightened statistical hurdles
- **Linked Case IDs**: `GSR-EVTOPEN-001, GSR-FXSES-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W02_decision.md` (SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`) — W02 72-series M=24 multiple-testing rejection on GSR-EVTOPEN-001
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W03_decision.md` (SHA-256: `7ca2108cc0012f6619f9d258c3c5b5a8441c9ff6029f043827bab70aa64b96c8`) — W03 12-series M=12 rejection and Monday/2020 concentration audit on GSR-FXSES-001
  - `[SPARK_AUDIT]` `research/gsr_2027w03/GSR-202701-W2-SPARK.md` (SHA-256: `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`) — Aegis independent audit prohibiting post-hoc filter rescue on 1D observations

## `FAIL-PRICE-ONLY-FX-CROSS-SECTIONAL-ZERO-ALPHA` — 価格オンリー主要3通貨FXクロスセクショナル・ゼロアルファ崩壊 (Price-Only Major 3-Pair FX Cross-Sectional Zero-Alpha Exhaustion)

- **Physical Mechanism (Label-Free)**: Even after mathematically cancelling 43.8% to 53.2% of common USD and JPY macro variance via synchronized 2-leg market-neutral spreads (SYN_AUDUSD and SYN_EURJPY), halving multi-day holding swap accrual to 7 swap-day equivalents over 5 weekdays, compressing 2-leg combined bid-ask friction to 1.22% to 1.26% of stop distance, and maintaining ample domestic 25x margin coverage with 0.98 return correlation between equal-notional and discrete 0.01-lot implementations, pure price-only major G10 FX spot feeds (AUDJPY, EURUSD, USDJPY) exhibit zero standalone directional predictability before friction across both 20-day cross-sectional momentum and 5-day short-term relative reversion. Outcomes fail homogeneously across both synthetic spreads (zero cross-spread heterogeneity) and across all 36 discretized regime cells, while still bearing multi-day weekend reopen gap-through-stop tail exposure. Together with W46-W06 across all 5 price-only domains (22 strategies and 11 failures), this establishes exhaustion of standalone price-only alpha in the 3-pair major FX universe without external macroeconomic information or non-FX structural risk premia.
- **Applicability Scope**:
  - `payoff_structure`: 2-leg market-neutral cross-sectional FX spreads (SYN_AUDUSD, SYN_EURJPY) with synthetic volatility stop max(50bp, 1.25*sigma_20d) <= 150bp and 5-weekday time-stop or BE-plus-1.5R take-profit under 50,000 JPY domestic 25x capital cap
  - `timeframe`: NY-Close 17:00 America/New_York 5-day strictly synchronized common D1 bars entering 02:00 UTC next weekday with 5-weekday holding horizon
  - `execution_contract`: Strict causal 2-leg synchronized Bid/Ask tick MTM with honest gap-through-SL fills, conservative negative-swap stress (-0.3p to -0.6p per realized swap-day equivalent), and 1-spread live-slot-release portfolio
  - `market_scope`: Price-only OHLC and tick data on major G10 FX spot pairs (AUDJPY, EURUSD, USDJPY) with zero external macroeconomic, interest-rate differential, carry-direction, or cross-asset risk-off inputs
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Phase 2 integration of genuine external macroeconomic, central-bank interest-rate differential / positive-swap carry alignment, and cross-asset risk-off (FRED short/2Y yields, CBOE VIX, S&P500) with strict publication-lag causality on IS 2015-2021
  - Phase 3 deployment of the validated audit factory (gsr_audit_core + KC01 + physical IS/OOS separation) to non-FX asset classes with structural risk premia (Gold XAUUSD, equity indices US500/JP225, equities, or crypto)
- **Linked Case IDs**: `GSR-FXCS-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W07_decision.md` (SHA-256: `d96ce87a3a42b399b3a78c922535ad86441acc8496fb7797ce3e56fc74d89cde`) — 2027W07 Director final ruling documenting zero-alpha exhaustion across price-only 3-pair FX and formal graduation
  - `[IS_MEASURED_JSON]` `research/gsr_2027w07/stage2_results_summary_gsr_fxcs_001.json` (SHA-256: `9529784f121db6754737c956f8c710629221f43ac7625fb43ca31a4ff1b5e028`) — Measured Stage 2 IS 2015-2021 full-tick 2-leg summary showing negative gross Mid across all 4 series, I^2=0%, and 0/36 positive-CLB 9-cells
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W07_Stage3_to_W08_Stage1_Handover.md` (SHA-256: `9a5f8c22d2ef732321d96572768f6aa8c6f28934b9dba06f93736f58b4d784cb`) — W07 to W08 Phase 2 FRED Macro/Carry handover and Phase 3 non-FX factory rollout roadmap

## `FAIL-PSEUDO-PLATEAU-CUMULATIVE` — 累積不等号格子による擬似プラトー錯覚 (Cumulative-Grid Pseudo-Plateau Artifact)

- **Physical Mechanism (Label-Free)**: Evaluating parameter grids with cumulative inequalities (<= or >=) reuses the exact same small-sample corner subset inside every enclosing cell, creating the illusion of a wide stable region even when all disjoint adjacent boundary slices have opposite behavior.
- **Applicability Scope**:
  - `payoff_structure`: Any BO or FX parameter-grid stability evaluation
  - `timeframe`: All timeframes
  - `execution_contract`: Multi-dimensional parameter grid evaluation in Stage 2
  - `market_scope`: All markets and strategy families
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Replace cumulative grids with strictly disjoint (non-overlapping) multi-dimensional bins and 1D marginal slices
  - Verify stability strictly inside the active entry region (excluding rejected gate regions from active-plateau warnings)
- **Linked Case IDs**: `GSR-FAKEOUT-001, GSR-CLIMAX-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W46_decision.md` (SHA-256: `b45a61e2ad3654c98e611b5c77e178ad888b1120f54b5c744d8f6fa3d3cf4ea0`) — W46 Spark audit discovery of Pseudo-Plateau on GSR-FAKEOUT-001

## `FAIL-USDJPY-H4-OVEREXTENSION-REVERSION` — USDJPY H4トレンド伸長×H1高ボラ時のロンドン追いかけ失速 (USDJPY Late-Stage Trend Overextension Trap)

- **Physical Mechanism (Label-Free)**: Unlike risk-sensitive commodity cross AUDJPY, deep institutional and rate-differential flow in USDJPY causes London breakouts aligned with an already extended 30-bar H4 drift under elevated H1 volatility to suffer late-stage exhaustion and mean reversion. Applying identical H4xH1 regime gates across USDJPY and AUDJPY exhibits strong cross-pair structural heterogeneity, refuting a universal Yen-cross law.
- **Applicability Scope**:
  - `payoff_structure`: FX continuation breakout with BE + ATR trailing stop
  - `timeframe`: M30 London breakout gated by H4 30-bar OLS trend and H1 480-bar volatility expansion
  - `execution_contract`: Simultaneous Gate A (signed_z_trend_h4 > 0.0) and Gate B (v_regime_h1 >= 1.0) on USDJPY
  - `market_scope`: USDJPY Asia-to-London continuation breakouts
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Treat USDJPY and AUDJPY as distinct microstructural instruments rather than assuming a shared Yen-cross continuation law
  - Require a fundamentally different, pre-registered USDJPY economic catalyst (not H4xH1 London continuation or inverted OUTSIDE rescue) before any future USDJPY research track
- **Linked Case IDs**: `GSR-FXREG-001-USDJPY`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W04_decision.md` (SHA-256: `ac22047bf10fdd03383f7e4bf49a18b69ba20db83e418b39ef92bcfba4453f7c`) — 2027W04 split decision permanently freezing USDJPY leg
  - `[SPARK_AUDIT]` `research/gsr_2027w04/GSR-202701-W3-SPARK.md` (SHA-256: `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64`) — Aegis independent audit refuting common Yen-cross hypothesis via heterogeneity test

## `FAIL-XAUUSD-D1-POWER-WALL-AND-1OZ-DISCRETE-DD` — 金スポットD1長期保有の標本検定力壁＆最小1oz離散ロット資本振幅増幅 (Gold Spot D1 Multi-Week Statistical Power Wall & 1oz Discrete Lot Capital Amplification)

- **Physical Mechanism (Label-Free)**: On a 50,000 JPY domestic 20x commodity CFD account constrained to a minimum trade size of 0.01 lot (1 troy oz), pairing daily NY-Close macro triggers with 5 to 10 weekday holding horizons and daily ATR-scaled stop distances (roughly 15 to 25 USD/oz) creates two simultaneous structural walls. First, a 7-year in-sample window yields too few non-overlapping 10-weekday cycles to overcome right-skewed single-trade dispersion under Newey-West HAC and Bonferroni intervals (a pure sample-size statistical power wall). Second, holding 1 troy oz with a wide daily stop distance elevates single-trade yen exposure to roughly 4 percent of initial capital (about four times a fixed 500 JPY baseline unit), amplifying capital path excursions nearly fivefold even when statutory 20x margin maintenance ratios stay comfortably elevated. In addition, immediate equity-stress triggers encounter initial dash-for-cash liquidation flows in Gold spot.
- **Applicability Scope**:
  - `payoff_structure`: Single-position Gold spot XAUUSD CFD (0.01 lot = 1 troy oz minimum) with daily ATR volatility stop and 5 to 10 weekday time-stop or trailing exit under a 50,000 JPY domestic 20x account cap
  - `timeframe`: NY-Close D1 bars joined causally (D 22:00 UTC to next weekday 02:00 UTC) with 5 to 10 weekday holding horizons
  - `execution_contract`: Strict Bid/Ask sequential tick execution with daily US 2Y linked funding markup (+150 to +250 bp/year) and 1-position live-slot-release slot gating
  - `market_scope`: Gold spot (XAUUSD) gated by US Treasury 10Y real-yield 20-day changes or CBOE VIX / S&P 500 stress indicators
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Step down entry execution, stop sizing, and holding horizon to H1/H4 intraday-to-short-swing structure (target SL 5 to 8 USD/oz keeping 1 troy oz exposure near 1.2 to 1.8 percent of 50,000 JPY, holding 1 to 2 weekdays, targeting 250 to 400 independent IS observations) while retaining daily US 10Y real-yield macro alignment (W10 GSR-XAUUSD-002)
  - Alternatively operate on an instrument or account base where fractional lot sizing keeps per-trade exposure strictly aligned with 1 percent of equity
  - If W10 H1/H4 Gold spot step-up also does not clear IS gates, formally graduate from Gold spot and transition to Phase 3 Step 3-B equity index CFDs (US500 / JP225)
- **Linked Case IDs**: `GSR-XAUUSD-001`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W09_decision.md` (SHA-256: `c9dcdcdf35d842c09a2e2784e8637c6f32ef5af6e839cf19b383c0593914a755`) — 2027W09 Director final ruling documenting the D1 n=80 power wall and 1oz discrete capital amplification
  - `[IS_MEASURED_JSON]` `research/gsr_2027w09/stage2_results_summary_gsr_xauusd_001.json` (SHA-256: `96e044be35dadec022105b4177c9b88769371875a2c03991ba0f40c0792083c6`) — Measured Stage 2 IS summary quantifying Track A n=80, 4.78x Mode 2-A vs Mode 1 excursion ratio, and Track B stress liquidation
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W09_Stage3_to_W10_Stage1_Handover.md` (SHA-256: `f8440c7f379a93687ac7b695a81b196a6be4eb507ded170f0033c05be01de6af`) — W09 to W10 H1/H4 structural resolution design and W10 graduation gate contract

## `FAIL-XAUUSD-H1H4-FRICTION-COMPRESSION-SN-COLLAPSE` — 金スポットH1/H4 SL圧縮による1oz DD壁解消と引き換えの摩擦比率膨張・S/N崩壊 (Gold Spot H1/H4 Stop Compression Friction Dominance & Signal-to-Noise Collapse)

- **Physical Mechanism (Label-Free)**: On a 50,000 JPY domestic 20x Gold spot CFD account restricted to a minimum discrete contract size of 0.01 lot (1 troy oz), compressing stop-loss distances from daily swing scale (15 to 25 USD/oz) down to H1/H4 intraday-to-48-hour scale (5 to 10 USD/oz) aligns single-trade yen exposure near 1.2 to 1.4 percent of initial capital and removes discrete-lot capital excursion amplification. However, because retail Gold bid-ask spread, round-trip execution slippage, and overnight funding scale proportionally against a much tighter stop denominator while intraday and 48-hour spot excursions remain noise-dominated, transaction friction absorbs over half of raw mid-price movement and sharply compresses per-trade signal-to-noise. Meanwhile, shorter-horizon moving-average pullback reclaims on H4 bars suffer severe adverse selection during volatile trend pauses. Together with the D1 discrete-lot and sample-size barrier, this establishes a structural sizing-versus-friction pincer on 50,000 JPY spot Gold CFDs.
- **Applicability Scope**:
  - `payoff_structure`: XAUUSD spot CFD at 50,000 JPY domestic 20x leverage (0.01 lot = 1 troy oz minimum) with H1/H4 volatility stops capped at 5 to 10 USD/oz and 24h/48h Friday-capped time-stop or trailing exits
  - `timeframe`: UTC H1 London/NY Asia range breakout (24h horizon) and UTC H4 EMA20 pullback reclaim (48h horizon) gated by causal daily US Treasury 10Y real-yield 20-day shifts
  - `execution_contract`: Strict Bid/Ask sequential tick execution with realistic retail spread, 0.10 to 0.20 USD/oz round-trip slippage, and daily US 2Y linked funding markup (+150 to +250 bp/year)
  - `market_scope`: Spot Gold (XAUUSD) intraday-to-48-hour CFD trading under a 50,000 JPY domestic 20x capital base
- **Reopen Conditions (Legitimate Premise Changes)**:
  - Access genuinely smaller fractional Gold sizing (such as 0.1 oz micro CFD or ETF fractional units) OR operate on a larger capital base (>= 250,000 JPY) where D1 10-weekday swing stops can execute at 1 percent risk per trade without 4.78x discrete-lot capital excursion amplification
  - Deploy the audited research factory to a distinct non-FX asset class with structural equity risk premia and mean-reverting stress liquidity dynamics (Phase 3 Step 3-B Equity Index CFDs US500 / JP225)
- **Linked Case IDs**: `GSR-XAUUSD-002`
- **Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W10_decision.md` (SHA-256: `c2cc53f705db1b09c2124b3f517b8d2d66160640ed8a0e204747f49c0807a29c`) — 2027W10 Director final ruling proving the 50k JPY 1oz-vs-friction pincer and formally graduating Gold spot XAUUSD
  - `[IS_MEASURED_JSON]` `research/gsr_2027w10/stage2_results_summary_gsr_xauusd_002.json` (SHA-256: `e287af42eb962d0683622502da84c4b0016e2acec8c46a38ce19a4e4855877d3`) — Measured Stage 2 IS summary quantifying 1.29x Mode 2-A vs Mode 1 DD ratio alongside 52.8% friction absorption and H4 pullback collapse
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W10_Stage3_to_W11_Stage1_Handover.md` (SHA-256: `7b35df57378365aec3849a946f91758d9274a104546fbb5964856867ef4ea0bb`) — W10 Gold graduation handover to DIAG-POSTLOSS-RETRY-001 and W11 Phase 3 Step 3-B Equity Index CFDs
