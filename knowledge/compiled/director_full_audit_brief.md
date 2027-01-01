<!-- GENERATED_DO_NOT_EDIT | view=director_full_audit_brief.md | source_cards_sha256=1635fc191563285b6f32cb9f42a1377c3497f8fdc0838404afec0dc55594d9cb -->
# Master Director Full Audit Brief (Outcomes & Provenance)

> **GENERATED_DO_NOT_EDIT**: This file is deterministically compiled by `tools/knowledge_compiler/compile_knowledge.py`.
> **source_cards_sha256**: `1635fc191563285b6f32cb9f42a1377c3497f8fdc0838404afec0dc55594d9cb`
> **Authority Hierarchy**: `PRIMARY_CANONICAL (00_Project_Control / research)` > `KNOWLEDGE_CARDS (knowledge/cards/*.json)` > `COMPILED_VIEWS (knowledge/compiled/*.md)`

## 0. Portfolio Governance Overview

- **Active Head Cases**: `24` | **Superseded Ancestors**: `3` | **Active Failure Cards**: `16`

## 1. Active Case Audit Ledger

| Case ID | Week | Domain | Status | OOS Status | Spark Audit | Verdict Summary |
|---|---|---|---|---|---|---|
| `BO-EUR-005` | `GSR-2026W46` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W2-WED-SPARK` (`FAIL`) | Permanently rejected prior EURUSD 5m BO baseline; retained as anti-retest boundary reference alongside W46 audit. |
| `GSR-CLIMAX-001` | `GSR-2026W46` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W2-WED-SPARK` (`FAIL`) | REJECTED at IS Gate 2/3/5; single isolated corner peak collapsed in adjacent disjoint slices. |
| `GSR-FAKEOUT-001` | `GSR-2026W46` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W2-WED-SPARK` (`FAIL`) | REJECTED at IS Gate 2/3/5; Spark audit exposed cumulative-grid Pseudo-Plateau artifact. |
| `GSR-PULLBACK-001` | `GSR-2026W46` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W2-WED-SPARK` (`FAIL`) | REJECTED at IS Gate 2/3/5 with severe negative expectancy across all friction levels. |
| `GSR-EXHAUST-001` | `GSR-2026W47` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W3-WED-SPARK` (`FAIL`) | REJECTED and permanently frozen; negative ablation vs control and micro-friction collapse (TRAP-05). |
| `GSR-SHOCKDECAY-001` | `GSR-2026W47` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W3-WED-SPARK` (`FAIL`) | REJECTED and permanently frozen; negative ablation, micro-friction collapse (TRAP-05), and zero cross-pair grid repeatability. |
| `GSR-NYCUT-001` | `GSR-2026W49` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202611-W5-WED-SPARK` (`FAIL`) | Immediately REJECTED and permanently frozen in W49; negative across all cohorts with TRAP-05 friction collapse. |
| `GSR-TKYFIX-002` | `GSR-2026W49` | `BO_STANDARD` | `OOS_FAIL_PERMANENT_FREEZE` | `CONSUMED_VIEWED_EVAL_LOCKED` | `GSR-202611-W5-WED-SPARK` (`FAIL`) | OOS_FAIL and permanently frozen in W49; GSR_TKYFIX_002.mq4 cancelled; USDJPY 09:55 2022-2026 locked as VIEWED_EVAL. |
| `GSR-LDNFIX-002` | `GSR-2026W51` | `BO_STANDARD` | `OOS_FAIL_PERMANENT_FREEZE` | `CONSUMED_VIEWED_EVAL_LOCKED` | `GSR-202612-W2-THU-SPARK` (`FAIL`) | OOS_FAIL and permanently frozen in W51 due to 4-fold structural non-stationarity; scheduled fixing 5m BO series terminated. |
| `GSR-VOLBRK-001` | `GSR-2026W52` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202612-W3-THU-SPARK` (`FAIL`) | All 3 pairs REJECTED and permanently frozen; frictionless inverted contrarian rate also below BE, establishing EPS=1e-9 rule. |
| `GSR-CROSSLL-001` | `GSR-2027W01` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202612-W4-THU-SPARK` (`FAIL`) | REJECTED and permanently frozen; pure random walk even before friction. |
| `GSR-FXVOL-001` | `GSR-2027W01` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202612-W4-THU-SPARK` (`FAIL`) | REJECTED and permanently frozen; established the Compression-SL Paradox failure mechanism. |
| `GSR-EVTOPEN-001` | `GSR-2027W02` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202701-W1-SPARK` (`FAIL`) | All 72 series REJECTED (0/72 pass) and permanently frozen; concluded the 5-minute BO track and triggered pivot to FX_EXPANSION. |
| `GSR-LIQSHIFT-001` | `GSR-2027W02` | `BO_STANDARD` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202701-W1-SPARK` (`FAIL`) | REJECTED and permanently frozen; 0/192 plateau cells, 100% ruin on all 3 pairs, and 36-rule forensics proved filter rescue impossible. |
| `GSR-FXSES-001` | `GSR-2027W03` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202701-W2-SPARK` (`FAIL`) | All 12 series REJECTED (0/12 pass) and permanently frozen; proved SL floor compressed spread tax to 1.93%-4.42% R but unfiltered daily noise caused CLB<0 and EURUSD home-market ruin. |
| `GSR-FXREG-001-USDJPY` | `GSR-2027W04` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `GSR-202701-W3-SPARK` (`PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`) | REJECTED and permanently frozen; common Yen-cross hypothesis disproven (Cochran Q=8.027, p=0.00461, I^2=87.5%). |
| `GSR-FXREG-001-AUDJPY_V2` | `GSR-2027W05` | `FX_EXPANSION` | `OOS_FAIL_PERMANENT_FREEZE` | `CONSUMED_VIEWED_EVAL_LOCKED` | `GSR-202701-W4-SPARK` (`FAIL`) | OOS_FAIL_PERMANENT_FREEZE (1/4 pre-registered criteria passed; Aegis independent audit GSR-202701-W4-SPARK confirmed FAIL and ruled out false rejection). AUDJPY 2022-2026 London M30 band irreversibly moved to CONSUMED_VIEWED_EVAL_LOCKED. |
| `GSR-FXSWG-001` | `GSR-2027W06` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed, 0/2 EXIT_B diagnostic passed; zero OOS touched; Spark audit waived under owner-approved IS-reject fast-close with Master Director 100% independent Python reconciliation). |
| `GSR-FXCS-001` | `GSR-2027W07` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [0/4 each], 0/2 EXIT_B diagnostic passed, gross Mid negative across all 4 series; zero OOS touched; Spark audit waived under owner-approved IS-reject fast-close with Master Director 100% independent Python reconciliation; Price-Only 3-Pair FX formally graduated after 22 cases / 11 failures across all 5 price-only domains). |
| `GSR-FXCARRY-001` | `GSR-2027W08` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 1/4, Track B 2/4]; EXIT_B also 0/2 FAIL; 2-pair JPY carry and A+B combined FAIL; zero OOS opened; Spark audit waived by Owner Option A fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 12 series and 10,671 outcome rows; Major 3-Pair FX Exploration formally graduated after 23 strategies / 12 failures, pivoting to Phase 3 Step 3-A Gold XAUUSD). |
| `GSR-XAUUSD-001` | `GSR-2027W09` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 2/4, Track B 1/4]; secondary EXIT_B 0/2 FAIL; Combined A+B FAIL; Reverse SHORT strongly negative confirming non-zero-sum Gold directional asymmetry; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 13 series and 5,258 outcome rows; W10 steps up to GSR-XAUUSD-002 H1/H4 macro-aligned Gold strategy plus DIAG-POSTLOSS-RETRY-001 registered in Director backlog). |
| `GSR-XAUUSD-002` | `GSR-2027W10` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 3/4, Track B 0/4]; secondary EXIT_B 0/2 FAIL; Combined A+B FAIL; Reverse SHORT negative; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark audit waived by Owner Option A fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 15 series and 1,923 outcome rows; triggers pre-registered W10 Gold Graduation Gate -> Phase 3 Step 3-A Gold Spot XAUUSD exploration FORMALLY GRADUATED; Owner Option A sequence locked: DIAG-POSTLOSS-RETRY-001 next -> W11 Phase 3 Step 3-B Equity Index CFD US500/JP225). |
| `GSR-EQIDX-001` | `GSR-2027W11` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 1/4, Track B 2/4]; secondary EXIT_B 0/2 FAIL; Combined A+B statistically unconfirmed; Reverse SHORT negative; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 12 series and 8,252 trade rows; empirically validated 50k JPY domestic 10x MICRO CFD account viability with DD amp ratio 0.85x-0.88x and minMMR 633.9%-706.1% while proving STANDARD 10x unviable; Owner 2-step sequence locked: DIAG-TECH-SWING-001 [EMA20/80/300 5-track] next -> W12 pivot to alternative markets & external data fusion). |
| `GSR-EQIDX-002` | `GSR-2027W12` | `FX_EXPANSION` | `REJECTED_PERMANENT_FREEZE` | `UNTOUCHED_100PCT_LOCKED` | `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` (`WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`) | REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 0/4, Track B 0/4]; secondary EXIT_B 0/4 FAIL; Combined A+B negative; Reverse SHORT deeply negative; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 16 series and 15,939 trade rows [HAC max diff 1.75e-11]; triggers pre-registered W12 formal graduation from Phase 3 Step 3-B Equity Index CFD after W11+W12 2-round proof and immediate pivot to Owner Option B: Phase 3 Step 3-C Crypto BTCUSD). |

## 2. Detailed Audit Outcomes & Primary SHA-256 Evidence

### `BO-EUR-005` (GSR-2026W46 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD IS 2015-2021 prior baseline archived in W46 decision record and permanent rejection log
- **Verdict Summary**: Permanently rejected prior EURUSD 5m BO baseline; retained as anti-retest boundary reference alongside W46 audit.
- **Key Metrics Note**: Archived pre-W46 rejection; W46 re-audit confirmed legacy EURUSD contrarian 5m BO structures fail under strict 300s Open[t+1]->Open[t+6] and +0.1p friction.
- **Spark Independent Audit**: `GSR-202611-W2-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W46_decision.md` (SHA-256: `b45a61e2ad3654c98e611b5c77e178ad888b1120f54b5c744d8f6fa3d3cf4ea0`) — W46 final decision referencing BO-EUR-005 permanent exclusion

### `GSR-CLIMAX-001` (GSR-2026W46 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD IS 2015-2021 (n=734 valid 6-bar opportunities; 2022+ OOS 1,781,411 M1 rows blocked)
- **Verdict Summary**: REJECTED at IS Gate 2/3/5; single isolated corner peak collapsed in adjacent disjoint slices.
- **Key Metrics Note**: +0.1p WR 50.14% (EV -0.0725, CLB -0.1377, t=-2.183); +0.2p 48.23%, +0.3p 46.87%; 0/192 plateau cells CLB>0; isolated corner n=40 collapsed to 40-50% in neighbors.
- **Spark Independent Audit**: `GSR-202611-W2-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-PSEUDO-PLATEAU-CUMULATIVE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W46_decision.md` (SHA-256: `b45a61e2ad3654c98e611b5c77e178ad888b1120f54b5c744d8f6fa3d3cf4ea0`) — W46 official decision record freezing GSR-CLIMAX-001

### `GSR-FAKEOUT-001` (GSR-2026W46 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD IS 2015-2021 (n=1,401 valid opportunities; 192-cell non-cumulative 3D marginal audit)
- **Verdict Summary**: REJECTED at IS Gate 2/3/5; Spark audit exposed cumulative-grid Pseudo-Plateau artifact.
- **Key Metrics Note**: +0.1p WR 48.82% (EV -0.0968, CLB -0.1460, t=-3.857); 0/192 cells CLB>0; non-cumulative decomposition proved apparent 9-cell zone came from one n=67 corner while all adjacent slices were 25.00%-48.21%.
- **Spark Independent Audit**: `GSR-202611-W2-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-PSEUDO-PLATEAU-CUMULATIVE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W46_decision.md` (SHA-256: `b45a61e2ad3654c98e611b5c77e178ad888b1120f54b5c744d8f6fa3d3cf4ea0`) — W46 official decision record documenting Pseudo-Plateau discovery and freeze

### `GSR-PULLBACK-001` (GSR-2026W46 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD IS 2015-2021 (n=4,597 valid 6-bar opportunities; 2022+ OOS blocked)
- **Verdict Summary**: REJECTED at IS Gate 2/3/5 with severe negative expectancy across all friction levels.
- **Key Metrics Note**: +0.1p WR 44.88% (EV -0.1698, CLB -0.1964, t=-12.506); +0.2p 43.48%, +0.3p 42.55%; 0/192 plateau cells CLB>0.
- **Spark Independent Audit**: `GSR-202611-W2-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W46_decision.md` (SHA-256: `b45a61e2ad3654c98e611b5c77e178ad888b1120f54b5c744d8f6fa3d3cf4ea0`) — W46 official decision record freezing GSR-PULLBACK-001

### `GSR-EXHAUST-001` (GSR-2026W47 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD (n=9,395) and USDJPY (n=10,263) IS 2015-2021 M1; 2022+ OOS locked
- **Verdict Summary**: REJECTED and permanently frozen; negative ablation vs control and micro-friction collapse (TRAP-05).
- **Key Metrics Note**: EURUSD +0.1p WR 49.88% (CLB -0.0960), USDJPY 49.29% (CLB -0.1060); reverse ablation -2.40%pt vs control; median favorable move 0.0-0.1p; 0/7 years positive.
- **Spark Independent Audit**: `GSR-202611-W3-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MICRO-FRICTION-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W47_decision.md` (SHA-256: `0e0ece1dee66e1869ad438760f1b7f24565282d21d5c2ed5a28d9500e129e78e`) — W47 official decision record freezing GSR-EXHAUST-001

### `GSR-SHOCKDECAY-001` (GSR-2026W47 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD (n=11,749) and USDJPY (n=11,964) IS 2015-2021 M1; 2022+ OOS locked
- **Verdict Summary**: REJECTED and permanently frozen; negative ablation, micro-friction collapse (TRAP-05), and zero cross-pair grid repeatability.
- **Key Metrics Note**: EURUSD +0.1p WR 51.03% (CLB -0.0727), USDJPY 51.14% (CLB -0.0704); reverse ablation -0.32%pt / -0.45%pt; median move 0.1p; 0/7 years positive.
- **Spark Independent Audit**: `GSR-202611-W3-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MICRO-FRICTION-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W47_decision.md` (SHA-256: `0e0ece1dee66e1869ad438760f1b7f24565282d21d5c2ed5a28d9500e129e78e`) — W47 official decision record freezing GSR-SHOCKDECAY-001

### `GSR-NYCUT-001` (GSR-2026W49 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: EURUSD (n=392 PURE_STRONG / 1,048 ALL) and USDJPY (n=399 / 1,027) IS 2015-2021; OOS locked
- **Verdict Summary**: Immediately REJECTED and permanently frozen in W49; negative across all cohorts with TRAP-05 friction collapse.
- **Key Metrics Note**: EURUSD ALL +0.1p 50.86% / PURE_STRONG 48.21% (EV -0.1080, median 0.00p); USDJPY ALL 49.76% / PURE_STRONG 47.37% (EV -0.1237, median -0.20p); reverse ablation -5.27%pt/-5.28%pt.
- **Spark Independent Audit**: `GSR-202611-W5-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MICRO-FRICTION-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W49_decision.md` (SHA-256: `2063deb23cfb5740f87c2917db48dd6439415a559fea19b00942658be581ee5d`) — W49 official decision record permanently freezing GSR-NYCUT-001

### `GSR-TKYFIX-002` (GSR-2026W49 / `OOS_FAIL_PERMANENT_FREEZE`)
- **Supersedes**: `GSR-TKYFIX-001`
- **Evaluated Scope**: USDJPY 09:55 JST IS 2015-2021 (W48 PASS_CANDIDATE n=360) -> W49 One-Shot OOS 2022-2026 (n=256)
- **Verdict Summary**: OOS_FAIL and permanently frozen in W49; GSR_TKYFIX_002.mq4 cancelled; USDJPY 09:55 2022-2026 locked as VIEWED_EVAL.
- **Key Metrics Note**: W48 IS +0.1p WR 60.56% (CLB +0.0222); W49 OOS (n=256) collapsed to +0.1p WR 55.08% (CLB -0.0976), +0.2p 53.13% (<BE), reverse ablation vs NONE (-4.50%pt), Max DD 34.82%-46.37%, ATR14 covariate shift 1.736x.
- **Spark Independent Audit**: `GSR-202611-W5-WED-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-FIXING-COVARIATE-SHIFT`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W48_decision.md` (SHA-256: `d88dfd8449e698ef11dfdd3c824a7f77e9470ea149a8747de21abd524eb592dd`) — W48 IS 5-gate pass and One-Shot OOS contract
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W49_decision.md` (SHA-256: `2063deb23cfb5740f87c2917db48dd6439415a559fea19b00942658be581ee5d`) — W49 One-Shot OOS FAIL ruling and permanent freeze

### `GSR-LDNFIX-002` (GSR-2026W51 / `OOS_FAIL_PERMANENT_FREEZE`)
- **Supersedes**: `GSR-LDNFIX-001`
- **Evaluated Scope**: EURUSD/GBPUSD IS 2015-2021 (W50 ALL 5 GATES PASS) -> W51 One-Shot OOS 2022-2026 (Scheme 1 EURUSD n=728, Scheme 4 n=957 days)
- **Verdict Summary**: OOS_FAIL and permanently frozen in W51 due to 4-fold structural non-stationarity; scheduled fixing 5m BO series terminated.
- **Key Metrics Note**: W51 OOS Scheme 1 +0.1p WR 55.77% (CLB -0.0402), +0.2p 53.85% (<BE, -2,800 JPY), Max DD 29.62%/44.20% (>25%); 2024-2026 3 consecutive years <BE at +0.2p; BST fell 62.07%->53.38%; w_twap_5m_ratio sign-flipped; first 2m edge vanished.
- **Spark Independent Audit**: `GSR-202612-W2-THU-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-FIXING-COVARIATE-SHIFT`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W50_decision.md` (SHA-256: `58e08cf66dfaf86a6914c5b9f012924ff8c011e007c635b13f851064fa9860e4`) — W50 IS 5-gate pass and One-Shot OOS contract
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W51_decision.md` (SHA-256: `fdac9a42c769b6f3f5fbd1e457151e5de1c7ca3e2ac06f2a2187d93055b74551`) — W51 One-Shot OOS FAIL ruling, 4-fold non-stationarity diagnosis, and series termination

### `GSR-VOLBRK-001` (GSR-2026W52 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: AUDJPY (26,345), EURUSD (34,055), USDJPY (33,577) IS 2015-2021 (total n=93,977); OOS 100% locked
- **Verdict Summary**: All 3 pairs REJECTED and permanently frozen; frictionless inverted contrarian rate also below BE, establishing EPS=1e-9 rule.
- **Key Metrics Note**: +0.1p WR 45.36% / 45.69% / 46.15% (CLB -0.172 / -0.165 / -0.156), 0/192 cells CLB>0, 0/7 years positive; zero-friction draw-adjusted inverted WR 51.64% / 50.25% / 50.22% (<54.0541%).
- **Spark Independent Audit**: `GSR-202612-W3-THU-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MICRO-FRICTION-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2026W52_decision.md` (SHA-256: `94fc63a979020d2c70d3208b07f0cca0c490fe42b0217075312c5b005b18f170`) — W52 official decision record freezing GSR-VOLBRK-001 and establishing EPS=1e-9 rule

### `GSR-CROSSLL-001` (GSR-2027W01 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: AUDJPY IS 2015-2021 Track A (n=148,944 full-tick synchronous events; AUDJPY 2022-2026 OOS 100% locked)
- **Verdict Summary**: REJECTED and permanently frozen; pure random walk even before friction.
- **Key Metrics Note**: +0.1p WR 46.603% (EV -0.13784, CLB -0.14258), 0/64 plateau cells CLB>0; inverted +0.0p WR 49.963% (pure coin toss); real half-spread WR 41.926%.
- **Spark Independent Audit**: `GSR-202612-W4-THU-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W01_decision.md` (SHA-256: `aca631a84c9a761935c018f7585f930fac18f185b537de20106a1945939493c9`) — 2027W01 official decision record freezing Track A GSR-CROSSLL-001

### `GSR-FXVOL-001` (GSR-2027W01 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: AUDJPY / EURUSD / USDJPY IS 2015-2021 Track B (n=10,371 executed FX trades; OOS 100% locked)
- **Verdict Summary**: REJECTED and permanently frozen; established the Compression-SL Paradox failure mechanism.
- **Key Metrics Note**: spread+0.1p WR 30.065%, E[R] -0.26031 R, CLB -0.28840 R; all 7 years and all 5 sessions negative; harmonic mean SL shrunk to 4.017p causing -0.137R to -0.238R spread tax; even zero-cost E[R] was -0.098 R.
- **Spark Independent Audit**: `GSR-202612-W4-THU-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-COMPRESSION-SL-PARADOX`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W01_decision.md` (SHA-256: `aca631a84c9a761935c018f7585f930fac18f185b537de20106a1945939493c9`) — 2027W01 official decision record freezing Track B GSR-FXVOL-001

### `GSR-EVTOPEN-001` (GSR-2027W02 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: 4 events x 3 pairs x 2 directions x 3 cohorts = 72 series IS 2015-2021 (n=21,570 / Non-Flat 21,340, M=24); OOS 100% locked
- **Verdict Summary**: All 72 series REJECTED (0/72 pass) and permanently frozen; concluded the 5-minute BO track and triggered pivot to FX_EXPANSION.
- **Key Metrics Note**: 0/72 passed; only positive +0.1p Top-1 (n=536, WR 55.78%) failed CLB (-0.0438), Bonf(24) (-0.0873, p=1.000), WF LATE (53.95%), and +0.2p (53.54%); 65/72 ruined under 50k JPY.
- **Spark Independent Audit**: `GSR-202701-W1-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MULTIPLE-TESTING-NOISE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W02_decision.md` (SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`) — 2027W02 official decision record freezing GSR-EVTOPEN-001
  - `[SPARK_AUDIT]` `research/gsr_2027w02/GSR-202701-W1-SPARK.md` (SHA-256: `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d`) — Aegis independent audit confirming 0/72 FAIL
  - `[IS_MEASURED_JSON]` `research/gsr_2027w02/stage2_results_summary_gsr_evtopen_001.json` (SHA-256: `bc335d474d5cd8311fe5f315efcaf8beaef602c8e1b8e968d20abf367d06f3ca`) — Measured IS Stage 2 results summary JSON for 72 series

### `GSR-LIQSHIFT-001` (GSR-2027W02 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: AUDJPY (38,133), EURUSD (36,460), USDJPY (42,595) IS 2015-2021 (total n=117,188) + 36-rule forensics; OOS 100% locked
- **Verdict Summary**: REJECTED and permanently frozen; 0/192 plateau cells, 100% ruin on all 3 pairs, and 36-rule forensics proved filter rescue impossible.
- **Key Metrics Note**: +0.1p WR 50.04% / 48.62% / 48.97% (CLB -0.0836 to -0.1101); inverted +0.0p WR 45.84%-46.30%; 50k JPY capital ruin_flag=True on all 3 pairs; 36 countermeasures efficiency ratio 0.919-1.078.
- **Spark Independent Audit**: `GSR-202701-W1-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-BO5M-BE-WALL, FAIL-MICRO-FRICTION-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W02_decision.md` (SHA-256: `91d4e1041d916ed4a0ca83e52df1bcd4390a906c76f8c959d4fd6d47836f5ede`) — 2027W02 official decision record freezing GSR-LIQSHIFT-001
  - `[SPARK_AUDIT]` `research/gsr_2027w02/GSR-202701-W1-SPARK.md` (SHA-256: `6921fbfafb965c16e10a9a62a442aaefd992e546e1cce57600d4be315b33b21d`) — Aegis independent audit confirming FAIL and zero filter rescue
  - `[IS_MEASURED_JSON]` `research/gsr_2027w02/stage2_results_summary_gsr_2027w02.json` (SHA-256: `bd7c64aa02bb179e45b9ae44c4b3b2906680661ab7f5f25957b8801a1de82875`) — Measured IS Stage 2 results summary JSON

### `GSR-FXSES-001` (GSR-2027W03 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: 3 pairs x 2 directions x 2 exits = 12 series IS 2015-2021 (CORE n=3,695, 14,844 full-tick Bid/Ask scans, M=12); OOS 100% locked
- **Verdict Summary**: All 12 series REJECTED (0/12 pass) and permanently frozen; proved SL floor compressed spread tax to 1.93%-4.42% R but unfiltered daily noise caused CLB<0 and EURUSD home-market ruin.
- **Key Metrics Note**: Top USDJPY/CONT/A +0.0805 R had CLB -0.0150, Bonf(12) -0.0592, Mode1 DD 26.56%, and 65.7% Monday / 48.9% 2020 concentration; AUDJPY/CONT/B +0.0580 R (CLB -0.0193); EURUSD/CONT ruined (DD 99.64%) and poisoned 3-pair portfolio (DD 68%-75%).
- **Spark Independent Audit**: `GSR-202701-W2-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-MULTIPLE-TESTING-NOISE, FAIL-EURUSD-HOME-ADVERSE-SELECTION`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W03_decision.md` (SHA-256: `7ca2108cc0012f6619f9d258c3c5b5a8441c9ff6029f043827bab70aa64b96c8`) — 2027W03 official decision record freezing GSR-FXSES-001
  - `[SPARK_AUDIT]` `research/gsr_2027w03/GSR-202701-W2-SPARK.md` (SHA-256: `958308ef7e4d4089e92bd3798ee34ffd336242cbf0fe430ef331f35a68153d9b`) — Aegis independent audit confirming 0/12 FAIL and Monday/2020 concentration
  - `[IS_MEASURED_JSON]` `research/gsr_2027w03/stage2_results_summary_gsr_fxses_001.json` (SHA-256: `337524aba2b20635f5b30ccf0063e5a7d549aca6c92ea4e629f0ae91cd817b88`) — Measured IS Stage 2 12-series full-tick results JSON

### `GSR-FXREG-001-USDJPY` (GSR-2027W04 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: USDJPY PRIMARY_PASS IS 2015-2021 (n=187 out of BASE_CORE n=1,135, M=2 strengthened hurdle); OOS 100% locked
- **Verdict Summary**: REJECTED and permanently frozen; common Yen-cross hypothesis disproven (Cochran Q=8.027, p=0.00461, I^2=87.5%).
- **Key Metrics Note**: +0.1p E[R] -0.0955 R (PF 0.810, WR 33.69%, CLB -0.2671, Bonf(2) -0.2920, Boot CI -0.2590, 3/7 yrs positive, Tue-Fri -0.1722 R, Mode1 DD 26.48%); complement OUTSIDE (n=948) was +0.0791 R (delta_er -0.1745 R, Welch t=-1.689).
- **Spark Independent Audit**: `GSR-202701-W3-SPARK` -> `PASS_CANDIDATE_FOR_AUDJPY_ONESHOT_OOS`
- **Linked Failure IDs**: `FAIL-USDJPY-H4-OVEREXTENSION-REVERSION`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W04_decision.md` (SHA-256: `ac22047bf10fdd03383f7e4bf49a18b69ba20db83e418b39ef92bcfba4453f7c`) — 2027W04 split decision permanently freezing USDJPY leg
  - `[SPARK_AUDIT]` `research/gsr_2027w04/GSR-202701-W3-SPARK.md` (SHA-256: `496e264e09a54d5b119c2abca879b31861ba246bb82dee61a45687d66d2fbb64`) — Aegis audit disproving common Yen-cross hypothesis via Cochran Q=8.027
  - `[IS_MEASURED_JSON]` `research/gsr_2027w04/stage2_results_summary_gsr_fxreg_001.json` (SHA-256: `6f7b88c03f925280f1e0ca9743c4ad9d66d059e35bcc90847b3d4d438e654098`) — Measured IS Stage 2 full-tick results JSON

### `GSR-FXREG-001-AUDJPY_V2` (GSR-2027W05 / `OOS_FAIL_PERMANENT_FREEZE`)
- **Supersedes**: `GSR-FXREG-001-AUDJPY`
- **Evaluated Scope**: AUDJPY PRIMARY_PASS strict M=1 One-Shot OOS (2022-01-03 to 2026-10-15 UTC, n=130 out of BASE_CORE n=734, total 1,486 full-tick Bid/Ask scans across 172,426,814 ticks; USDJPY & EURUSD OOS untouched)
- **Verdict Summary**: OOS_FAIL_PERMANENT_FREEZE (1/4 pre-registered criteria passed; Aegis independent audit GSR-202701-W4-SPARK confirmed FAIL and ruled out false rejection). AUDJPY 2022-2026 London M30 band irreversibly moved to CONSUMED_VIEWED_EVAL_LOCKED.
- **Key Metrics Note**: +0.1p E[R]=-0.0484 R, WR=34.62%, PF=0.902, CLB_97.5%(t)=-0.2424 R (t=-0.4935, p1=0.6888), +0.2p E[R]=-0.0533 R, gross mid +0.0080 R, spread tax 0.0514 R, IS-to-OOS decay +119.65% (z=-2.287, p=0.0222), Mode 1 46,854 JPY (Max DD 18.15%, unrecovered since 2023-03-24, Boot MDD p95 31.88%), Mode 2-A 50,153 JPY (+153 JPY, DD 6.63%), Mode 2-B 45,819 JPY (-4,181 JPY, DD 16.82%), SENS10 -0.1782 R (PF 0.676, CLB -0.4801), BASE_CORE -0.0703 R, OUTSIDE -0.0751 R (Welch delta +0.0267 R p1=0.4166), EXIT_A PRIMARY -0.0730 R, 1/5 positive years (2022 only), BOJ shock matches 0.
- **Spark Independent Audit**: `GSR-202701-W4-SPARK` -> `FAIL`
- **Linked Failure IDs**: `FAIL-LONDON-BREAKOUT-IS-REGIME-OVERFIT, FAIL-USDJPY-H4-OVEREXTENSION-REVERSION`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W05_decision.md` (SHA-256: `41115737d419acfd56d35543b217c1daecaa13b4e1979ec0a8a271f451396c9d`) — 2027W05 Director final ruling permanently freezing GSR-FXREG-001 AUDJPY
  - `[IS_MEASURED_JSON]` `research/gsr_2027w05/stage2_oos_results_summary_gsr_fxreg_001_audjpy.json` (SHA-256: `675d3515ef4195fe999a580b86fef165ddc5dcd99cd65ddb7967db058a8f9801`) — Measured Stage 2 strict M=1 One-Shot OOS full-tick Bid/Ask results JSON
  - `[SPARK_AUDIT]` `research/gsr_2027w05/GSR-202701-W4-SPARK.md` (SHA-256: `d703c580075eef6e98762d135d25b0690f223a5568d450fe72420637e6ba3d3b`) — Aegis independent audit confirming FAIL and zero false rejection
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W05_Stage3_to_W06_Stage1_Handover.md` (SHA-256: `2e15434b78ff2a0cfb390df600a7c5f9e0c838be6a1efe10e3230ee389a0b5e2`) — W05 to W06 paradigm-shift handover and OOS consumption ledger

### `GSR-FXSWG-001` (GSR-2027W06 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only (3-pair AUDJPY/EURUSD/USDJPY, 5,217 D1 baseline, 554,954,088 full-tick Bid/Ask scans, 0 OOS rows touched); Live-Slot-Release 1-pos/symbol portfolio Track A EXIT_A n=211, Track B EXIT_A n=209, EXIT_B diagnostic n=242/220
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed, 0/2 EXIT_B diagnostic passed; zero OOS touched; Spark audit waived under owner-approved IS-reject fast-close with Master Director 100% independent Python reconciliation).
- **Key Metrics Note**: Spread tax compressed to 0.56-1.17%R (<=2.0%R PASS), but Track A EXIT_A (n=211): s01_base +0.0461 R (WR 24.64%, PF 1.060, CLB_97.5%(t) -0.2780 R, Bonf(2) -0.3251 R, s02_stress +0.0121 R, WF Early +0.2267 / Late -0.1398, best-year-excl -0.0305, pos pairs 1/3 [AUDJPY +0.4171 only], Cochran Q=2.838 I2=29.5%, Mode 1 DD 27.85% / max loss streak 23, Mode 2-A 56,485 JPY / DD 26.42% / minMMR 366.3%, Boot MDD p95 56.0%, 3 weekend gap-through-SL max -1.5789R, swap drag +0.0320R over 5.65d); Track B EXIT_A (n=209): s01_base -0.0825 R (CLB -0.3393, Bonf(2) -0.3767, s02_stress -0.1185, Mode 1 DD 37.91%, Mode 2-A 39,420 JPY / DD 40.45%, swap drag +0.0341R over 6.07d); EXIT_B also 0/2 FAIL (Track A +0.0264R DD 25.67%/30.44%, Track B -0.0988R DD 36.81%/43.02%); reverse refutation Track A +0.0985R (CLB -0.1348) / Track B -0.1189R.
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-MULTIDAY-D1-SINGLE-PAIR-TSMOM-DISPERSION-AND-SWAP-DRAG`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W06_decision.md` (SHA-256: `3057a5c52e2b8e9d7fab42d4d85d51f66f1c0272faa8bb7808d77c1e8a11b02e`) — 2027W06 Director final ruling permanently freezing GSR-FXSWG-001 under owner fast-close
  - `[IS_MEASURED_JSON]` `research/gsr_2027w06/stage2_results_summary_gsr_fxswg_001.json` (SHA-256: `1f865a873ce158a31a3616a12358d8940b7fb4c1cd2603684d1400bdb715fb12`) — Measured Stage 2 IS 2015-2021 full-tick Bid/Ask evaluation summary JSON
  - `[FROZEN_SPEC]` `research/gsr_2027w06/GSR-2027W06_Stage2_FXSWG001_Report.md` (SHA-256: `b9e21f594428c442c862224cf18e36bd817f97169405c15d176b0a7c450d6a32`) — Stage 2 IS full-tick Bid/Ask audit report documenting M=2 0/2 rejection and diagnostics
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W06_Stage3_to_W07_Stage1_Handover.md` (SHA-256: `74c5bd3d3c761e3e0e8ce48f4154ec2021f4cd06c19653fa08e577c8d5a73cb5`) — W06 to W07 Frontier B final price-only FX handover and W08 graduation pivot gate

### `GSR-FXCS-001` (GSR-2027W07 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only (3-pair strict intersection 1,816 common D1 / 1,744 baseline, 554,954,088 full-tick Bid/Ask scans, 4,695 trade outcome rows, 0 OOS rows touched); 1-Spread Live-Slot-Release Track A EXIT_A n=284, Track B EXIT_A n=311, EXIT_B diagnostic n=442/396
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [0/4 each], 0/2 EXIT_B diagnostic passed, gross Mid negative across all 4 series; zero OOS touched; Spark audit waived under owner-approved IS-reject fast-close with Master Director 100% independent Python reconciliation; Price-Only 3-Pair FX formally graduated after 22 cases / 11 failures across all 5 price-only domains).
- **Key Metrics Note**: Stage 1 proved 53.21% JPY variance cancellation (SYN_AUDUSD VRR=0.4679) and 43.81% USD variance cancellation (SYN_EURJPY VRR=0.5619) with 2-leg spread tax 1.22-1.26%R <= 3.0%R, but Stage 2 failed 0/2 official M=2: Track A EXIT_A (n=284): gross Mid -0.0612R, s01_noswap -0.0831R, s01_base -0.1012R (WR 34.5%, PF 0.843, CLB -0.2622, Bonf(2) -0.2856, s02_stress -0.1224R, WF -0.1078/-0.0927, pos spreads 0/2, Cochran Q=0.684 I2=0.0%, Mode 1 DD 37.28%, Mode 2-A -23,923 JPY / DD 51.45% / minMMR 258.6%, tilt corr r=0.9807, max single loss -3.4134R); Track B EXIT_A (n=311): gross Mid -0.0256R, s01_noswap -0.0469R, s01_base -0.0648R (WR 35.7%, PF 0.896, CLB -0.2145, Bonf(2) -0.2361, s02_stress -0.0858R, WF -0.1425/+0.0448, pos spreads 0/2, Cochran Q=0.649 I2=0.0%, Mode 1 DD 35.90%, Mode 2-A -12,826 JPY / DD 57.51% / minMMR 221.7%, tilt corr r=0.9795, max single loss -1.8947R); EXIT_B also 0/2 FAIL (Track A -0.0596R, Track B -0.1125R); 0/36 positive-CLB 9-cells; reverse refutation Track A +0.0148R / Track B -0.0656R.
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-PRICE-ONLY-FX-CROSS-SECTIONAL-ZERO-ALPHA`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W07_decision.md` (SHA-256: `d96ce87a3a42b399b3a78c922535ad86441acc8496fb7797ce3e56fc74d89cde`) — 2027W07 Director final ruling permanently freezing GSR-FXCS-001 and formally graduating price-only 3-pair FX
  - `[IS_MEASURED_JSON]` `research/gsr_2027w07/stage2_results_summary_gsr_fxcs_001.json` (SHA-256: `9529784f121db6754737c956f8c710629221f43ac7625fb43ca31a4ff1b5e028`) — Measured Stage 2 IS 2015-2021 2-leg synchronized full-tick Bid/Ask evaluation summary JSON
  - `[FROZEN_SPEC]` `research/gsr_2027w07/GSR-2027W07_Stage2_FXCS001_Report.md` (SHA-256: `d92b94ac58b76721bacf400e18314ff8f3c7c6067fb3f193c3f994022cb97c33`) — Stage 2 IS full-tick 2-leg audit report documenting M=2 0/2 rejection, tilt reconciliation, and W08 graduation gate
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W07_Stage3_to_W08_Stage1_Handover.md` (SHA-256: `9a5f8c22d2ef732321d96572768f6aa8c6f28934b9dba06f93736f58b4d784cb`) — W07 to W08 Phase 2 FRED Macro/Carry handover and exhaustive Phase 2 -> Phase 3 sequential roadmap

### `GSR-FXCARRY-001` (GSR-2027W08 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only for BOTH 3-pair price tick dataset (554,954,088 ticks, 10,671 outcome rows, 0 missing entries) and 6 primary daily external macro series (5,566 post-2021 macro rows discarded; zero OOS touch); 1-pos/symbol live-slot release Track A EXIT_A n=543, Track B EXIT_A n=131, EXIT_B n=692/153
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 1/4, Track B 2/4]; EXIT_B also 0/2 FAIL; 2-pair JPY carry and A+B combined FAIL; zero OOS opened; Spark audit waived by Owner Option A fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 12 series and 10,671 outcome rows; Major 3-Pair FX Exploration formally graduated after 23 strategies / 12 failures, pivoting to Phase 3 Step 3-A Gold XAUUSD).
- **Key Metrics Note**: Track A (3-pair 10d positive-carry, n=543, 1/4 PASS): spot s01_noswap -0.0155R + swap(50bp) +0.0414R (8.01d, +3.05p) = s01_base_50bp +0.0260R (WR 34.8%, PF 1.042, CLB -0.1075, Bonf2 -0.1267, s02_100bp +0.0098R, WF Early -0.0017 / Late +0.0874, 2/3 pairs [AUDJPY -0.0888, USDJPY +0.0191, EURUSD +0.1223], Mode 1 DD 32.72%, Mode 2-A +9,382 JPY / DD 55.92% / minMMR 226.6%, 0/9 pos CLB cells, Reverse Track A n=559 s01_base_50bp +0.0241R [spot +0.0964R, swap -0.0724R]). Track B (2-pair JPY 5d risk-off unwind hedge, n=131, 2/4 PASS): spot +0.0453R + swap -0.0283R = s01_base_50bp +0.0170R (WR 38.2%, PF 1.031, CLB -0.3358, Bonf2 -0.3873, s02_100bp +0.0076R, WF Early +0.1708 / Late -0.1254, BYE(2018) -0.0825, Mode 1 DD 17.03%, Mode 2-A +5,613 JPY / DD 21.05% / minMMR 521.9%, 1/9 pos CLB cell [n=4 isolated], Reverse Track B -0.0922R). EXIT_B 0/2 FAIL (TA +0.0205R/CLB -0.0870, TB +0.1217R/CLB -0.2187); 2-pair JPY Carry -0.0377R; Combined A+B +0.0266R/CLB -0.1008/M1 DD 28.33%/M2A DD 48.32%.
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-FX-CARRY-LOW-SN-AND-SPOT-DOMINANCE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W08_decision.md` (SHA-256: `badc2bb844ed90ab1093686dd20c5b5d3cfb9b6d03ce08ba74fb16ee16fe4bf3`) — 2027W08 Director final ruling permanently freezing GSR-FXCARRY-001 and formally graduating major 3-pair FX
  - `[IS_MEASURED_JSON]` `research/gsr_2027w08/stage2_results_summary_gsr_fxcarry_001.json` (SHA-256: `f29e0f615b993ff5bda7a61fb395b82aebb1f1b4b5facc2a27c48ee0d72f606c`) — Measured Stage 2 IS 2015-2021 full-tick Bid/Ask and causal yield-diff swap summary JSON
  - `[FROZEN_SPEC]` `research/gsr_2027w08/GSR-2027W08_Stage2_FXCARRY001_Report.md` (SHA-256: `81a991206d416ab101db09b56e9ce0d4102ee5de0f2c5acf01c2d91b0318faf0`) — Stage 2 IS audit report documenting M=2 0/2 rejection, spot-vs-swap decomposition, and reverse symmetry
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W08_Stage3_to_W09_Stage1_Handover.md` (SHA-256: `9797197089fbf0c2b4125ef8e95c432cd15c71a6109c6873303bcc31ed5b4e40`) — W08 to W09 Phase 3 Step 3-A Gold spot XAUUSD handover and major FX graduation record

### `GSR-XAUUSD-001` (GSR-2027W09 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only for independent 14-file XAUUSD Parquet (2,478,151 M1 bars + 299,428,528 ticks; 228,166 CR-02 cross-file dedup; 420/420 bit-exact; oos_price_parse_attempted_count=0), read-only USDJPY IS ticks (159,688,107 ticks for causal exit JPY conversion), and W09 4-series daily IS macro cache (7,538 rows; oos_macro_rows_saved=0; 5,258 simulated outcome rows); 1-pos live-slot release Track A EXIT_A n=80, Track B EXIT_A n=87, EXIT_B n=95/99, Unconditional 10d/5d benchmarks n=270/399, Combined A+B n=148, Reverse SHORT n=107/98
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 2/4, Track B 1/4]; secondary EXIT_B 0/2 FAIL; Combined A+B FAIL; Reverse SHORT strongly negative confirming non-zero-sum Gold directional asymmetry; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 13 series and 5,258 outcome rows; W10 steps up to GSR-XAUUSD-002 H1/H4 macro-aligned Gold strategy plus DIAG-POSTLOSS-RETRY-001 registered in Director backlog).
- **Key Metrics Note**: Track A (10d real-yield drop x trend LONG, n=80, 2/4 PASS): spot s01_nofund +0.3174R + funding(+150bp) -0.0455R (7.55d, -$0.731/oz) = s01_base_150bp +0.2719R (Sharpe_pt 0.133, skew +1.907, CLB -0.1578, Bonf2 -0.2214 [C1 FAIL]; s02_250bp +0.2487R [C2 PASS]; WF Early +0.1886 / Late +0.3435, BYE(2020) +0.2063, 6/7 profitable years [C3 PASS]; Mode 1 +10,875 JPY / DD 6.21% vs Mode 2-A 20x 1oz +35,658 JPY / DD 29.68% > 25% [4.78x amplification] / minMMR 515.9% [C4 FAIL]; excess alpha vs Unconditional 10d LONG [+0.0948R, M2A DD 70.23%] = +0.1771R [Welch t=+0.709, p=0.2400]; Reverse SHORT -0.1399R). Track B (5d safe-haven LONG, n=87, 1/4 PASS): spot +0.0446R + funding -0.0266R = s01_base_150bp +0.0180R (CLB -0.2759, Bonf2 -0.3192, s02_250bp +0.0029R, WF Early -0.0679 / Late +0.1020, BYE(2019) -0.0539, 4/6 active years, Mode 1 DD 11.78%, Mode 2-A 20x -1,732 JPY / DD 45.56% / minMMR 423.4%, trails Unconditional 5d LONG [+0.0407R] by -0.0227R; VIX_ONLY -0.1634R / SP500_ONLY +0.1164R / BOTH -0.0158R; Reverse SHORT -0.1238R). EXIT_B 0/2 FAIL (TA +0.2387R / Bonf4 -0.2223 / M2A DD 27.23%, TB +0.0235R / Bonf4 -0.3200 / M2A DD 47.28%); Combined A+B +0.1097R / CLB -0.1540 / M2A DD 64.93%.
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-XAUUSD-D1-POWER-WALL-AND-1OZ-DISCRETE-DD`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W09_decision.md` (SHA-256: `c9dcdcdf35d842c09a2e2784e8637c6f32ef5af6e839cf19b383c0593914a755`) — 2027W09 Director final ruling permanently freezing GSR-XAUUSD-001 and authorizing W10 H1/H4 step-up
  - `[IS_MEASURED_JSON]` `research/gsr_2027w09/stage2_results_summary_gsr_xauusd_001.json` (SHA-256: `96e044be35dadec022105b4177c9b88769371875a2c03991ba0f40c0792083c6`) — Measured Stage 2 IS 2015-2021 299.4M-tick Bid/Ask and causal US 2Y daily Gold funding summary JSON
  - `[FROZEN_SPEC]` `research/gsr_2027w09/GSR-2027W09_Stage2_XAUUSD001_Report.md` (SHA-256: `b327fa51c257140f2cc4b2a9a7ff4be6f6b6150bfbf1ac6fd7fd736eb339715a`) — Stage 2 IS audit report documenting M=2 0/2 rejection, power wall, 1oz discrete DD amplification, and benchmark comparison
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W09_Stage3_to_W10_Stage1_Handover.md` (SHA-256: `f8440c7f379a93687ac7b695a81b196a6be4eb507ded170f0033c05be01de6af`) — W09 to W10 GSR-XAUUSD-002 H1/H4 step-up and DIAG-POSTLOSS-RETRY-001 backlog registration handover

### `GSR-XAUUSD-002` (GSR-2027W10 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only reusing W09 frozen 14-file XAUUSD archive (2,478,151 M1 bars -> 41,329 H1 / 10,718 H4 valid UTC bars + 299,428,528 ticks), read-only USDJPY IS ticks (159,688,107 ticks for causal exit JPY conversion, 0 fallbacks), and W09 4-series daily IS macro cache (zero external calls, oos_rows_inspected=0). Stage 1 opportunity ledger 1,524 ablation rows (TA 882 / TB 642); Stage 2 full-tick Bid/Ask & causal US 2Y short-horizon funding across 15 series (1,923 simulated trades): official M=2 1-pos LSR Track A EXIT_A n=187, Track B EXIT_A n=111; EXIT_B n=196/121; Unconditional CORE LSR n=627/352; Outside-Macro Complement LSR n=447/246; Combined A+B n=237; Reverse SHORT n=192/112.
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 3/4, Track B 0/4]; secondary EXIT_B 0/2 FAIL; Combined A+B FAIL; Reverse SHORT negative; XAUUSD 2022-2026 OOS remains 100% UNTOUCHED_LOCKED; Spark audit waived by Owner Option A fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 15 series and 1,923 outcome rows; triggers pre-registered W10 Gold Graduation Gate -> Phase 3 Step 3-A Gold Spot XAUUSD exploration FORMALLY GRADUATED; Owner Option A sequence locked: DIAG-POSTLOSS-RETRY-001 next -> W11 Phase 3 Step 3-B Equity Index CFD US500/JP225).
- **Key Metrics Note**: Track A (H1 Asia breakout 24h LONG, n=187, 3/4 FAIL): gross Mid +0.1527R -> spread -0.0500R -> slip -0.0170R -> funding(+150bp, 0.72d, -$0.077/oz) -0.0137R = s01_base_150bp +0.0720R (52.8% of gross Mid consumed by friction; WR 42.8%, PF 1.129, Sharpe_pt 0.0507, skew +1.058, SE 0.0959, CLB -0.1173, Bonf2 -0.1448 [C1 FAIL, requires n>=1,495 for CLB97.5%>0]; s02_250bp +0.0502R [C2 PASS]; WF Early +0.0155 / Late +0.1369, BYE(2020) +0.0359, 4/7 profitable years [C3 PASS]; Mode 1 +6,733 JPY / DD 19.31% & Mode 2-A 20x 1oz +8,969 JPY / DD 24.86% / minMMR 538.9% / DD amplification 1.29x vs W09 4.78x [-73.07% reduction] [C4 PASS]; Macro lift vs OUTSIDE_MACRO complement [-0.0164R, n=447] = +0.0884R [Welch t=+0.736, p=0.2311, non-significant]; 0 weekend crossings / 0 weekend gap exits; 0/9 positive CLB cells). Track B (H4 EMA20 pullback 48h LONG, n=111, 0/4 FAIL): s01_nofund -0.3772R, s01_base_150bp -0.3998R (SE 0.1402, CLB -0.6777, Bonf2 -0.7185, s02_250bp -0.4238R, WF Early -0.4886 / Late -0.3095, BYE(2021) -0.4863, 1/7 profitable years, Mode 1 DD 50.17%, Mode 2-A 20x -28,937 JPY / DD 70.20% / 1.40x amp / minMMR 153.7%; Macro lift vs OUTSIDE_MACRO [-0.1103R] = -0.2895R [Welch t=-1.805, p=0.9639]; 0 weekend gap exits [4 US-holiday Friday fallbacks]; 0/9 positive CLB cells). EXIT_B 0/2 FAIL (TA -0.0200R / Bonf4 -0.2586, TB -0.1910R / Bonf4 -0.4944); Combined A+B -0.0396R (CLB -0.2195, M2A DD 35.71%); Reverse SHORT negative (TA -0.1771R, TB -0.0181R).
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-XAUUSD-H1H4-FRICTION-COMPRESSION-SN-COLLAPSE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W10_decision.md` (SHA-256: `c2cc53f705db1b09c2124b3f517b8d2d66160640ed8a0e204747f49c0807a29c`) — 2027W10 Director final ruling permanently freezing GSR-XAUUSD-002 and formally graduating Gold spot XAUUSD
  - `[IS_MEASURED_JSON]` `research/gsr_2027w10/stage2_results_summary_gsr_xauusd_002.json` (SHA-256: `e287af42eb962d0683622502da84c4b0016e2acec8c46a38ce19a4e4855877d3`) — Measured Stage 2 IS 2015-2021 299.4M-tick H1/H4 Bid/Ask, macro ablation, and short-horizon funding summary JSON
  - `[FROZEN_SPEC]` `research/gsr_2027w10/GSR-2027W10_Stage2_XAUUSD002_Report.md` (SHA-256: `767697a50219de32dfbef2a1807dc1180f23c15c5fddcf228fa17a4f6a6792f2`) — Stage 2 IS audit report documenting M=2 0/2 rejection, 1.29x DD compression vs friction S/N collapse, and macro ablation
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W10_Stage3_to_W11_Stage1_Handover.md` (SHA-256: `7b35df57378365aec3849a946f91758d9274a104546fbb5964856867ef4ea0bb`) — W10 Gold graduation handover to DIAG-POSTLOSS-RETRY-001 and W11 Phase 3 Step 3-B Equity Index CFD (US500/JP225)

### `GSR-EQIDX-001` (GSR-2027W11 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only (2014 warmup for SMA200; oos_rows_saved=0, oos_rows_inspected=0, external_network_calls=0 in Stage 2). Newly constructed IS daily OHLC Parquet (US500 ^GSPC 2,015 rows [1,891/1,891 bit-exact with W08 sp500_close, max_abs_diff=0.0] & JP225 ^N225 1,954 rows, 0 OHLC anomalies) + W08 US2Y/JP2Y/VIX IS cache + frozen USDJPY IS M1 Parquet (0 exit fallbacks). Stage 1 opportunity ledger 3,471 rows (common valid 3,470: US500 1,762 / JP225 1,708; Track A all 287 / nonov 161; Track B nonov 155). Stage 2 conservative daily OHLC SL-first & gap-through-SL audit with zero dividend credit across 12 series (8,252 simulated trades): official M=2 1-pos/index LSR Track A EXIT_A n=191, Track B EXIT_A n=155; EXIT_B n=191/155; Unconditional 5d/4d LONG LSR n=791/945; Combined A+B n=294; Reverse SHORT n=162/155.
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 1/4, Track B 2/4]; secondary EXIT_B 0/2 FAIL; Combined A+B statistically unconfirmed; Reverse SHORT negative; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 12 series and 8,252 trade rows; empirically validated 50k JPY domestic 10x MICRO CFD account viability with DD amp ratio 0.85x-0.88x and minMMR 633.9%-706.1% while proving STANDARD 10x unviable; Owner 2-step sequence locked: DIAG-TECH-SWING-001 [EMA20/80/300 5-track] next -> W12 pivot to alternative markets & external data fusion).
- **Key Metrics Note**: Track A (Close>SMA200 & RSI2<=15 & Down & VIX<35, 5d LONG, n=191, 1/4 FAIL): gross +0.0541R -> friction -0.0266R -> s01_nofund +0.0275R -> funding(+200bp, 4.77d) -0.0199R = s01_base_200bp +0.0076R (WR 52.4%, PF 1.019, CLB -0.1210, Bonf2 -0.1397 [C1 FAIL]; s02_300bp -0.0266R [C2 FAIL]; WF Early +0.0205 / Late -0.0107, BYE(2021) -0.0166R, 4/7 yrs, US500 +0.1015 vs JP225 -0.1023 Cochran Q=2.3033 p=0.1291 I^2=56.6% [C3 FAIL]; vs Uncond 5d LONG [+0.0552R, n=791] excess -0.0476R Welch t=-0.612 p=0.7297; M1 DD 12.69%, M2A MICRO 10x +6,040 JPY / DD 10.81% [0.85x] / minMMR 633.9% [C4 PASS]; M2A STANDARD DD 49.44%; GAP_THROUGH_SL 8; 0/9 positive CLB cells). Track B (Pure-calendar TOM 4d LONG & VIX<30, n=155, 2/4 FAIL): gross +0.1242R -> friction -0.0260R -> s01_nofund +0.0982R -> funding(+200bp, 3.73d) -0.0150R = s01_base_200bp +0.0832R (WR 55.5%, PF 1.242, CLB -0.0894, Bonf2 -0.1146 [C1 FAIL]; s02_300bp +0.0514R, s04_harsh +0.0196R [C2 PASS]; WF Early +0.1318 / Late +0.0041, US500 +0.1323 & JP225 +0.0335 Cochran Q=0.4200 p=0.5169 I^2=0.0%, but BYE(2017) -0.0177R due to +15.21R 2017 concentration and 4/7<5/7 yrs [C3 FAIL]; vs Uncond 4d LONG [+0.0502R, n=945] excess +0.0331R Welch t=+0.409 p=0.3416; M1 DD 8.69%, M2A MICRO 10x +7,675 JPY / DD 7.67% [0.88x] / minMMR 706.1% [C4 PASS]; M2A STANDARD -32,884 JPY / DD 68.31% / 125 skips; GAP_THROUGH_SL 6; 1/9 positive CLB cells). EXIT_B 0/2 FAIL (TA +0.0140R / Bonf4 -0.1508, TB +0.0903R / Bonf4 -0.1312); Combined A+B n=294 +0.0916R (CLB -0.0209, MICRO +21,137 JPY / DD 6.92%); Reverse SHORT negative (TA -0.0081R, TB -0.1095R).
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-EQIDX-SHORT-SWING-CFD-FRICTION-AND-DRIFT-DOMINANCE`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W11_decision.md` (SHA-256: `67453574a500d4c23c49d7d4b8727631cb77c61134047c358e842953ea3c5706`) — 2027W11 Director final ruling permanently freezing GSR-EQIDX-001 while validating 50k domestic 10x MICRO equity CFD compatibility
  - `[IS_MEASURED_JSON]` `research/gsr_2027w11/stage2_results_summary_gsr_eqidx_001.json` (SHA-256: `a7a157e0376ca996a2aafcaa14e1f14473eaac3a1ed80b4fe4216f24a1e69b2d`) — Measured Stage 2 IS 2015-2021 daily OHLC SL-first, gap-through-SL, and causal US2Y/JP2Y funding audit summary JSON across 12 series
  - `[FROZEN_SPEC]` `research/gsr_2027w11/GSR-2027W11_Stage2_EQIDX001_Report.md` (SHA-256: `dcb16baa570f9deafcac943feb812ec75eb4b26095fc6c831f3e940f58d335eb`) — Stage 2 IS evaluation report documenting M=2 0/2 rejection, MICRO vs STANDARD 10x sizing audit, and unconditional long benchmark comparison
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W11_Stage3_to_W12_Stage1_Handover.md` (SHA-256: `f9c8091df713211ed76ce739c176f92ea751c516e6dc43de876b6c3e62c34ae3`) — W11 Stage 3 handover to DIAG-TECH-SWING-001 (EMA20/80/300 5-track) and W12 pivot to alternative markets and external data fusion

### `GSR-EQIDX-002` (GSR-2027W12 / `REJECTED_PERMANENT_FREEZE`)
- **Evaluated Scope**: IS 2015-2021 only (2014 warmup for SMA200; oos_rows_inspected=0, external_network_calls=0). Reused frozen W11 US500 (^GSPC) & JP225 (^N225) IS daily OHLC Parquet + frozen W08 US2Y/JP2Y/VIX IS cache + frozen USDJPY IS M1 Parquet with strict causal VIX lag (>=22h US500 / >=8h JP225 for Close[d] entries). Stage 1 opportunity ledger 3,473 rows (Track A eligible 3,470, official n=2,405 [US500 1,386 / JP225 1,019]; Track B eligible 3,432, fixed non-overlap n=112 [US500 64 / JP225 48]). Stage 2 conservative daily OHLC SL-first & gap-through-SL audit with conservative zero dividend credit across all 16 series (15,939 simulated trades): official M=2 Track A n=2,405 & Track B EXIT_A LSR n=136; Track B EXIT_B LSR n=151; Unconditional Overnight & Intraday n=3,470 each; Weekday n=1,878 vs Weekend/Holiday n=527; 4 VIX/RV20 sensitivity series; Unconditional 20d LONG LSR n=247; Fixed non-overlap Track B n=112; Combined A+B n=2,541; Reverse SHORT n=2,405 / 148.
- **Verdict Summary**: REJECTED / IS_FAIL_PERMANENT_FREEZE (0/2 official M=2 passed [Track A 0/4, Track B 0/4]; secondary EXIT_B 0/4 FAIL; Combined A+B negative; Reverse SHORT deeply negative; US500 & JP225 2022-2026 OOS remain 100% UNTOUCHED_LOCKED; Spark audit waived by Owner fast-close for IS-reject only, backed by Master Director 100% independent Python reconciliation of all 16 series and 15,939 trade rows [HAC max diff 1.75e-11]; triggers pre-registered W12 formal graduation from Phase 3 Step 3-B Equity Index CFD after W11+W12 2-round proof and immediate pivot to Owner Option B: Phase 3 Step 3-C Crypto BTCUSD).
- **Key Metrics Note**: Track A (1-night Overnight Close[d]->Open[d+1] LONG, Close>SMA200 & VIX<25, n=2,405, 0/4 FAIL): gross s00 +0.0296R (CLB +0.0066 > 0) -> friction -0.0440R (149% of gross) -> s01_nofund -0.0144R -> funding(+200bp) -0.0130R = s01_base_200bp -0.0274R (WR 48.2%, PF 0.86, CLB -0.0505, Bonf2 -0.0538, Bonf4 -0.0568 [C1 FAIL]; s02_300bp -0.0528R, s03_0bp -0.0177R, s04_harsh -0.0783R [C2 FAIL]; WF -0.035 / -0.014, BYE(2020) -0.029, 0/7 yrs, US500 -0.0177 / JP225 -0.0406 Cochran Q=1.08 I^2=7.6% [C3 FAIL]; weekday n=1,878 -0.0208R vs weekend/holiday n=527 -0.0510R; M1 -32,958 JPY / DD 67.64%, M2A MICRO 10x -13,628 JPY / DD 28.76% / minMMR 435.0% / MaxLS 16 / Boot P(>0) 0.9% [C4 FAIL]). Unconditional Overnight (n=3,470) gross +0.0387R (CLB +0.0175 > 0) -> nofund -0.0041R -> s01_base -0.0157R (CLB -0.0370, M2A -8,307 JPY) vs Unconditional Intraday (n=3,470) gross +0.0101R (CLB -0.0200) -> s01_base -0.0327R (CLB -0.0628, M2A -27,938 JPY); Track A vs Uncond OVN excess -0.0117R (Welch p=0.8003). Track B (20d Low-Turnover Trend & Low-Vol LONG, Close>SMA200 & ret20>0 & rv20<20% & VIX<22, LSR n=136, 0/4 FAIL): gross +0.0567R -> friction -0.0178R -> s01_nofund +0.0388R -> funding(+200bp, 28 cal days) -0.0665R = s01_base_200bp -0.0277R (WR 46.3%, PF 0.95, CLB -0.2658, Bonf2 -0.3006 [C1 FAIL]; s02_300bp -0.0611R, s03_0bp +0.0222R, s04_harsh -0.0944R [C2 FAIL]; WF -0.078 / +0.068, BYE(2017) -0.137, 3/7 yrs, US500 +0.053 / JP225 -0.127 Q=0.53 I^2=0.0% [C3 FAIL]; vs Uncond 20d LONG [n=247, +0.1112R, M2A +22,317 JPY] excess -0.1389R Welch t=-0.995 p=0.8397; M1 -1,881 JPY / DD 14.73%, M2A MICRO 10x -1,539 JPY / DD 16.81% / minMMR 600.3% / Boot P(>0) 39.6% [C4 FAIL]). EXIT_B LSR (n=151, 0/4) -0.0311R (Bonf4 -0.2846, M2A -3,122 JPY / DD 18.01%); Fixed non-overlap Track B (n=112) -0.0075R (M2A +1 JPY); Combined A+B (n=2,541) -0.0274R (CLB -0.0542, M2A -15,167 JPY / DD 39.20% / minMMR 210.8%); Reverse SHORT deeply negative (TA -0.0799R / M2A -43,070 JPY; TB -0.1294R / M2A -10,472 JPY).
- **Spark Independent Audit**: `WAIVED_BY_OWNER_FAST_CLOSE_IS_REJECT_ONLY` -> `WAIVED_OWNER_FAST_CLOSE_DIRECTOR_RECONCILED`
- **Linked Failure IDs**: `FAIL-EQIDX-OVERNIGHT-FRICTION-AND-20D-FUNDING-PINCER`
- **Verified Primary Evidence Refs**:
  - `[DIRECTOR_RULING]` `00_Project_Control/GSR-2027W12_decision.md` (SHA-256: `55133411e4aa5cec99f6688745af1a46595da4f2dc97c9fd65a56012f6cbfa7e`) — 2027W12 Director final ruling permanently freezing GSR-EQIDX-002 and formally graduating Phase 3 Step 3-B Equity Index CFD
  - `[IS_MEASURED_JSON]` `research/gsr_2027w12/stage2_results_summary_gsr_eqidx_002.json` (SHA-256: `e52a612df953d957830871cda71d6e5dc7fb3d1eadcb32f6e95bddc2c0949d34`) — Measured Stage 2 IS 2015-2021 overnight and 20d low-turnover trend audit summary JSON across all 16 series
  - `[FROZEN_SPEC]` `research/gsr_2027w12/GSR-2027W12_Stage2_EQIDX002_Report.md` (SHA-256: `a5e3661b100c9457867b5dc49785e648e683ffdd671befd3afaddd9555d8f889`) — Stage 2 IS evaluation report documenting M=2 0/2 rejection, overnight vs intraday separation, and Equity Index CFD graduation trigger
  - `[HANDOVER_CONTRACT]` `00_Project_Control/GSR-2027W12_Stage3_to_W13_Stage1_Handover.md` (SHA-256: `2c73b488754c2b9eb98624e4290c0969cdde48724a1323b1d4c95de842d151c7`) — W12 Stage 3 handover formally graduating Equity Index CFD and pivoting W13 to Owner Option B: Phase 3 Step 3-C Crypto BTCUSD

## 3. Superseded Historical Case Cards (Append-Only Lineage)

- `GSR-TKYFIX-001` (`GSR-2026W47` / `SUPERSEDED`): HOLD in W47 and superseded by GSR-TKYFIX-002 to remove OR-condition WEAK_SUB contamination (TRAP-06) and 64-cell over-partitioning (TRAP-07).
- `GSR-LDNFIX-001` (`GSR-2026W49` / `SUPERSEDED`): HOLD in W49 and superseded by filterless baseline GSR-LDNFIX-002 because wick filter caused negative ablation on both pairs.
- `GSR-FXREG-001-AUDJPY` (`GSR-2027W04` / `CONDITIONAL_PASS_CANDIDATE`): CONDITIONAL_PASS_CANDIDATE under Owner Policy A; authorized for STRICT M=1 One-Shot OOS (2022-2026) in NEXT week GSR-2027W05 ONLY.
