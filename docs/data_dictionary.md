# Calculation specification | Visibility schema 1.1

This document governs both engines. The machine contract in `contracts/visibility-1.1.json` defines field names, aliases, output order, defaults and test tolerances. Change this specification, versioned contract and expected examples together before changing either engine. Preserve prior versions for incompatible changes.

## Python output

The merged CSV has one row per normalized key in the union of three sources. The reconciliation CSV contains one record per post-header data row. Join on url and run_id. source and record identify the source and 1-based data record, not a physical line. The manifest names original headers, chosen columns, configuration, run identifiers, counts and schema version. Match it to the CSV metadata. Keep original files for dimension values and rejected rows. The tool does not retain arbitrary extra columns.

## Page identity

Accept absolute HTTP(S) URLs and root-relative or protocol-relative references with a configured origin. Lowercase host, normalize an empty path to /, drop ordinary fragments and optionally remove UTM parameters. Preserve www, scheme, case-sensitive paths, ports, functional query bytes and order by default. Hash routes, missing hosts and malformed URLs require review. Canonical is a hint. A different or unresolved canonical blocks scoring. A conflicting crawl blocks page identity. Neither rewrites the join.

Membership and each source's present, rows and conflict fields distinguish absent sources from zero activity. Repeated crawl keys and within-source normalization collisions are held, with row references. Repeated analytics keys require a disjointness declaration. Exact duplicate input records stay held even with that declaration. Accepted and aggregated rows feed metrics. Held and rejected rows remain in reconciliation. Review membership, raw_url, reason and canonical_state for losses or false matches.

## Metrics

Headers match ignoring punctuation and case using the explicit aliases in visibility/adapters.py. Ambiguous aliases fail. A URL and at least one recognized field are mandatory. No fuzzy value guesses. Blank cells represent missing values. Omitted columns are unavailable. Invalid includes malformed numeric values, nonfinite values, invalid ranges or impossible ratios. Zero is observed. source_absent and conflict indicate no usable source evidence. Derived ratios require complete paired counts. Partial position has limited evidence and cannot drive scoring.

- Crawl captures status_code, title, meta_description, h1, inlinks, click_depth, word_count, canonical and indexability. schema_status accepts present, absent, invalid, not_evaluated and source_unavailable. A nonempty schema_types value indicates reported presence. Blank evidence is not_evaluated, conflicting absence and types require review, missing columns give source_unavailable. Only explicit absence enters gaps. Invalid requires a reported status. No HTML test runs.
- GSC sums complete clicks and impressions for declared disjoint partitions. ctr = clicks / positive impressions. Reject a ratio if any clicks exceed impressions. reported_ctr preserves a single supplied value. Computed counts take precedence. A malformed reported CTR or a discrepancy exceeding 0.01 percentage point sets ctr_conflict and blocks scoring. click_share uses the full accepted GSC click total when count coverage is complete and the denominator positive. position = sum(position × impressions) / position_weight using the same valid positive weights and positions ≥ 1. Zero and missing weights contribute nothing. Keep the valid weighted result but suppress opportunities for incomplete position evidence.
- GA4 supports page location, path, landing page and query-string variants. ga4_dimension records the original label. Page and landing metrics have different scopes. Do not sum page sessions into a site total. Preserve generic users, active_users and total_users separately. Never sum distinct counts. sessions and engaged_sessions sum only across declared partitions. engagement_rate divides engaged by positive sessions, provided each pair is possible. reported_engagement_rate is a separate single-row value. Both CTR and engagement have percentage display columns.
- Generic avg_engagement_time stays at source grain. Only explicit engagement_per_session and avg_session_duration use session-weighted seconds when all required values exist. key_events, legacy conversions and revenue remain separate. Keep the reported definitions. Only aggregate compatible disjoint records and require currency for revenue rollup. No event deduplication, currency conversion or cross-period inference. gsc_period, ga4_period and period_alignment describe declared windows. Compare only compatible filters and windows.
- Missing, malformed or ambiguous values never supply a zero denominator. Check each metric_state. A supplied rate does not substitute for counts.

## Scenario and priority

Each inclusive integer range expands to anchors. Interpolate linearly between adjacent anchors at the original unrounded position. The curve must start at 1 with no gaps or overlaps. The example uses 1 through 50, evaluates 1 through 20 and requires five impressions. No median fallback. The curve is an illustrative assumption without independent calibration.

For eligible pages, estimated_incremental_clicks = max(0, impressions × (expected_ctr − margin) − clicks), rounded to nine decimal places for stability. missed_clicks is the same unweighted scenario for migration. priority_score = estimate × business_relevance. Rank positive scores descending with URL as the tie-breaker. The default relevance is 1. Confidence identifies insufficient evidence or dependence on assumptions. It is not a statistical probability. score_reason explains exclusions. An unavailable estimate remains blank. The same calculated values feed every report. No additive composite SEO or AI performance score is implied.

## Browser views and export rules

For each source, coverage counts distinct present keys without a source conflict over all normalized keys. Matched requires that condition for all three. Count held and rejected records separately. Matching does not establish metric completeness. Sum each displayed additive metric over pages with a value. Show unavailable when no values exist. Overview CTR uses total clicks divided by total impressions on pages with derived CTR. A reported rate alone never enters the denominator. Demo comparisons use the immediately preceding equal-length period. Imported aggregates have no daily trend.

The action file uses decision version 1.0. One page may have multiple actions. Only CTR actions carry modeled clicks and CLI click points. Each action has separate decision points. Technical counts deduplicate pages. Apply these deterministic review rules independently.

| Review | Trigger |
|---|---|
| CTR | Positive CLI click priority. Label high reach at 1,000 impressions or more. |
| Content | Observed position 4 through 10, at least 1,000 impressions, derived CTR below 3% and no reported conflict |
| Indexability | Status at least 300 or explicit non-indexable |
| Structured data | Explicit absent or invalid |
| Search intent | Observed position above 10 through 20 and at least 1,000 impressions |
| Internal links | Fewer than four observed inlinks and at least 1,000 impressions on an explicitly indexable HTTP 200 page with no different or unresolved canonical |
| Outcomes | At least 100 sessions and confirmed event density below target or confirmed engagement below 50%. Each rule fires independently. |
| Evidence | Missing or disputed source, different or unresolved canonical, CTR conflict, invalid field state, incomplete position, missing clicks or impressions, missing GA4 sessions or events, unconfirmed scope or conflicting engagement rate |

Browser CSVs include schema_version and demo. Validation extends the record fields with quality and missing_columns for core checks. Actions include evidence, next step, measure, limitation and periods. The browser omits the CLI manifest and run ID. Keep each export set together. Redaction can collapse distinct query variants in exported labels. Do not use redacted labels as unique keys.

## Parity policy

Compare ordered page and reconciliation rows before presentation, redaction and run metadata. Require exact nulls, strings, booleans and expected integers. Other numbers must satisfy `abs(actual - expected) <= 1e-8 + 1e-12 * abs(expected)`. For example, 100 impressions at position 2.8 with one click, the fixture curve and buffer yield 14.8 modeled clicks. Relevance 2 yields 29.6 priority points. The fixture asserts both results in each engine. Review rank changes separately even within rounding tolerance.

## Browser decision extension 1.0

Apply the rules below to the browser only. Keep 1.1 CLI outputs stable. The common fields continue to use schema 1.1. Browser page exports append channel, dimension, scope_verified, rate_conflict, event_density and valid_engagement. The action export uses decision_version 1.0, priority_rank for action order, points for decision points and click_priority_score for the CLI measure. GA4 outcome columns in the action file apply only to Outcomes. Use the visibility file for all source values.

### Business definitions

- Record the channel declaration and URL dimension. Recognize landing and page path or location headers. Reject a contradictory declaration. For ambiguous headers, require explicit dimension selection for rates. Changing an import invalidates confirmation. The user confirms filters, metric definitions and currency consistency. The workbench cannot independently reconstruct the properties or segments behind an export.
- Treat GSC as organic search and GA4 as its own channel scope. Permit descriptive side-by-side comparison only for confirmed definitions and identical known date windows. Otherwise retain independent evidence and period labels. Never divide GA4 outcomes by GSC clicks. Independent source actions can appear together in a work queue.
- Event density equals 100 times key events divided by positive sessions on rows with both counts. It can exceed 100. Legacy conversions never substitute. Use 3 per 100 as a configurable teaching threshold. Count eligible pages with at least 100 sessions and a valid density. The other pages remain outside the target comparison.
- Engagement requires a valid counts-based rate. Suppress the business rate when a reported rate is invalid or differs by more than 0.01 percentage point, allowing numerical tolerance. Preserve both source fields. Exclude unconfirmed rates. Page sessions can overlap. Only confirmed landing pages contribute to business totals. Use separate matched denominators for each aggregate rate. Sum observed revenue including refunds only with declared currency. No exchange rate or projected revenue applies.
- The overview GA4 tile sums available source rows, including unconfirmed rows, for inspection. It can include repeated page sessions. Use Business for qualified landing totals. The demo uses fictional all-channel landing data. The three follow-up examples are independent teaching exercises.

### Action points

Start at 10 for a triggered rule. Apply the following formula and round the result to six decimals. Sort descending, then by larger modeled clicks, then ascending normalized URL and rule order. No cross-page performance grade is implied.

```text
traffic    = min(60, modeled clicks on CTR actions, otherwise use 0) × traffic weight
technical  = 10 × severity level × severity weight
evidence   = 1 − (1 − available fraction) × evidence weight / 2
freshness  = 1 − min(age in days / 180, 1) × freshness weight / 4
cost       = 1 + effort level × effort weight / 2
points     = (10 + traffic + technical) × page relevance × evidence × freshness / cost
```

Weights range from 0 through 2 and default to 1. Relevance defaults to 1 and ranges from 0.01 to 100. Effort is a page-level assumption from 1 through 3. Unset effort applies no penalty. Technical severity uses 1 for markup review, 2 for indexability or redirects and 3 for HTTP errors on indexability findings. Other rules use 0. The cap limits domination by traffic volume. Weights and thresholds reflect planning choices without empirical calibration.

For available fraction count non-null clicks, impressions and position for search, content and links. Use status and indexability for technical work, sessions, event density and valid engagement for outcomes, and clicks, impressions, status and sessions for evidence review. Completeness measures field availability. It does not certify validity of the whole dataset.

Age uses the supplied review date minus the end of the relevant GSC or GA4 period in UTC days. Reject earlier review dates. No known age means no discount. Technical and evidence actions have no single dated baseline. The demo uses June 30, 2026. For example, a level 3 technical action with full evidence, relevance 2 and medium effort earns (10 + 30) × 2 / 2 = 40 points. It receives no click estimate.

## Browser AI search extension

[AI search evidence version 1.0](geo-methodology.md) specifies the separate observation, diagnostic and referral tables and their formulas. Preserve the 1.1 page contract and 1.0 SEO decision rules. AI evidence does not affect estimated clicks, decision points or the Python CLI.

## V2.0.0 display conventions

The overview uses the sum of available key events first, then legacy conversions when no key event values exist. With neither available it shows sessions only for confirmed landing-page scope. For page or unknown scope it withholds that total. Inspect individual rows and the channel label. Revenue needs a declared currency for the business rollup. Engagement excludes rows with invalid, missing or conflicting paired rates. Event density uses only pages with known events and positive sessions. Its unit is events per 100 sessions. It can exceed 100.

Overview arrows report relative change as 100 × (current / prior − 1), with direction supplied by the arrow. The demo has positive comparison bases. AI sample changes use differences in percentage points instead. The 7, 14 and 28 day selectors change the fictional SEO periods. The observation and referral selectors have independent windows. Business status bars partition all distinct pages. The below-target count uses eligible pages only. Rounding applies after aggregation. The worked examples in Priorities are independent illustrations.
