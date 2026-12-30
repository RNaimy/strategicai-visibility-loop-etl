# AI search evidence | Version 1.0

Use four separate views of a business question. Organic clicks indicate Google Search activity. Page diagnostics describe inspected characteristics. The observatory records visible answers from a sample. GA4 referrals describe sessions with a recorded source. None of these measurements proves that a change in one caused a change in another.

## Relationship to SAL research

Richard Naimy's [Agent Readiness Index](https://www.strategicaileader.com/agent-ready-website/) requires documented tests for readability, executability and reliability. The workbench has no end-to-end execution evidence. It assigns no ARI dimension scores or aggregate. Security review remains separate.

The [AI Citation Audit](https://www.strategicaileader.com/ai-citation-audit/) distinguishes visible citations from accuracy, competitive positioning and source quality. Keep the complete answer and associated claim evidence with your audit records. Use the evidence reference to locate them. A count cannot grade claim support. The workbench leaves the Citation Quality Score and Action Priority Score for documented human evaluation. Decision points order SEO actions only. The AI investigations have no automatic rank.

## Reproduce the fictional example

The application opens on a 28-day organic dashboard. Open **AI search** and select **Guide**. The fictional project uses invented sites, scenarios and counts. Platform labels identify simulated test conditions. No one queried the platforms to generate this dataset.

1. Review **Observatory** for June 1 through 28, 2026. Eleven of 25 completed answers cite their normalized target URL. Nine show no visible citation. The other five reference a different source without citing the target. The prior sample has 13 target hits in 25 answers. The change is minus eight percentage points.
2. Select **Discoverability** and inspect the backpacking checklist. Four completed tests targeted it. None cited it. A fictional reviewer flagged a problem extracting the information. These observations cannot establish the cause. The camp kitchen target has only planned tests and remains untested.
3. In **Referrals**, inspect 777 qualifying sessions, 440 engaged sessions, 25 key events and USD 1,050 of recorded revenue. Six hosts qualify. Direct, unknown and other sources remain visible. Change the host list to chatgpt.com alone to examine the 167 recorded sessions from that source. Reload to restore defaults after exporting any work.
4. In **Opportunities**, compare the checklist's 567 organic clicks with its four uncited tests. The hiking boots page has a different pattern, with visible citations but CTR below 3%. Download the investigations with the period labels and limitations.
5. In **Evidence**, inspect an answer reference or export a table. Start blank for a separate AI-only study. To combine all six files, begin with the three SEO files in **Import studio**, then add the three AI tables. Starting a new SEO analysis clears the earlier AI workspace. Export before doing so.

## File contract

Use UTF-8 comma-separated CSVs. Preserve all template columns, even for unavailable fields. The importer trims fields, matches headers ignoring case and accepts reordered headers. It rejects invalid records with a record number before replacing the table. Each AI table supports up to 5,000 rows and 2 MB per import, up to 4,000 characters per field and 24 non-overlapping windows. Large text and many unique sources can still slow rendering. The application keeps data in the current tab. Reloading or cancelling processing clears it. No external collection, model request, scoring service or saved account is involved.

Use inclusive ISO date windows. Keep one intended target per observation. Use absolute HTTP or HTTPS URLs in independent mode. A joined SEO project can use its configured origin for root-relative paths. URL identity follows the shared normalization policy. Exact URL means the normalized target, including functional query parameters. Preserve original files and raw evidence for audit. This application never follows the supplied citation or evidence references.

### observations.csv

- **start, end** identify the sample window. **platform** accepts each named provider or a custom label. **model** records the model or stays empty if unknown. **prompt, intent, target, conditions** identify the exact question, category, intended URL and test environment. Include location, language, mode, device and session state. Keep prompts stable between periods. Avoid sampling only favorable questions.
- **timestamp** uses an ISO instant with a timezone, such as 2026-06-10T12:30:00Z. The tool checks the UTC calendar date against the sample. Use a different time for an independent repeat.
- **status** accepts completed, failed, incomplete, unavailable or untested. An untested row has no timestamp. Other attempts need one. For non-completed rows leave brand, citations, competitors and claim blank. A completed answer without a visible citation remains a valid response. Use incomplete when the source list could not be checked.
- **brand** accepts yes, no or unknown for completed responses. **citations** lists up to 50 visible URLs separated by the pipe character. Blank on a completed answer means the reviewer saw no visible citations. **competitors** marks a subset of those URLs on hosts different from the target host. Leave blank only after checking for competing citations. Assignments reflect reviewer judgment. Multiple subdomains need deliberate review.
- **evidence** is required for a completed response. Use a private record ID, an authorized reference or response text. **claim** can hold an excerpt or claim annotation. The tool checks presence and structure, not truth or source accuracy.
- The attempt key uses platform, model, prompt, conditions and UTC instant. Untested plans use the window in place of the instant. Exact normalized duplicates collapse. Conflicting duplicates block the import. Replace an untested plan with its actual attempt in the CSV when completing a plan. Manual saves append separate records.
- Avoid sensitive prompts and private evidence links. Downloads include full normalized URLs and text. Spreadsheet formula protection can prefix unsafe text cells with an apostrophe. Keep an authoritative original for exact-text matching.

### diagnostics.csv

Use **url, entity, organization, extractability, references, freshness, topical_context, evidence**. Provide one row per normalized URL and a reference to the inspected source. Assign pass or issue only after inspection. A blank means missing. Use unsupported when the inspected material cannot answer the question. No checklist item counts as evidence of retrieval.

| Review | Evidence to inspect |
|---|---|
| Entity | The page identifies the entity and distinguishes it from similarly named alternatives. |
| Organization | Headings and content order represent the main user questions. |
| Extractability | The inspected text presents a precise answer with context and units. |
| References | Important factual claims have relevant, traceable sources. |
| Freshness | The reviewer verified time-sensitive claims against dated records. |
| Topical context | Relevant pages link to this subject using accurate descriptive context. |

Record what passed or failed, when and why in the evidence file. The crawl separately supplies HTTP response, reported indexability, reported schema state and inlink count. HTTP 200 cannot certify access for any particular AI crawler. Missing schema evidence never becomes a markup failure.

### referrals.csv

Prepare GA4 session-source exports at **start, end, scope, source, medium, landing** grain. Declare one scope per window with the property, filters, dimensions, event definitions and timezone. Use disjoint session rows. Exact duplicate rows collapse. Conflicting duplicate keys fail. **sessions** is required. Optional **engaged_sessions, key_events, revenue, currency** retain missing values. Use one uppercase three-letter currency throughout a window with revenue. No conversion between currencies occurs.

Classify exact lowercased hostnames only with the referral medium. Default candidates include chatgpt.com, chat.openai.com, perplexity.ai, www.perplexity.ai, gemini.google.com, copilot.microsoft.com, claude.ai and grok.com. Editing rules recomputes both periods. Record rule changes separately because CSVs store the source data, not custom rules. Do not use google.com or broad search hosts to infer AI Overviews or AI Mode. Direct and unknown results have separate labels. Other sources include unclassified hosts or non-referral media. This cannot recover suppressed referrers, distinguish all product surfaces on a host or estimate total AI influence.

## Calculations and comparison policy

| Measure | Numerator | Denominator |
|---|---|---|
| Exact target rate | Completed responses containing the normalized target | Completed responses |
| Target host rate | Completed responses citing any path on the target hostname | Completed responses |
| Brand mention rate | Completed responses with brand yes | Completed responses with brand yes or no |
| Prompt coverage | Distinct prompt texts with a completed answer | Distinct prompt texts in all statuses |
| Competitor representation | Completed responses citing a marked competitor | Completed responses |
| Platform frequency | Exact target hits within the platform | Completed responses within the platform |
| URL or competitor host frequency | Responses containing that URL or marked host at least once | Completed responses |
| Referral engagement | Sum of engaged sessions | Sum of positive and zero reported sessions, requiring positive total |

Empty denominators yield unavailable rates. A response can cite several URLs, so their percentages need not sum to 100. Count each distinct URL once per response and each marked host once per response. Rows with known brand answers form their own comparison group. A completed answer citing another URL can still be an exact-target miss. For a page, an observed citation anywhere in the sample takes precedence over the no-citation label. Targeted tests and incidental references remain distinct.

Compare the selected window to the immediately preceding imported window only. Require equal durations and non-overlap. For citations, match the multiset of completed platform, known model, prompt, intent, conditions and target combinations including repetitions. For brand change match the known subset too. Report the difference of rates in percentage points. Manual labels cannot verify hidden personalization or platform changes. For referrals require identical scope and currency and observed qualifying rows in both windows. Show the two measured totals side by side. Missing optional values suppress that aggregate. A missing source is never inserted as zero.

## Investigation rules

- Require aligned GSC and observation windows, a matched URL, derived CTR and no conflicting GSC, crawl identity, reported CTR or canonical evidence for cross-channel findings. At least 100 clicks with one or more completed target tests and no observed reference prompts a source review. A cited URL with at least 1,000 impressions and CTR below 3% prompts a query and snippet review.
- An explicit reviewer issue prompts the corresponding content or entity check. Missing fields and unsupported criteria trigger no such conclusion.
- An intent with incomplete distinct prompt coverage prompts further testing. A landing page with at least 100 classified referral sessions and either zero recorded key events or engagement below 50% prompts verification of event tracking and landing experience.

These are transparent investigation thresholds for this workbench. They do not define an additional SAL performance index. Repeat tests after changes and keep a separate exploratory question set. Claim-level inaccuracies require direct human review regardless of frequency.
