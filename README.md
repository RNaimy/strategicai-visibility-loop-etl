# SAL Search Visibility Workbench

**V2.0.0 · Desktop-first · Local processing**

[Download the workbench ZIP](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Workbench-v2.0.0.zip) · [Standalone HTML](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Search-Visibility-Workbench-v2.0.0.html) · [Samples and templates](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Samples-v2.0.0.zip) · [Checksums](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SHA256SUMS.txt) · [Release notes](https://github.com/RNaimy/strategicai-visibility-loop-etl/releases/tag/v2.0.0)

SAL Search Visibility Workbench is a free, open-source, local-first search intelligence workbench for SEO, generative engine optimization (GEO), AI search visibility and digital growth strategy.

It brings together Screaming Frog crawl data, Google Search Console performance, Google Analytics 4 (GA4) outcomes and AI citation observations. SEO professionals, digital marketers, growth leaders and executives can use that evidence to decide which pages to improve, prioritize actions and choose how to measure results.

The Workbench uses TypeScript and browser-native processing to keep imported data on your device. The standalone HTML requires **no installation, account, paid subscription or AI API credentials**. The original [Python ETL pipeline](docs/quickstart.md) remains available for programmatic workflows.

## Core capabilities

- Combine data from multiple sources, normalize URLs, validate fields and reconcile unmatched records.
- Diagnose technical SEO issues and identify organic search opportunities.
- Assess AI discoverability and content readiness using crawl data and documented page reviews.
- Analyze citations, brand mentions and competitor references in sampled AI answers.
- Measure recorded AI referral traffic, engagement, key events and revenue when available.
- Prioritize opportunities with explainable scoring that keeps estimated clicks separate from decision points.
- Compare historical AI observations and referral outcomes across compatible reporting periods.
- Export executive reports, validation results, page-level data and prioritized growth plans.

## Practical use cases

| Question | Workflow |
| --- | --- |
| Which pages have the greatest organic search opportunity? | Combine Google Search Console and Screaming Frog data; investigate CTR gaps, ranking opportunities and technical SEO evidence. |
| How do I measure AI search visibility and generative engine optimization (GEO)? | Record or import sampled AI answers, track citations and brand mentions, inspect prompt coverage and compare observations. |
| How do I analyze AI referral traffic in GA4? | Import GA4 exports, classify recorded referral sources and review available engagement, key events and revenue. |
| How do I combine SEO and business intelligence without sending data to an external service? | Use the browser-based local workflow to reconcile URLs and validate imported records; export a prioritized action plan. |
| How do I automate SEO data integration with Python? | Use the original [Python ETL pipeline](docs/quickstart.md) to process local crawl, Search Console and GA4 files. |

Start with the [five-minute fictional example](docs/walkthrough.md) to see the evidence behind recommendations. The tool measures supplied observations; it does not perform live AI citation monitoring or guarantee search rankings.

Discover the [Strategic AI Leader free tools portfolio](https://www.strategicaileader.com/tools/).

## Get started

Extract the ZIP or save the standalone link as an HTML file and open it directly in a desktop browser. Start with the built-in demo. No recurring subscription is required. If local scripts are blocked, keep the security policy intact. Firefox and WebKit passed offline file checks on Linux. Managed Chromium passed via loopback only. Native Safari, macOS Chrome, physical mobile devices and VoiceOver remain unverified.

**Before importing** · Use up to 10,000 data rows and 5 MB per SEO source on desktop. CSV is the preferred review format. For the smaller device profile, use CSV only with up to 2,000 rows and 1 MB per file. Column, cell and workbook limits also apply. AI evidence uses separate templates and limits. Split larger exports into matching URL groups. Rankings apply to each group separately.

Open the standalone HTML and follow the [five-minute executive walkthrough](docs/walkthrough.md). In the fictional SummitTrail example, a backpacking checklist earned 567 organic clicks and received 152 recorded AI referral sessions, yet none of four sampled answers cited it. Inspect the sources and test conditions before deciding whether to change the page.

To analyze your own files, open **Import studio**. For a separate AI observation study, use **AI search → Evidence**. Review the [supported formats, privacy guidance and limits](docs/handling.md) before importing. Export your work before closing the tab, cancelling processing or replacing a project.

![SummitTrail overview with observed search metrics, fictional trend and coverage by source](docs/images/overview.png)

[AI observatory](docs/images/observatory.png) · [Tablet layout](docs/images/overview-tablet.png) · [Mobile layout](docs/images/business-mobile.png)

## Review the evidence

- [Fictional CSVs](examples/SummitTrail) · [Blank templates](examples/Templates) · [Version notes](docs/release-2.md) · [Architecture](docs/overview.md)
- [Page dictionary and calculation rules](docs/data_dictionary.md) · [AI observation methodology](docs/geo-methodology.md) · [Import guide](docs/handling.md)
- [SAL AI Citation Audit](https://www.strategicaileader.com/ai-citation-audit/) · [Agent Readiness Index](https://www.strategicaileader.com/agent-ready-website/)

The application estimates a possible CTR gap with a configurable curve. Decision points order investigations. Diagnostic checks cannot establish retrieval. The observatory measures a declared sample only. GA4 referral records cannot establish total AI influence. Analysts supply observations and judge the evidence. No automated collection or AI advice runs.

## Build from source

Use Linux, Python 3.12, Make, Node 24 and npm. Dependency installation needs network access.

```sh
make setup
make check
cd web
npm ci
npm run format
npm run verify
```

Open `web/dist/index.html` in a browser permitting local scripts and blob workers. Managed devices can block local HTML. The browser and CLI share a versioned calculation contract and parity fixtures. They run separately.

## Python CLI · StrategicAI Visibility Loop ETL

Growth and SEO teams need to know which pages deserve attention, even when crawl, Search Console and GA4 exports disagree. This free local Python tool reconciles those files and shows the evidence behind each candidate. No API, account or upload is required.

### Review the CLI example

Start from the project root with Python 3.12 and Make. Setup needs internet access for the dependencies. The merge itself runs offline.

```sh
make setup
make check
```

1. Open `merged/manifest.json`. Check the fictional demo flag, 60 accepted records and the mapped fields. The run timestamp describes processing, not the reporting window.
2. In `merged/merged_visibility.csv`, find the wedding boutonniere article. Its 1,200 clicks on 40,000 impressions yield 3% CTR at position 2.8.
3. Inspect the illustrative curve. Interpolating 20% at position 2 and 15% at 3 gives 16%. Subtracting a 0.2 percentage point buffer gives 40,000 × 0.158 − 1,200 = **5,120 scenario clicks**. The curve has no empirical calibration. A 3% baseline would give zero. Review the query mix and snippet before recommending a change.
4. Check the 48 reported conversions for the page. The exports have no dates or attribution evidence. Do not infer conversion lift. All 20 pages lack schema observations. Obtain a validated crawl before raising schema issues.
5. Open `merged/reconciliation.csv`. Trace a page to each source record. For custom imports, resolve rejected and held rows first. Measure any change with compatible periods, devices and query segments.

[Run with your own files](docs/quickstart.md) · [Rules and data dictionary](docs/data_dictionary.md) · [Architecture](docs/overview.md) · [Strategic AI Leader](https://www.strategicaileader.com/)

The CLI processes three local files in memory. It cannot establish causality, independently deduplicate users, validate markup from HTML or measure AI citations. Treat every local export as sensitive. Use the separate TypeScript application for browser analysis.

## About the project

Richard Naimy developed the Workbench as part of the [StrategicAILeader.com](https://www.strategicaileader.com/) free tools portfolio. The project demonstrates how search intelligence, data engineering, AI discovery and product development inform evidence-based growth strategy.

Richard defined the business questions and evidence requirements, selected the browser architecture and reviewed development milestones. Codex assisted with implementation, analysis, testing and documentation. Richard retains release authority.

## License and branding

The [MIT license](LICENSE) covers the project code. Copyright © 2025 Richard Naimy. Richard reserves the SAL branding, including the approved logo in `web/sal.png`. Third-party fonts, icons and libraries retain their own license terms.
