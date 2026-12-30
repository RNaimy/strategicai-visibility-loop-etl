# SAL Search Visibility Workbench V2.0.0

[Download the workbench ZIP](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Workbench-v2.0.0.zip) · [Standalone HTML](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Search-Visibility-Workbench-v2.0.0.html) · [Samples and templates](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SAL-Samples-v2.0.0.zip) · [Checksums](https://raw.githubusercontent.com/RNaimy/strategicai-visibility-loop-etl/v2.0.0/releases/v2.0.0/SHA256SUMS.txt)

Extract the workbench ZIP or save the standalone link as an HTML file if the browser displays the source.

Use this free, open-source desktop workbench to decide which pages to improve and what to measure. Download **SAL-Search-Visibility-Workbench-v2.0.0.html**, save it locally and open it in a browser that allows local scripts and blob workers. No installation, account, subscription or AI API key is required.

## What changed since V1

- Explore a fictional 48-page site or import crawl, Search Console and GA4 exports. Inspect unmatched records, missing evidence and page-level results.
- Compare organic performance with observed AI citations and recorded referrals. Inspect sample sizes and test conditions. The workbench does not query AI platforms.
- Review CTR assumptions separately from decision points. Export the unified dataset, validation report, prioritized plan and executive summary.
- Keep using the Python CLI. The updated pipeline preserves missing values, interpolates decimal rankings and reconciles sources. Check the migration instructions in docs/quickstart.md before using an older configuration.

## Files and limits

SAL-Samples-v2.0.0.zip contains six fictional CSVs and six empty templates. SHA256SUMS.txt lists all three downloads. Start with June 1 to 28, 2026 and the SummitTrail example. Imported files stay in the tab. Export before closing. AI evidence downloads include entered text and full URLs.

Desktop SEO imports support up to 10,000 rows and 5 MB per source. Constrained devices use CSV only up to 2,000 rows and 1 MB per SEO source. Column and cell limits also apply. AI evidence imports have separate limits of 5,000 rows and 2 MB per table. Large jobs may pause during processing. See docs/handling.md for limits and recovery steps.

## Verification and compatibility

Local checks passed 30 Python tests, 33 TypeScript tests and 4,584 comparisons. Scripted Linux workflows passed in Chromium, Firefox and WebKit. Firefox and WebKit opened the standalone file offline. Managed Chromium blocked file navigation by policy and passed on loopback. Native Safari, macOS Chrome, physical mobile devices and VoiceOver remain unverified. Keep browser security settings intact.

Code uses the existing MIT license. Richard Naimy reserves the SAL logo and branding.
