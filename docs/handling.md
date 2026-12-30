# Import, privacy and recovery

## Choose an input

Start with the fictional project. To practice an import, open a second copy of the HTML. The release kit contains six synthetic tables and six header-only templates. Add at least one record. Keep the original headers or map SEO columns in the preview. Blank numeric cells mean missing. A literal 0 records zero activity. Omit an unsupported SEO field. Preserve every AI header and use the documented status values.

| Input | Grain and representative fields |
|---|---|
| screaming_frog.csv | One crawl row per Address. Include HTTP status, indexability, canonical, title, inlinks and schema status when known. |
| gsc.csv | Page, clicks, impressions and average position over one declared window. Supply counts even when CTR is available. |
| ga4.csv | Landing page or page path, sessions, engaged sessions, key events and revenue. Preserve currency, channel filters and event definitions. |
| observations.csv | One planned test or attempt. Include prompt, platform, conditions, target, status, time and evidence if completed. |
| diagnostics.csv | One URL with reviewer reference and separate pass, issue, unsupported or blank cells. |
| referrals.csv | One window, scope, session source, medium and landing page per row. Supply sessions, optional engaged sessions, key events, revenue and currency. |

See the [page fields](data_dictionary.md) and [AI file contract](geo-methodology.md) for exact rules. Use UTF-8 comma-separated CSV with headers and consistent field counts. Use plain decimal numbers. For SEO desktop imports only, a single-sheet, value-only XLSX is also supported. Remove formulas, subtotals and extra sheets. Use trusted workbooks. Archive size checks cannot guarantee safe handling of every compressed file. Do not import legacy XLS, macro workbooks, PDFs or screenshots.

## Rebuild the example

1. In Import studio select all three SEO inputs. Check the previews and mapped headers. Use https://summittrail.example as origin. Set GSC and GA4 to June 1 through June 28, 2026 inclusive. Use USD, all channels, landing page and confirm definitions. Treat key events as simulated purchases. Leave duplicate partitions unconfirmed.
2. Analyze. Expect 48 distinct pages, 40 matched, two held records and one rejected. Check the validation file. Imported projects omit daily history and start with click scenarios disabled. Only enable an assumption after reviewing it. For the original worked examples use the preloaded demo.
3. In AI search → Evidence load the other three tables. Keep the default host rules. Expect June 11/25 exact citations and 777 recorded referral sessions. Importing a new SEO project clears the AI study. Use the separate blank AI workspace only for an independent study.
4. To repair rejected files, correct the source locally and select it again. Check that a failed attempt did not leave the previous analysis in view before exporting. Fix malformed quoting, avoid split duplicate groups, use an absolute URL or a declared origin and omit conflicting rows until reconciled. A corrupt workbook can display a short ZIP error. Re-export as CSV.
5. Exports provides the SEO dataset, validation, action plan and printable executive HTML. Download AI evidence and investigations separately in AI search. A redacted export may lose distinctions between URLs. Keep original files and settings for reproduction.

## Limits and local handling

- Start with matched subsets of up to 10,000 rows per file on a desktop. For memory-constrained devices use smaller CSV samples. Desktop ceilings per SEO file are 5,000,000 bytes, 10,000 data rows excluding the header, 100 columns and 250,000 data cells. The three inputs can represent up to 30,000 distinct URLs. Excel screening checks the worksheet extent including blank gaps and limits declared expansion to 20 MB and 1,500 archive entries. Large or wide projects can still exhaust memory. Split inputs into corresponding URL groups. Separate partitions change portfolio denominators and ranking.
- The browser applies a conservative CSV-only limit of 1,000,000 bytes, 2,000 data rows, 100 columns and 50,000 data cells per SEO file when the primary pointer is coarse or reported memory is at most 4 GB. This heuristic can include touch laptops and can miss constrained hardware. It does not prove phone support. Each AI table accepts up to 5,000 rows, 2 MB per file, 4,000 characters per field and 24 windows. Large evidence tables can slow rendering.
- Processing uses the current tab. No server, telemetry, platform lookup or remote model participates. The build blocks network connections through its content security policy. Deliberate visits to external resources open other sites. Browser extensions, operating system storage, browser history, caches and synced download folders remain outside application control.
- Never enter credentials, personal queries or private answer text unless authorized. Prefer opaque evidence IDs. SEO exports hide query strings and fragments by default. Titles, paths, headers and other fields can identify people or projects. AI exports contain full normalized URLs and text. Formula protection can add an apostrophe. Import CSV as text and inspect it before sharing. The software provides no encryption or access controls.
- Export before changing projects. Cancel and reset terminates the worker and reloads the fictional demo. Reload also clears unsaved edits. After a crash, close the tab and retry smaller inputs. Reset cannot delete downloaded files, originals or guarantee memory erasure. Follow the CLI quickstart for its separate on-disk outputs.
