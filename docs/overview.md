# Architecture

## Python CLI

```text
etl_merge.py → config validation → CSV and XLSX adapters
                                      ↓
                            typed metric conversion
                                      ↓
                         URL union and reconciliation
                                      ↓
                      aggregation and scenario rules
                                      ↓
                        staged CSV and JSON export
```

The CLI owns presentation and exit status. visibility/config.py validates the complete project. adapters.py reads local files. domain.py contains pure rules. pipeline.py reconciles sources and ranks calculated rows. export.py writes a versioned manifest last and attempts rollback on file replacement errors. This is a single-user local workflow. It provides no access management or crash-proof transactional storage.

The implementation uses standard Python collections and CSV support. PyYAML handles configuration. openpyxl and defusedxml support value-only workbook reads. Removing dataframe and network clients reduces dependencies and avoids implicit missing-value coercion. Memory grows with imported records and pages. Large workloads may eventually require streaming or external sorting. The browser ships as a separate artifact.

## Browser distribution

```text
Local files or fictional project              Analyst observations
   CSV / single-sheet XLSX                     CSV / manual entry
            |                                          |
            v                                          v
     Preview and mapping                      Validate and deduplicate
            |                                          |
            v                                          v
  URL union and record ledger              Matched samples / source rules
            |                                          |
            +------------ Shared URL and window -------+
                                 |
             Local worker returns summaries and slices
                                 |
                                 v
              Overview / evidence / investigations
                                 |
                                 v
              Explicit CSV and HTML downloads
```

The build packages TypeScript, styles, Inter, icons, license notices and the approved SAL PNG into one HTML file. A dedicated worker owns input decoding, joins, calculations, rankings, sample analysis and export. The main thread handles navigation, forms, accessible labels, charts and paginated tables. The worker sends bounded SEO lists and summaries. Some AI tables still render all selected rows. The browser and Python exchange no live requests. The shared contract and regression cases guard against drift. This avoids installing a Python runtime in a browser and avoids a server that would receive customer exports.

In web/src, engine implements shared rules, decision handles evidence and priority, project builds the page dataset and files, geo defines AI validation and aggregation, worker coordinates processing, and components, geoView and app render the experience. The theme tokens, navigation, keyboard dialogs, evidence panels, table controls and export patterns can be reused in future SAL tools without a runtime dependency on another portfolio project.

## Import safeguards

The interface and worker import the same SEO file limits from web/src/limits.ts. The interface selects the reduced profile for a coarse primary pointer or reported device memory of at most 4 GB. Before parsing, the worker checks file size and type. CSV row and cell limits apply incrementally during parsing. XLSX screening checks declared expansion, sheet count, formulas and cell coordinates before the workbook reader builds a dense grid. Only a changed panel needs to render on preview. A valid project replaces the previous analysis after reconciliation. Cancel and reset terminates the worker and reloads the tab. The browser controls actual memory reclamation.
