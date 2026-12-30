# Run a project

Use Python 3.12 from the repository root. Without Make, create a virtual environment, install the reviewed dependencies and invoke the original command.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install --require-hashes -r requirements-lock.txt
python etl_merge.py
python -m unittest discover -v
python tests/verify_demo.py
```

The last command verifies the default synthetic output only. Run `make check` in an unmodified example checkout with no input overrides. Keep your own data outside data_demo. Never replace tracked files. Archive old V1 outputs before upgrading. Choose a fresh directory for each project.

## Blank workflow

Create ignored imports/ and copy etl_config.yaml to imports/project.yaml. Replace all three inputs, for example with imports/crawl.csv, imports/search.csv and imports/outcomes.xlsx. Change output.directory to imports/results. Set site.base_url to the actual origin for paths. Confirm that the GA4 dimension refers to a single site. Put one reporting window per file in periods.gsc and periods.ga4 using quoted YYYY-MM-DD/YYYY-MM-DD strings. Unknown windows stay null.

```sh
python etl_merge.py --config imports/project.yaml
```

Use the following minimal headers and add your own rows. See the dictionary for optional columns.

| Source | Headers |
|---|---|
| screaming_frog | Address,Status Code,Title 1 |
| gsc | Top pages,Clicks,Impressions,Position |
| ga4 | Landing page,Sessions,Engaged sessions,Key events |

Use UTF-8 comma-delimited CSV with one header or single-sheet XLSX containing values. Export raw numeric seconds and counts, fractional rates or explicit percentages. Remove totals and report headings. The reader skips leading blank and # comment records. Each file supports up to 50 MB, 250,000 records and 256 columns. XLSX has a 100 MB uncompressed limit and 2,000 archive entries. CSV fields use Python's default size limit. These safeguards do not guarantee that large projects fit memory. Use only trusted local inputs and configuration.

## Configuration and migration

All keys in etl_config.yaml are required. Unknown and duplicate keys fail. Paths resolve from the working directory. FROG_CSV_PATH, GSC_CSV_PATH, GA4_CSV_PATH and SITE_BASE override the matching YAML values. Empty overrides fail. Missing files never trigger alternate extensions or demo substitution. Only the original three verified data_demo files qualify as a demo. Keep custom exports together.

- Inputs use screaming_frog, gsc and ga4. Replace legacy _csv keys. Replace base_domain with site.base_url including scheme. The default preserves HTTP and slash differences. Opt in to force_https or strip_trailing_slash only after checking redirects. strip_tracking removes utm_ parameters. STRIP_ALL_QUERY_PARAMS is rejected.
- Use aggregation.gsc_disjoint and ga4_disjoint only after verifying repeated URLs represent disjoint rows at the same grain and scope. Set currency to a three-letter code for a single verified revenue currency. The tool cannot validate the source currency or prove disjointness.
- scoring.enable controls calculation. Custom imports additionally require allow_custom_data. Replace benchmark and curve with documented assumptions. Use fractions for all anchors and margin. min_position and max_position are inclusive. min_impressions is a positive integer. relevance maps normalized URLs to positive weights up to 100. Replace intent hints with reviewed weights. Percent units, uplift, fallback, old thresholds and HTML switches are removed.
- output.directory holds everything. write_slices enables ctr_debug.csv, anomaly_ctr_underperf.csv and schema_gaps.csv. The first contains eligible rows, the second positive estimates in priority order, the third confirmed absences. Disabled slices from a previous managed run are removed on success. No separate log files, external run ID or HTML reports. Old log environment variables have no effect.

## Recovery and privacy

Exit 0 means the pipeline ran with at least one accepted or aggregated record per source, possibly with held or rejected records. Review dispositions every time. Exit 1 indicates a processing error. Previous output may remain. Exit 2 includes argument errors and runs where a source has no accepted or aggregated rows. In the latter case inspect the partial report and correct your file. Check the manifest run ID against each CSV. Keep one writer per directory. Reports replace previously generated files. Archive anything you need before rerunning.

Files stay local. No network lookups, telemetry or external evaluation occur. Source paths are omitted from the manifest, which retains headers and settings. Reconciliation includes raw valid URLs, canonicals and record references. A small denylist rejects common credential parameters and URL user info. Sensitive values can still appear in titles, queries, settings and paths. Remove identifiers before importing. Do not distribute raw reports or commit custom files. Spreadsheet-active text is prefixed with an apostrophe. Use a text import mode and review files again after spreadsheet re-export. Delete local projects and exports when no longer needed.
