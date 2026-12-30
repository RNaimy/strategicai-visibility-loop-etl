"""SAL Visibility Loop 1.1 CLI."""

import argparse
import csv
import sys
from zipfile import BadZipFile

import yaml

from visibility.config import read_config
from visibility.export import write
from visibility.pipeline import run


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Reconcile crawl, GSC and GA4 exports locally."
    )
    parser.add_argument(
        "--config",
        default="etl_config.yaml",
        help="YAML configuration (paths relative to current directory)",
    )
    args = parser.parse_args(argv)
    try:
        cfg = read_config(args.config)
        tables, sources = run(cfg)
        report = write(cfg, tables, sources)
    except (OSError, UnicodeError, yaml.YAMLError, csv.Error, BadZipFile) as e:
        print(
            f"Error: {type(e).__name__}. Check local files, encoding and configuration.",
            file=sys.stderr,
        )
        return 1
    except ValueError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    except Exception as e:  # noqa: BLE001 - redact third-party parser details at the CLI boundary
        print(
            f"Error: {type(e).__name__}. Check input format and dependencies.",
            file=sys.stderr,
        )
        return 1
    pages = tables["merged_visibility.csv"]
    print("Fictional demonstration" if cfg["demo"] else "Local imports")
    print(
        f"{len(pages)} pages across three inputs. {sum(p['priority_rank'] is not None for p in pages)} estimated opportunities."
    )
    print("Records:", dict(report["dispositions"]))
    print(
        "Review merged_visibility.csv, reconciliation.csv and manifest.json in the configured output directory."
    )
    if report["incomplete_sources"]:
        print("Incomplete run. At least one source has no usable URL.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
