"""Command-line entry point for the NYC TLC project pipeline."""

from pipeline.runner import run_cli


if __name__ == "__main__":
    raise SystemExit(run_cli())
