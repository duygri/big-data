"""Package only the CLI source and real CSV inputs needed by the Colab runner."""

from __future__ import annotations

import os
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DESTINATION = ROOT / "nyc_tlc_pipeline_bundle.zip"
INPUTS = (
    "artifacts/df_master_backtest_source.csv",
    "artifacts/annual-card-tip-rate.csv",
    "artifacts/hourly-weekday-weekend.csv",
    "artifacts/top-10-pickup-zones.csv",
    "artifacts/backtest-thuc-te-du-bao-36-thang.csv",
    "artifacts/backtest-metrics.csv",
    "artifacts/forecast-36-months.csv",
)


def main() -> None:
    files = [ROOT / "run_full_pipeline.py", ROOT / "COLAB_RUN.md"]
    files.extend(sorted((ROOT / "pipeline").glob("*.py")))
    files.extend(ROOT / relative for relative in INPUTS)
    optional_manifest = ROOT / "artifacts/ingestion_manifest.csv"
    if optional_manifest.is_file():
        files.append(optional_manifest)
    missing = [path for path in files if not path.is_file()]
    if missing:
        raise FileNotFoundError("Bundle input missing: " + ", ".join(str(path.relative_to(ROOT)) for path in missing))

    temporary = DESTINATION.with_name(DESTINATION.name + ".part")
    try:
        with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for path in files:
                archive.write(path, path.relative_to(ROOT).as_posix())
        os.replace(temporary, DESTINATION)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    print(f"Created {DESTINATION} ({DESTINATION.stat().st_size:,} bytes, {len(files)} files).")


if __name__ == "__main__":
    main()
