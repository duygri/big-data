"""Build the Colab notebook from the adjacent percent-cell Python source."""

import json
import re
import uuid
from pathlib import Path

SOURCE = Path(__file__).with_name("DoAn_BigData_Taxi_NYC.py")
DESTINATION = SOURCE.with_suffix(".ipynb")
MARKER = re.compile(r"^# %%(\s+\[markdown\])?\s*$")


def cells_from_percent_source(source_text):
    cells = []
    current_kind = None
    current_lines = []

    def flush():
        nonlocal current_kind, current_lines
        if current_kind is None:
            return
        if current_kind == "markdown":
            lines = []
            for line in current_lines:
                if line == "#":
                    lines.append("")
                elif line.startswith("# "):
                    lines.append(line[2:])
                elif line.startswith("#"):
                    lines.append(line[1:])
                else:
                    lines.append(line)
            content = "\n".join(lines).strip("\n") + "\n"
            cell_type = "markdown"
        else:
            content = "\n".join(current_lines).strip("\n") + "\n"
            cell_type = "code"
        cells.append({
            "cell_type": cell_type,
            "id": uuid.uuid4().hex[:8],
            "metadata": {},
            "source": content.splitlines(keepends=True),
            **({"execution_count": None, "outputs": []} if cell_type == "code" else {}),
        })
        current_kind = None
        current_lines = []

    for line in source_text.splitlines():
        match = MARKER.match(line)
        if match:
            flush()
            current_kind = "markdown" if match.group(1) else "code"
            continue
        if current_kind is not None:
            current_lines.append(line)
    flush()
    return cells


def main():
    source_text = SOURCE.read_text(encoding="utf-8")
    notebook = {
        "cells": cells_from_percent_source(source_text),
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python", "version": "3"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    DESTINATION.write_text(
        json.dumps(notebook, ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
    )
    print(f"Wrote {DESTINATION} with {len(notebook['cells'])} cells.")


if __name__ == "__main__":
    main()
