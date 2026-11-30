"""Build a Power BI workbook from verified project CSV artifacts."""

from __future__ import annotations

import argparse
import csv
import math
import re
import sys
import zipfile
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from xml.sax.saxutils import escape


SHEETS = [
    ("Monthly_Master", "df_master_backtest_source.csv"),
    ("Backtest_36M", "backtest-thuc-te-du-bao-36-thang.csv"),
    ("Model_Metrics", "backtest-metrics.csv"),
    ("Forecast_36M", "forecast-36-months.csv"),
    ("Hourly_Activity", "hourly-weekday-weekend.csv"),
    ("Top10_Zones", "top-10-pickup-zones.csv"),
    ("Card_Tip_Annual", "annual-card-tip-rate.csv"),
    ("Review_Queue", "monthly_review_queue.csv"),
]
DATE_TEXT = re.compile(r"^(\d{4})-(\d{2})(?:-(\d{2}))?$")


def xml_text(value: str) -> str:
    return escape(value, {"\"": "&quot;", "'": "&apos;"})


def column_name(number: int) -> str:
    result = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        result = chr(65 + remainder) + result
    return result


def cell_xml(reference: str, value: str) -> str:
    match = DATE_TEXT.fullmatch(value.strip())
    if match:
        year, month, day = (int(part) if part else 1 for part in match.groups())
        serial = (date(year, month, day) - date(1899, 12, 30)).days
        return f'<c r="{reference}" s="1"><v>{serial}</v></c>'
    if value.strip():
        try:
            number = Decimal(value.strip())
            if number.is_finite():
                return f'<c r="{reference}"><v>{value.strip()}</v></c>'
        except InvalidOperation:
            pass
    return f'<c r="{reference}" t="inlineStr"><is><t xml:space="preserve">{xml_text(value)}</t></is></c>'


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader.fieldnames), list(reader)


def worksheet_xml(headers: list[str], rows: list[dict[str, str]]) -> str:
    all_rows = [headers, *[[row.get(header, "") or "" for header in headers] for row in rows]]
    body = []
    for row_number, row in enumerate(all_rows, start=1):
        cells = "".join(cell_xml(f"{column_name(index)}{row_number}", value) for index, value in enumerate(row, start=1))
        body.append(f'<row r="{row_number}">{cells}</row>')
    last_column = column_name(len(headers))
    last_row = len(all_rows)
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<dimension ref="A1:{last_column}{last_row}"/>'
        '<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
        '<selection pane="bottomLeft" activeCell="A2" sqref="A2"/></sheetView></sheetViews>'
        f'<sheetFormatPr defaultRowHeight="15"/><sheetData>{"".join(body)}</sheetData>'
        f'<autoFilter ref="A1:{last_column}{last_row}"/></worksheet>'
    )


def write_workbook(path: Path, tables: list[tuple[str, list[str], list[dict[str, str]]]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    sheet_nodes = []
    relationship_nodes = []
    content_types = []
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for index, (name, headers, rows) in enumerate(tables, start=1):
            sheet_nodes.append(f'<sheet name="{xml_text(name)}" sheetId="{index}" r:id="rId{index}"/>')
            relationship_nodes.append(
                f'<Relationship Id="rId{index}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{index}.xml"/>'
            )
            content_types.append(
                f'<Override PartName="/xl/worksheets/sheet{index}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            )
            archive.writestr(f"xl/worksheets/sheet{index}.xml", worksheet_xml(headers, rows))

        archive.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
            '<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>'
            '<Override PartName="/docProps/app.xml" ContentType="application/vnd.openxmlformats-officedocument.extended-properties+xml"/>'
            + "".join(content_types)
            + "</Types>",
        )
        archive.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>'
            '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/extended-properties" Target="docProps/app.xml"/>'
            '</Relationships>',
        )
        archive.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<bookViews><workbookView activeTab="0"/></bookViews><sheets>'
            + "".join(sheet_nodes)
            + '</sheets><calcPr calcId="191029"/></workbook>',
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            + "".join(relationship_nodes)
            + '<Relationship Id="rIdStyles" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
            + '</Relationships>',
        )
        archive.writestr(
            "xl/styles.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>'
            '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
            '<xf numFmtId="14" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs>'
            '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
            '</styleSheet>',
        )
        archive.writestr(
            "docProps/core.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" '
            'xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" '
            'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><dc:title>NYC Yellow Taxi Power BI source data</dc:title>'
            '<dc:creator>NYC TLC dashboard preparation</dc:creator></cp:coreProperties>',
        )
        archive.writestr(
            "docProps/app.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Properties xmlns="http://schemas.openxmlformats.org/officeDocument/2006/extended-properties" '
            'xmlns:vt="http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes"><Application>NYC TLC dashboard preparation</Application>'
            f'<TitlesOfParts><vt:vector size="{len(tables)}" baseType="lpstr">'
            + "".join(f"<vt:lpstr>{xml_text(name)}</vt:lpstr>" for name, _, _ in tables)
            + '</vt:vector></TitlesOfParts></Properties>',
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args()
    root = args.root.resolve()
    sys.path.insert(0, str(root))

    from pipeline.decisions import build_review_queue

    artifact_root = root / "artifacts"
    output_root = root / "dashboard" / "powerbi"
    queue_path = output_root / "monthly_review_queue.csv"
    summary = build_review_queue(
        artifact_root / "backtest-thuc-te-du-bao-36-thang.csv",
        artifact_root / "forecast-36-months.csv",
        queue_path,
        calibration_months=24,
    )

    tables = []
    for name, filename in SHEETS:
        source = queue_path if filename == "monthly_review_queue.csv" else artifact_root / filename
        headers, rows = read_csv(source)
        tables.append((name, headers, rows))

    workbook_path = output_root / "nyc_taxi_dashboard_source.xlsx"
    write_workbook(workbook_path, tables)
    total_rows = sum(len(rows) for _, _, rows in tables)
    print(f"Workbook: {workbook_path}")
    print(f"Tables: {len(tables)}; data rows: {total_rows}")
    print(f"P95 total-revenue APE: {summary.p95_total_revenue_ape_pct:.12f}%")
    print(f"Review required: {', '.join(summary.flagged_months)}")
    print(f"Future pending actual: {36} months")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
