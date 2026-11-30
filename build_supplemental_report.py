"""Add verified manifest and rolling Seasonal Naive results to the report."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor


ROOT = Path(__file__).resolve().parent
REPORT = ROOT / "Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx"
MANIFEST = ROOT / "artifacts/ingestion_manifest.csv"
ROLLING_METRICS = ROOT / "artifacts/rolling-seasonal-naive-metrics.csv"
ROLLING_SUMMARY = ROOT / "artifacts/rolling-seasonal-naive-summary.json"
ROLLING_FIGURE = ROOT / "artifacts/rolling-seasonal-naive-comparison.png"


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", newline="", encoding="utf-8-sig") as stream:
        return list(csv.DictReader(stream))


def _set_paragraph_text(paragraph, text: str) -> None:
    paragraph.clear()
    paragraph.add_run(text)


def _set_cell_text(cell, text: str, *, bold: bool = False, align=None) -> None:
    cell.text = ""
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
    paragraph = cell.paragraphs[0]
    paragraph.alignment = align if align is not None else WD_ALIGN_PARAGRAPH.LEFT
    paragraph.paragraph_format.space_before = Pt(3)
    paragraph.paragraph_format.space_after = Pt(0)
    paragraph.paragraph_format.line_spacing = 1.0
    run = paragraph.add_run(text)
    run.bold = bold
    run.font.name = "Times New Roman"
    run.font.size = Pt(9)
    run.font.color.rgb = RGBColor(0, 0, 0)


def _set_table_black_white(table) -> None:
    table.style = "Table Grid"
    table.autofit = False
    borders = table._tbl.tblPr.find(qn("w:tblBorders"))
    if borders is None:
        borders = OxmlElement("w:tblBorders")
        table._tbl.tblPr.append(borders)
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        element = borders.find(qn(f"w:{edge}"))
        if element is None:
            element = OxmlElement(f"w:{edge}")
            borders.append(element)
        element.set(qn("w:val"), "single")
        element.set(qn("w:sz"), "6")
        element.set(qn("w:space"), "0")
        element.set(qn("w:color"), "000000")
    for row in table.rows:
        for cell in row.cells:
            shading = cell._tc.get_or_add_tcPr().find(qn("w:shd"))
            if shading is None:
                shading = OxmlElement("w:shd")
                cell._tc.get_or_add_tcPr().append(shading)
            shading.set(qn("w:fill"), "FFFFFF")
            shading.set(qn("w:val"), "clear")


def _insert_before(anchor, element) -> None:
    xml = element._p if hasattr(element, "_p") else element._tbl
    anchor._p.addprevious(xml)


def main() -> None:
    manifest_rows = _read_csv(MANIFEST)
    metrics = _read_csv(ROLLING_METRICS)
    summary = json.loads(ROLLING_SUMMARY.read_text(encoding="utf-8"))
    if len(manifest_rows) != 129:
        raise ValueError(f"Expected 129 manifest rows, found {len(manifest_rows)}")
    if any(not row.get("sha256") or not row.get("size_bytes") for row in manifest_rows):
        raise ValueError("Manifest contains missing size or SHA-256 values")
    if any(row.get("ingested_at_utc") for row in manifest_rows):
        raise ValueError("Do not report newly observed source timestamps as original ingestion timestamps")
    metric_by_method = {row["model"]: row for row in metrics}
    frozen = metric_by_method["Frozen Seasonal Naive (open-loop)"]
    rolling = metric_by_method["Rolling Seasonal Naive (one-step walk-forward)"]

    doc = Document(REPORT)

    # Update the storage paragraph with current, auditable source metadata.
    storage_paragraph = next(
        p for p in doc.paragraphs if p.text.startswith("Spark đọc Parquet theo tháng và ghi checkpoint cùng master lên Drive.")
    )
    size_total = sum(int(row["size_bytes"]) for row in manifest_rows)
    _set_paragraph_text(
        storage_paragraph,
        "Spark đọc Parquet theo tháng và ghi checkpoint cùng master lên Drive. CLI dùng các CSV đã tạo để tổ chức Bronze, Silver và Gold. Ngày 30/11/2026, nhóm stream lại 129 URL TLC để ghi dung lượng, SHA-256, Last-Modified và thời điểm thu thập metadata; tổng dung lượng nguồn là 10.342.525.667 byte. Raw không được giữ trong gói. ingested_at_utc để trống vì không khôi phục được thời điểm nạp gốc; hash xác nhận nội dung URL tại lúc kiểm tra, không khẳng định tệp hiện nay trùng với raw của lần ETL ban đầu.",
    )

    # Add auditable deliverables to Appendix A without replacing existing entries.
    appendix_table = next(
        table for table in doc.tables if table.rows and table.cell(0, 0).text.strip() == "Tệp trong thư mục dự án"
    )
    appendix_rows = {
        row.cells[0].text.strip() for row in appendix_table.rows[1:]
    }
    additional = [
        (
            "artifacts/ingestion_manifest.csv",
            "Metadata quan sát khi stream lại 129 URL TLC ngày 30/11/2026: size_bytes, SHA-256, Last-Modified và thời điểm kiểm tra. ingested_at_utc để trống; raw không được lưu.",
        ),
        (
            "artifacts/rolling-seasonal-naive-metrics.csv và rolling-seasonal-naive-summary.json",
            "So sánh backtest open-loop với Rolling Seasonal Naive một bước; ghi rõ các cửa sổ, MAPE và tháng còn vượt ngưỡng.",
        ),
        (
            "artifacts/rolling-seasonal-naive-comparison.csv",
            "36 tháng actual, Seasonal Naive cố định và cuốn chiếu; nguồn dựng bảng và Hình 7.3a.",
        ),
        (
            "artifacts/rolling-seasonal-naive-comparison.png",
            "Biểu đồ USD/chuyến theo 36 tháng kiểm định, dựng trực tiếp từ CSV so sánh.",
        ),
    ]
    for path, description in additional:
        if path not in appendix_rows:
            row = appendix_table.add_row()
            _set_cell_text(row.cells[0], path)
            _set_cell_text(row.cells[1], description)

    # Insert the walk-forward comparison before Section 7.2, preserving later figure numbering.
    if not any(p.text.strip() == "7.1.4. Đối chiếu Rolling Seasonal Naive" for p in doc.paragraphs):
        anchor = next(p for p in doc.paragraphs if p.text.startswith("7.2. Hai mốc dự báo"))
        new = []
        heading = doc.add_paragraph("7.1.4. Đối chiếu Rolling Seasonal Naive", style="Heading 3")
        new.append(heading)
        method = doc.add_paragraph(
            "Phép thử bổ sung dự báo từng tháng bằng USD/chuyến thực tế của tháng cùng kỳ năm trước, rồi cập nhật sau khi có số thực tế của tháng vừa qua. Đây là kiểm định cuốn chiếu một bước, khác với dự báo cố định 36 tháng.",
            style="Normal",
        )
        method.paragraph_format.space_before = Pt(3)
        method.paragraph_format.space_after = Pt(4)
        new.append(method)

        caption = doc.add_paragraph("Bảng 7.1a. Sai số baseline cố định và baseline cuốn chiếu", style="Caption")
        caption.alignment = WD_ALIGN_PARAGRAPH.CENTER
        caption.paragraph_format.space_before = Pt(3)
        new.append(caption)

        table = doc.add_table(rows=6, cols=3)
        _set_table_black_white(table)
        headers = ["Chỉ số", "Frozen Seasonal Naive", "Rolling Seasonal Naive"]
        for c, text in enumerate(headers):
            _set_cell_text(table.cell(0, c), text, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER)
        values = [
            ("MAPE USD/chuyến · 36 tháng", f"{float(frozen['MAPE_pct']):.2f}%", f"{float(rolling['MAPE_pct']):.2f}%"),
            ("MAPE tổng tiền suy ra · 36 tháng", f"{summary['frozen_total_revenue_MAPE_pct']:.2f}%", f"{summary['rolling_total_revenue_MAPE_pct']:.2f}%"),
        ]
        focus = summary["focus_months"]
        for month, label in [("2025-10", "APE tổng tiền · 10/2025"), ("2025-11", "APE tổng tiền · 11/2025"), ("2025-12", "APE tổng tiền · 12/2025")]:
            values.append((label, f"{focus[month]['frozen_total_ape_pct']:.2f}%", f"{focus[month]['rolling_total_ape_pct']:.2f}%"))
        for ri, row_values in enumerate(values, 1):
            for ci, value in enumerate(row_values):
                _set_cell_text(table.cell(ri, ci), value, align=WD_ALIGN_PARAGRAPH.CENTER if ci else WD_ALIGN_PARAGRAPH.LEFT)
        for row in table.rows:
            row.cells[0].width = Inches(2.7)
            row.cells[1].width = Inches(1.75)
            row.cells[2].width = Inches(1.75)
        new.append(table)

        p95 = float(summary["rolling_total_revenue_p95_ape_pct"])
        flags = ", ".join(summary["rolling_flagged_months_after_calibration"])
        interpretation = doc.add_paragraph(
            f"Rolling đạt MAPE 4,34% cho USD/chuyến và 9,72% cho tổng tiền suy ra; baseline cố định lần lượt là 7,28% và 12,42%. Ngưỡng P95 cuốn chiếu là {p95:.2f}%; sai số tháng 10–12/2025 đều thấp hơn ngưỡng, nhưng 01/2026 và 09/2026 vẫn cần rà soát. Kết quả này không thay dự báo cố định 36 tháng hoặc hàng đợi cảnh báo hiện có, vì mỗi bước rolling dùng actual đã biết.",
            style="Normal",
        )
        interpretation.paragraph_format.space_before = Pt(3)
        interpretation.paragraph_format.space_after = Pt(3)
        new.append(interpretation)

        image_paragraph = doc.add_paragraph()
        image_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        image_paragraph.paragraph_format.space_before = Pt(3)
        image_paragraph.add_run().add_picture(str(ROLLING_FIGURE), width=Inches(6.2))
        new.append(image_paragraph)

        figure_caption = doc.add_paragraph(
            "Hình 7.3a. USD/chuyến thực tế, Seasonal Naive cố định và cuốn chiếu. Nguồn: CSV backtest 36 tháng của dự án.",
            style="Caption",
        )
        figure_caption.alignment = WD_ALIGN_PARAGRAPH.CENTER
        figure_caption.paragraph_format.space_before = Pt(3)
        new.append(figure_caption)

        for element in new:
            _insert_before(anchor, element)

    for paragraph in doc.paragraphs:
        if paragraph.text.strip() == "7.1.4. Đối chiếu Rolling Seasonal Naive":
            paragraph.style = "Heading 3"
    doc.save(REPORT)
    print(f"Updated {REPORT}")
    print(f"Manifest: {len(manifest_rows)} months, {size_total} source bytes, all SHA-256 values present")
    print(f"Rolling MAPE: {float(rolling['MAPE_pct']):.4f}% vs frozen {float(frozen['MAPE_pct']):.4f}%")


if __name__ == "__main__":
    main()
