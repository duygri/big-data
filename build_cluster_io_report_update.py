"""Add completed Parquet I/O and two-worker Spark evidence to the report."""

from __future__ import annotations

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
IO_RESULTS = ROOT / "evidence/spark_io/io-byte-results.json"
CLUSTER_METRICS = ROOT / "evidence/spark_cluster/two_worker_shuffle_metrics.json"
CLUSTER_RESULT = ROOT / "evidence/spark_cluster/two_worker_shuffle_result.json"
CLUSTER_FIGURE = ROOT / "evidence/spark_cluster/spark-two-worker-metrics.png"


def set_paragraph_text(paragraph, text: str) -> None:
    paragraph.clear()
    run = paragraph.add_run(text)
    run.font.name = "Times New Roman"


def set_cell_text(cell, text: str, *, bold: bool = False, center: bool = False) -> None:
    cell.text = ""
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
    paragraph = cell.paragraphs[0]
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER if center else WD_ALIGN_PARAGRAPH.LEFT
    paragraph.paragraph_format.space_before = Pt(3)
    paragraph.paragraph_format.space_after = Pt(0)
    paragraph.paragraph_format.line_spacing = 1.0
    run = paragraph.add_run(text)
    run.bold = bold
    run.font.name = "Times New Roman"
    run.font.size = Pt(8.5)
    run.font.color.rgb = RGBColor(0, 0, 0)


def set_table_black_white(table) -> None:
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


def add_before(anchor, element) -> None:
    xml = element._p if hasattr(element, "_p") else element._tbl
    anchor._p.addprevious(xml)


def add_caption(doc, text: str):
    paragraph = doc.add_paragraph(text, style="Caption")
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    paragraph.paragraph_format.space_before = Pt(3)
    paragraph.paragraph_format.space_after = Pt(3)
    return paragraph


def fmt_int(value: int) -> str:
    return f"{value:,}".replace(",", ".")


def add_io_table(doc, io: dict) -> None:
    existing_caption = next(
        (p for p in doc.paragraphs if p.text.startswith("Bảng 5.1. Spark Input Metrics")),
        None,
    )
    if existing_caption is not None:
        existing_caption.paragraph_format.page_break_before = True
        existing_caption.paragraph_format.keep_with_next = True
        return
    cases = {row["case"]: row for row in io["cases"]}
    ordered = [
        ("all-columns-no-pushdown", "19 cột, không lọc"),
        ("nine-columns-no-pushdown", "9 cột, không lọc"),
        ("nine-columns-month-pushdown", "9 cột, lọc tháng"),
        ("nine-columns-day-pushdown", "9 cột, lọc ngày"),
    ]
    rows = []
    for case_id, label in ordered:
        row = cases[case_id]
        if case_id == "all-columns-no-pushdown":
            pushed = "Không"
            comparison = "+" + fmt_int(
                row["input_bytes_read"] - cases["nine-columns-no-pushdown"]["input_bytes_read"]
            )
        elif case_id == "nine-columns-no-pushdown":
            pushed = "Không"
            comparison = "Mốc so sánh"
        else:
            pushed = "Có, giảm 0 byte"
            comparison = "0"
        rows.append(
            [
                label,
                fmt_int(int(row["rows_returned"])),
                fmt_int(int(row["input_bytes_read"])),
                pushed,
                comparison,
            ]
        )

    caption = add_caption(doc, "Bảng 5.1. Spark Input Metrics trong bốn cấu hình đọc tệp 01/2019")
    caption.paragraph_format.page_break_before = True
    caption.paragraph_format.keep_with_next = True
    table = doc.add_table(rows=5, cols=5)
    set_table_black_white(table)
    headers = ["Cấu hình", "Dòng trả về", "Input Metrics\n(byte)", "Range trong PushedFilters", "Chênh lệch\n(byte)"]
    for index, value in enumerate(headers):
        set_cell_text(table.cell(0, index), value, bold=True, center=True)
    for row_index, row in enumerate(rows, 1):
        for col_index, value in enumerate(row):
            set_cell_text(table.cell(row_index, col_index), value, center=col_index > 0)
    widths = [1.25, 0.9, 1.25, 1.45, 1.2]
    for row in table.rows:
        row_properties = row._tr.get_or_add_trPr()
        cant_split = OxmlElement("w:cantSplit")
        row_properties.append(cant_split)
        for index, width in enumerate(widths):
            row.cells[index].width = Inches(width)
    note = doc.add_paragraph(
        "So với chọn 9 cột, đọc đủ 19 cột tăng 10.227.884 byte; projection 9 cột giảm 9,26%. Bộ lọc tháng và ngày đều xuất hiện trong PushedFilters nhưng Spark Input Metrics không giảm thêm trên tệp mẫu này. Kết quả không đại diện cho mọi tệp TLC. Trong từng cấu hình, byte đọc được ghi nhận trên một executor dù hai worker đã đăng ký.",
        style="Normal",
    )
    note.paragraph_format.space_before = Pt(3)
    note.paragraph_format.space_after = Pt(4)
    note.paragraph_format.line_spacing = 1.0
    anchor = next(p for p in doc.paragraphs if p.text.startswith("Hình 5.1a."))
    for element in (caption, table, note):
        add_before(anchor, element)


def add_cluster_section(doc, cluster: dict, result: dict) -> None:
    heading_text = "5.3.1. Thử nghiệm shuffle trên cụm Spark hai worker"
    if any(p.text.strip() == heading_text for p in doc.paragraphs):
        return
    anchor = next(p for p in doc.paragraphs if p.text.startswith("5.4. Đối chiếu kết quả Spark với DuckDB"))
    heading = doc.add_paragraph(heading_text, style="Heading 3")
    paragraph = doc.add_paragraph(
        "Nhóm đặt hai tệp Yellow Taxi thật của NYC TLC (01/2019 và 02/2019) vào MinIO rồi chạy Spark 3.5.7 standalone trong Docker Compose: một master, hai worker, mỗi worker một executor core. Job đọc 14.745.987 chuyến có mã pickup zone và tổng hợp 263 zone. Đây là thử nghiệm bổ sung trên một máy vật lý; pipeline ETL 129 tháng vẫn là phiên Colab local[*] đã chạy trước đó.",
        style="Normal",
    )
    paragraph.paragraph_format.space_before = Pt(3)
    paragraph.paragraph_format.space_after = Pt(4)
    caption = add_caption(doc, "Bảng 5.2. Task và shuffle theo worker từ Spark event log")

    table = doc.add_table(rows=4, cols=5)
    set_table_black_white(table)
    headers = ["Worker", "TaskEnd", "Shuffle ghi\n(byte)", "Đọc từ worker khác\n(byte)", "Đọc cục bộ\n(byte)"]
    for index, value in enumerate(headers):
        set_cell_text(table.cell(0, index), value, bold=True, center=True)
    worker_rows = []
    for host, values in sorted(cluster["workers"].items()):
        executor = next(
            row["executor_id"]
            for row in cluster["stage_executor_metrics"]
            if row["host"] == host
        )
        worker_rows.append(
            [
                f"Executor {executor}\n{host}",
                fmt_int(int(values["tasks"])),
                fmt_int(int(values["shuffle_write_bytes"])),
                fmt_int(int(values["shuffle_remote_read_bytes"])),
                fmt_int(int(values["shuffle_local_read_bytes"])),
            ]
        )
    totals = cluster["totals"]
    worker_rows.append(
        [
            "Tổng",
            fmt_int(int(totals["tasks"])),
            fmt_int(int(totals["shuffle_write_bytes"])),
            fmt_int(int(totals["shuffle_remote_read_bytes"])),
            fmt_int(int(totals["shuffle_local_read_bytes"])),
        ]
    )
    for row_index, row in enumerate(worker_rows, 1):
        for col_index, value in enumerate(row):
            set_cell_text(table.cell(row_index, col_index), value, bold=row_index == 3, center=col_index > 0)
    widths = [1.25, 0.75, 1.35, 1.55, 1.25]
    for row in table.rows:
        for index, width in enumerate(widths):
            row.cells[index].width = Inches(width)

    interpretation = doc.add_paragraph(
        f"Event log ghi {fmt_int(int(totals['shuffle_remote_read_bytes']))} byte đọc shuffle từ worker khác (khoảng {totals['shuffle_remote_read_bytes'] / (1024 * 1024):.2f} MiB) và {fmt_int(int(totals['shuffle_write_bytes']))} byte shuffle ghi. Cả hai worker có task đọc và ghi; số liệu xác nhận trao đổi dữ liệu giữa hai worker container. Vì các container dùng chung một máy, phép thử không đo khả năng mở rộng trên nhiều máy vật lý.",
        style="Normal",
    )
    interpretation.paragraph_format.space_before = Pt(3)
    interpretation.paragraph_format.space_after = Pt(3)
    image_paragraph = doc.add_paragraph()
    image_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    image_paragraph.paragraph_format.space_before = Pt(3)
    image_paragraph.add_run().add_picture(str(CLUSTER_FIGURE), width=Inches(6.15))
    figure_caption = add_caption(
        doc,
        "Hình 5.7. Shuffle ghi, shuffle đọc từ worker khác và shuffle đọc cục bộ. Nguồn: Spark event log, application "
        + str(cluster["application_id"])
        + ".",
    )
    note = doc.add_paragraph(
        "Minh chứng chi tiết gồm kết quả job, physical plan, bảng tổng hợp task và event log tại Phụ lục A.",
        style="Normal",
    )
    for element in (heading, paragraph, caption, table, interpretation, image_paragraph, figure_caption, note):
        add_before(anchor, element)


def add_appendix_rows(doc) -> None:
    appendix = next(
        table
        for table in doc.tables
        if table.rows and table.cell(0, 0).text.strip() == "Tệp trong thư mục dự án"
    )
    existing = {row.cells[0].text.strip() for row in appendix.rows[1:]}
    rows = [
        (
            "evidence/spark_io/io-byte-results.csv và io-byte-results.json",
            "Spark Input Metrics của bốn cấu hình trên cùng Parquet 01/2019; có trạng thái PushedFilters và số dòng trả về.",
        ),
        (
            "evidence/spark_io/plan_nine-columns-month-pushdown.txt và plan_nine-columns-day-pushdown.txt",
            "Physical plan có điều kiện range trong PushedFilters cho phép lọc tháng và ngày.",
        ),
        (
            "evidence/spark_cluster/two_worker_shuffle_result.json và two_worker_shuffle_plan.txt",
            "Job Spark mẫu hai tháng TLC trên MinIO; kết quả 14.745.987 chuyến có zone, 263 zone tổng hợp và physical plan.",
        ),
        (
            "evidence/spark_cluster/two_worker_shuffle_metrics.json và two_worker_shuffle_stage_metrics.csv",
            "Tổng hợp task, shuffle write, shuffle remote read và local read từ SparkListenerTaskEnd.",
        ),
        (
            "evidence/spark_cluster/eventlogs/app-20261130011353-0006",
            "Event log gốc của thử nghiệm Spark hai worker; dùng để tái lập các số liệu shuffle trong Bảng 5.2 và Hình 5.7.",
        ),
        (
            "evidence/spark_cluster/spark-two-worker-metrics.png",
            "Biểu đồ dựng từ event log thật; hai worker là container Docker trên một máy vật lý.",
        ),
    ]
    for path, description in rows:
        if path in existing:
            continue
        row = appendix.add_row()
        set_cell_text(row.cells[0], path)
        set_cell_text(row.cells[1], description)


def update_pipeline_scope_notes(doc) -> None:
    big_data = next(
        p for p in doc.paragraphs if p.text.startswith("Khối lượng Big Data nằm ở bước ETL:")
    )
    set_paragraph_text(
        big_data,
        "Khối lượng Big Data nằm ở bước ETL: 129 tệp Parquet có 689.093.408 dòng vật lý, sau Tầng A còn 683.841.585 chuyến; bảng dự báo chỉ còn 129 quan sát tháng. Spark xử lý từng tệp và ghi checkpoint, không nạp toàn bộ chuyến vào Pandas. ETL toàn kỳ chạy local[*] trên một máy Colab. Job mẫu ở Mục 5.3.1 dùng hai worker container Docker trên cùng máy vật lý để kiểm tra shuffle; nhóm chưa đo cụm nhiều host.",
    )
    limitation = next(
        p for p in doc.paragraphs if p.text.startswith("Spark chạy local[*] trên một máy Colab.")
    )
    set_paragraph_text(
        limitation,
        "ETL 129 tháng chạy local[*] trên một máy Colab. Job mẫu Docker hai worker ở Mục 5.3.1 chạy trên cùng máy vật lý, nên chưa đánh giá scale-out nhiều máy. Tầng A còn chuyến có quãng đường bất thường và chưa có số đếm null theo từng trường.",
    )


def replace_cluster_chart(doc) -> None:
    caption_index = next(
        index
        for index, paragraph in enumerate(doc.paragraphs)
        if paragraph.text.startswith("Hình 5.7.")
    )
    image_paragraph = doc.paragraphs[caption_index - 1]
    blips = image_paragraph._p.xpath(".//a:blip")
    if not blips:
        raise ValueError("Hình 5.7 does not have an embedded image before its caption")
    relation_id = blips[0].get(qn("r:embed"))
    image_part = doc.part.related_parts[relation_id]
    image_part._blob = CLUSTER_FIGURE.read_bytes()


def main() -> None:
    io = json.loads(IO_RESULTS.read_text(encoding="utf-8"))
    cluster = json.loads(CLUSTER_METRICS.read_text(encoding="utf-8"))
    result = json.loads(CLUSTER_RESULT.read_text(encoding="utf-8"))
    if io["cases_completed"] != 4:
        raise ValueError("Expected all four Parquet I/O configurations")
    if not cluster["nontrivial_cross_worker_shuffle"] or cluster["worker_count_seen_in_task_events"] != 2:
        raise ValueError("Two-worker shuffle evidence is incomplete")
    if not CLUSTER_FIGURE.exists():
        raise FileNotFoundError(CLUSTER_FIGURE)

    doc = Document(REPORT)
    io_paragraph = next(
        (p for p in doc.paragraphs if p.text.startswith("Spark ghi PushedFilters")),
        None,
    )
    if io_paragraph is not None:
        set_paragraph_text(
            io_paragraph,
            "Spark 3.5.7 ghi hai điều kiện thời gian trong PushedFilters trên tệp TLC 01/2019. Bảng 5.1 so sánh Spark Input Metrics của bốn cấu hình đọc cùng tệp; kế hoạch và log từng cấu hình nằm ở Phụ lục A.",
        )
    throughput = next(p for p in doc.paragraphs if p.text.startswith("Hai tệp 03/2016 và 01/2019 đạt 272.318 dòng/giây"))
    set_paragraph_text(
        throughput,
        "Hai tệp 03/2016 và 01/2019 đạt 272.318 dòng/giây khi dữ liệu đã nằm trên SSD, từ lúc đọc đến khi ghi checkpoint. Đây là throughput của hai mẫu, không phải thời gian ETL 129 tháng. Phép đo I/O tách riêng trên cùng tệp 01/2019 và được trình bày ở Bảng 5.1.",
    )

    add_io_table(doc, io)
    add_cluster_section(doc, cluster, result)
    add_appendix_rows(doc)
    update_pipeline_scope_notes(doc)
    replace_cluster_chart(doc)
    doc.save(REPORT)
    print(f"Updated {REPORT}")
    print(
        f"I/O cases: {io['cases_completed']}; projection saving: "
        f"{io['projection_comparison']['bytes_difference']} bytes "
        f"({io['projection_comparison']['bytes_difference_pct_of_baseline']:.2f}%)"
    )
    print(
        f"Cluster: {cluster['worker_count_seen_in_task_events']} workers, "
        f"{cluster['totals']['shuffle_remote_read_bytes']} remote shuffle bytes, "
        f"{result['source_rows_with_pickup_zone']} rows, {result['aggregated_zone_count']} zones"
    )


if __name__ == "__main__":
    main()
