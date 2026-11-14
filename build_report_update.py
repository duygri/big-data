from pathlib import Path
from docx import Document
from docx.shared import Inches, Pt
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.section import WD_ORIENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.text.paragraph import Paragraph

ROOT = Path(__file__).resolve().parent
SRC = ROOT / 'artifacts' / 'drive_report_source.docx'
OUT = ROOT / 'DoAn_NhomXX_Processing_Analytics.docx'


def hyperlink(paragraph, label, url):
    part = paragraph.part
    rid = part.relate_to(url, 'http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink', is_external=True)
    link = OxmlElement('w:hyperlink')
    link.set(qn('r:id'), rid)
    run = OxmlElement('w:r')
    props = OxmlElement('w:rPr')
    color = OxmlElement('w:color'); color.set(qn('w:val'), '0563C1'); props.append(color)
    underline = OxmlElement('w:u'); underline.set(qn('w:val'), 'single'); props.append(underline)
    run.append(props)
    text = OxmlElement('w:t'); text.text = label; run.append(text)
    link.append(run)
    paragraph._p.append(link)


def insert_after(anchor, text='', style='Normal'):
    node = OxmlElement('w:p')
    anchor._p.addnext(node)
    p = Paragraph(node, anchor._parent)
    p.style = style
    if text:
        p.add_run(text)
    return p


def set_text(p, text):
    p.clear()
    p.add_run(text)


def add_figure(doc, path, heading, note, number, width):
    h = doc.add_heading(heading, level=2)
    h.paragraph_format.page_break_before = True
    h.paragraph_format.keep_with_next = True
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.space_after = Pt(3)
    p.paragraph_format.keep_with_next = True
    p.add_run().add_picture(str(path), width=Inches(width))
    cap = doc.add_paragraph(style='Caption')
    cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
    cap.paragraph_format.keep_with_next = True
    cap.add_run(f'Hình {number}. {heading}')
    pnote = doc.add_paragraph(note)
    pnote.paragraph_format.space_after = Pt(4)


doc = Document(SRC)
paras = list(doc.paragraphs)

# Add source details to Section 1 without rebuilding the existing report.
count_para = next(p for p in paras if 'Tổng dòng vật lý' in p.text and 'Số chuyến hợp lệ' in p.text)
anchor = count_para
p = insert_after(anchor, 'Nguồn dữ liệu', 'Heading 2'); anchor = p
p = insert_after(anchor, '', 'Normal'); p.add_run('Nguồn chuyến Yellow Taxi: '); hyperlink(p, 'NYC TLC Trip Record Data', 'https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page'); p.add_run('. Dữ liệu được tải/kiểm chứng ngày 2026-11-13; phạm vi 129 tháng từ 2016-01 đến 2026-09. Từ điển trường: '); hyperlink(p, 'Yellow Taxi Trip Records Data Dictionary', 'https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf'); anchor = p
p = insert_after(anchor, 'Sau chuẩn hóa, pipeline giữ chín trường: pickup/dropoff datetime (thời điểm bắt đầu/kết thúc đồng hồ tính cước), passenger_count (số khách do nhà cung cấp báo cáo), trip_distance (mile), pulocationid (Taxi Zone đón), payment_type (mã thanh toán; 1 thẻ, 2 tiền mặt), fare_amount (cước USD), tip_amount (tip USD; TLC ghi nhận tip thẻ), total_amount (tổng tính cho khách USD, không gồm tip tiền mặt).', 'Normal'); anchor = p
p = insert_after(anchor, '', 'Normal'); p.add_run('Bảng tra cứu zone: '); hyperlink(p, 'taxi_zone_lookup.csv', 'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv'); p.add_run('. Tải ngày 2026-11-13; 265 dòng, các trường LocationID, Borough, Zone, service_zone; nối LocationID với pulocationid. Phạm vi chỉ gồm NYC Yellow Taxi, không gồm Green Taxi, FHV/HVFHV, Uber hoặc Lyft.'); anchor = p
p = insert_after(anchor, 'TLC lưu ý dữ liệu do nhà cung cấp công nghệ gửi và không bảo đảm mọi trường luôn đầy đủ/chính xác; kết quả được diễn giải trong phạm vi nguồn Yellow Taxi và các kiểm định chất lượng của dự án.', 'Normal'); anchor = p

# Make the single-node topology and measured data facts explicit in the existing seven sections.
for p in doc.paragraphs:
    if 'Pandas, Statsmodels và Prophet xử lý chuỗi thời gian' in p.text:
        set_text(p, 'PySpark xử lý chuẩn hóa lược đồ, lọc khoảng thời gian, bộ lọc hai tầng và tổng hợp theo tháng. Spark chạy local[*] trên một node Colab, không phải cụm phân tán thật. Pandas, Statsmodels và Prophet xử lý chuỗi thời gian 129 điểm sau tổng hợp.')
    elif 'Các kiểm tra dữ liệu được trình bày theo số liệu quan sát' in p.text:
        set_text(p, 'Các kiểm tra dữ liệu được trình bày theo số liệu quan sát; bộ lọc không được thay đổi để ép kết quả đạt ngưỡng mong muốn. Tổng dòng vật lý là 689,093,408; sau Tầng A còn 683,841,585 chuyến hợp lệ. Tháng 04/2020 giảm 96.83037% so với 04/2019. Tỷ lệ loại Tầng A cao nhất là 9.50890% trong 2025-11 (397,607/4,181,420); checkpoint chỉ lưu tổng loại, nên nguyên nhân cụ thể chưa xác định. Fare/total không hợp lệ, total_amount >= 1000 hoặc trip_distance âm là các khả năng cần audit lại, chưa thể quy kết điều kiện nào.')
    elif 'Dùng đẩy điều kiện lọc khoảng thời gian xuống Parquet' in p.text:
        set_text(p, 'Spark 4.0.5 explain(mode="formatted") trên file 2019-01 cho thấy PushedFilters gồm IsNotNull, GreaterThanOrEqual và LessThan trên tpep_pickup_datetime ở cả cách lọc hiện tại và ứng viên lọc cột nguồn trước cast. Physical plan được lưu tại artifacts/spark_month_filter_explain_2019_01.txt. Đây là bằng chứng kế hoạch lọc; chưa đo Row Group bị bỏ qua hoặc lượng I/O thực tế.')
    elif 'Nhóm cần chụp ảnh Spark UI trong phiên chạy thực tế' in p.text:
        set_text(p, 'Ngày 2026-11-14, preflight một tháng chạy trên Spark 4.0.5: Job 4 cho 2016-01 thành công trong 30 giây, 1 stage và 130.8 MiB input. Stages ghi nhận 19 completed / 11 skipped; Stage 23 có 258 records, 3.9 KiB shuffle read và 4.0 KiB shuffle write. Trang Executors/Memory ghi 2 cores, 37 completed tasks, 2.3 GiB input, 15.6 KiB shuffle read, 10.6 KiB shuffle write, storage memory 879.6 KiB / 2.2 GiB. Đã xem đủ các trang DAG, Stages, Shuffle, Memory trong phiên; các ảnh chưa được lưu thành tệp hoặc đưa vào phụ lục, vì vậy Task 6.1 còn mở.')
    elif 'Tổng doanh thu được suy ra bằng tích hai dự báo điểm' in p.text:
        set_text(p, 'Chọn mô hình riêng cho số chuyến và doanh thu trên chuyến theo MAPE. Tổng doanh thu được suy ra bằng tích hai dự báo điểm. Revenue_per_trip danh nghĩa tăng khoảng gấp đôi trong lịch sử (15.64 USD ở 2016-01 lên 32.37 USD ở 2026-09), nhưng Seasonal Naive được chọn theo quy tắc ADR-08 và lặp lại 12 tháng cuối, nên dự báo gần phẳng quanh 30 USD; mô hình không ngoại suy xu hướng tăng dài hạn.')
    elif 'Khoảng tin cậy của offset có điều kiện trên hệ số ước lượng' in p.text:
        set_text(p, p.text + ' Dự báo n_trips đến 2029-09 khoảng 3.92 triệu, với CI 95% khoảng 1.54–6.97 triệu. CI rộng khiến dự báo ba năm nên được hiểu là kịch bản, không phải con số chắc chắn.')

# Add report appendices. Each figure starts on a fresh page for legibility.
for sec in doc.sections:
    old_w, old_h = sec.page_width, sec.page_height
    sec.orientation = WD_ORIENT.LANDSCAPE
    sec.page_width, sec.page_height = old_h, old_w
    sec.left_margin = Inches(0.5)
    sec.right_margin = Inches(0.5)
    sec.top_margin = Inches(0.5)
    sec.bottom_margin = Inches(0.5)

# Existing analytics tables contain up to ten forecast columns. Use the
# landscape page width and a compact table font so values do not wrap mid-number.
table_width = 10.0
for table in doc.tables:
    table.autofit = False
    cell_width = table_width / len(table.columns)
    for column in table.columns:
        column.width = Inches(cell_width)
    for row in table.rows:
        for cell in row.cells:
            cell.width = Inches(cell_width)
            for para in cell.paragraphs:
                for run in para.runs:
                    run.font.size = Pt(7.5)

sec = doc.sections[0]
width = min(8.2, sec.page_width.inches - sec.left_margin.inches - sec.right_margin.inches - 0.1)

h = doc.add_heading('Phụ lục A. Sơ đồ luồng xử lý', level=1)
h.paragraph_format.page_break_before = True
p = doc.add_paragraph('Sơ đồ mô tả luồng batch theo tháng từ dữ liệu TLC qua Spark local[*], checkpoint Drive, phân tích và dự báo. Mã Mermaid đã được dán và preview trên Mermaid Live ngày 2026-11-14; ảnh dưới đây được dựng từ cùng luồng và lưu cùng artifacts của dự án.')
p.paragraph_format.keep_with_next = True
p = doc.add_paragraph(); p.alignment = WD_ALIGN_PARAGRAPH.CENTER
p.add_run().add_picture(str(ROOT / 'artifacts' / 'data_flow.png'), width=Inches(width))
cap = doc.add_paragraph('Sơ đồ A1. Pipeline 129 tháng và nhánh phân tích/dự báo.', style='Caption'); cap.alignment = WD_ALIGN_PARAGRAPH.CENTER

figures = [
 ('Số chuyến hợp lệ n_trips theo tháng', 'artifacts/monthly-n-trips.png', 'Yellow Taxi, 2016-01–2026-09; chuỗi 129 tháng lấy từ checkpoint/master.'),
 ('Doanh thu danh nghĩa trên mỗi chuyến', 'artifacts/monthly-revenue-per-trip.png', 'USD/chuyến, total_amount chia n_trips; chưa điều chỉnh lạm phát. Seasonal Naive được chọn theo ADR-08 và dự báo gần phẳng quanh 30 USD.'),
 ('Phân bố 24 giờ: ngày thường và cuối tuần', 'artifacts/hourly-weekday-weekend.png', 'Số chuyến Tầng B trung bình theo ngày lịch cùng loại; cuối tuần gồm thứ Bảy và Chủ nhật.'),
 ('Top 10 pickup taxi zone', 'artifacts/top-10-pickup-zones.png', 'Mẫu số là 573,279,741 chuyến có pickup zone hợp lệ trong 2016-07–2026-09; các tháng trước 2016-07 thiếu pickup zone đầy đủ.'),
 ('Tỷ lệ tip thẻ theo năm', 'artifacts/annual-card-tip-rate.png', 'sum(tip_amount) / sum(fare_amount), payment_type = 1 trên tập Tầng B; năm 2026 chỉ gồm tháng 01–09.'),
 ('Dự báo 36 tháng và CI 95%', 'artifacts/forecast-36-months-with-ci.png', 'Chân trời 2026-10–2029-09. CI 95% áp dụng cho n_trips và revenue_per_trip; total_revenue là tích hai point forecast, không có CI riêng. CI của n_trips rộng tới 2029 nên đây là kịch bản.'),
 ('Histogram trip_distance trước và sau làm sạch', 'artifacts/cleaning-trip-distance-2019-01.png', 'Yellow Taxi 2019-01, trước Tầng A 7,696,080 dòng và sau Tầng A 7,686,278 dòng. Histogram chuẩn hóa trong cửa sổ [-5, 50) mile; giá trị ngoài cửa sổ vẫn được giữ trong thống kê đầy đủ.'),
]
for i,(heading,path,note) in enumerate(figures, start=1):
    figure_width = 6.5 if i == 6 else width
    add_figure(doc, ROOT / path, heading, note, i, figure_width)

# Evidence and limitation note keeps the draft honest until the UI images are archived.
h = doc.add_heading('Phụ lục C. Minh chứng Spark và giới hạn thực nghiệm', level=1)
h.paragraph_format.page_break_before = True
items = [
    'Predicate pushdown: explain 2019-01 hiển thị PushedFilters cho bộ lọc khoảng tháng trên cột timestamp nguồn ở cả kế hoạch hiện tại và ứng viên lọc trước cast; file đầy đủ là artifacts/spark_month_filter_explain_2019_01.txt.',
    'Ảnh Spark UI: DAG, Stages, Shuffle và Memory đã được quan sát trong phiên preflight 2026-11-14 nhưng chưa được lưu thành tệp trong workspace; phụ lục ảnh còn thiếu, nên Task 6.1 và nghiệm thu Task 6.2 vẫn mở.',
    'Phạm vi hạ tầng: Spark chạy local[*] trên một node Colab; kết quả không chứng minh hiệu năng trên cụm phân tán.',
    'Phạm vi dữ liệu: chỉ Yellow Taxi NYC, không đại diện toàn bộ taxi, xe công nghệ hoặc nhu cầu di chuyển của thành phố.',
    'Mô hình: Seasonal Naive thắng backtest cho revenue_per_trip và được giữ theo ADR-08; đường dự báo gần phẳng không có nghĩa xu hướng lịch sử đã dừng.',
    'Bất định: CI 95% của n_trips mở rộng đáng kể tới 2029; dự báo ba năm là kịch bản, không phải giá trị chắc chắn.',
    'Tháng có tỷ lệ loại Tầng A cao nhất: 2025-11, 9.50890%; checkpoint hiện chỉ có tổng dòng loại, vì vậy các điều kiện fare/total không hợp lệ, tổng tiền từ 1000 USD hoặc trip_distance âm chỉ là các nguyên nhân khả dĩ, chưa được kiểm chứng theo từng điều kiện.',
]
for item in items:
    p = doc.add_paragraph(item, style='List Bullet')

# Footer note on source run date and reproducibility.
doc.add_paragraph('Số liệu toàn kỳ trong bảng và biểu đồ dựa trên runtime_summary.txt của lần chạy Colab 2026-11-13. Phiên 2026-11-14 chỉ xác nhận preflight một tháng và Spark UI; không thay thế lần chạy lại toàn pipeline.', style='Normal')
doc.save(OUT)
print(OUT.resolve(), OUT.stat().st_size, 'paragraphs', len(doc.paragraphs), 'tables', len(doc.tables), 'images', len(doc.inline_shapes))
