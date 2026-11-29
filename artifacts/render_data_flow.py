"""Render the project's seven-stage NYC TLC pipeline diagram as PNG and SVG."""

from __future__ import annotations

from html import escape
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


ROOT = Path(__file__).resolve().parent
PNG_OUT = ROOT / "data_flow.png"
SVG_OUT = ROOT / "data_flow.svg"
WIDTH, HEIGHT = 1900, 1000
BOX_W, BOX_H = 410, 230
TOP_Y, BOTTOM_Y = 220, 600
LEFTS = [55, 515, 975, 1435]
INK = "#17243a"
MUTED = "#526273"
ARROW = "#526273"
FONT_REGULAR = r"C:\Windows\Fonts\arial.ttf"
FONT_BOLD = r"C:\Windows\Fonts\arialbd.ttf"

NODES = [
    {"x": LEFTS[0], "y": TOP_Y, "stage": "1 · SOURCES / NGUỒN", "title": "NYC TLC Yellow Taxi", "lines": ["129 tháng · 2016-01 đến 2026-09", "Taxi Zone Lookup"], "color": "#2457a7"},
    {"x": LEFTS[1], "y": TOP_Y, "stage": "2 · INGESTION / NẠP", "title": "Thu thập theo tháng", "lines": ["Parquet từ nguồn TLC chính thức", "SHA-256 và thời điểm cho lần nạp mới", "được ghi trong manifest checkpoint"], "color": "#2874b5"},
    {"x": LEFTS[2], "y": TOP_Y, "stage": "3 · STORAGE / LƯU TRỮ", "title": "Vùng tạm trên Colab", "lines": ["Raw Parquet trên SSD Colab", "Xóa sau khi xử lý", "Không giữ trong đầu ra dự án"], "color": "#b17916"},
    {"x": LEFTS[3], "y": TOP_Y, "stage": "4 · PROCESSING / XỬ LÝ", "title": "PySpark theo lô", "lines": ["Chuẩn hóa schema · lọc tầng A/B", "Tổng hợp theo tháng", "local[*] trên một runtime Colab"], "color": "#1f7a53"},
    {"x": LEFTS[3], "y": BOTTOM_Y, "stage": "3 · STORAGE / LƯU TRỮ", "title": "Drive và các lớp dữ liệu", "lines": ["Checkpoint JSON theo tháng · master", "Bronze manifest · Silver master", "Gold phân tích · mô hình · quyết định"], "color": "#b17916"},
    {"x": LEFTS[2], "y": BOTTOM_Y, "stage": "5 · ANALYTICS / PHÂN TÍCH", "title": "Phân tích và dự báo", "lines": ["Tip thẻ · hoạt động theo giờ · pickup zone", "Backtest 36 tháng", "Forecast 36 tháng"], "color": "#6541a5"},
    {"x": LEFTS[1], "y": BOTTOM_Y, "stage": "6 · PRESENTATION / TRÌNH BÀY", "title": "Dashboard offline", "lines": ["HTML tự chứa từ CSV thật", "Biểu đồ và so sánh theo tháng", "Hàng đợi rà soát và nguồn"], "color": "#16818b"},
    {"x": LEFTS[0], "y": BOTTOM_Y, "stage": "7 · DECISION / ACTION", "title": "Người phụ trách rà soát", "lines": ["P95 hiệu chỉnh từ 24 tháng đầu", "Rà 12 tháng kiểm định cuối", "Dự báo tương lai chờ actual"], "color": "#bd6041"},
]


def font(size: int, bold: bool = False):
    try:
        return ImageFont.truetype(FONT_BOLD if bold else FONT_REGULAR, size)
    except OSError:
        return ImageFont.load_default()


def svg_node(node: dict[str, object]) -> str:
    x, y = int(node["x"]), int(node["y"])
    color = str(node["color"])
    parts = [
        f'<rect x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="18" fill="#ffffff" stroke="{color}" stroke-width="3"/>',
        f'<text x="{x + 22}" y="{y + 34}" fill="{color}" font-size="16" font-weight="700">{escape(str(node["stage"]))}</text>',
        f'<text x="{x + 22}" y="{y + 82}" fill="{INK}" font-size="25" font-weight="700">{escape(str(node["title"]))}</text>',
    ]
    for index, line in enumerate(node["lines"]):
        parts.append(
            f'<text x="{x + 22}" y="{y + 124 + index * 29}" fill="{MUTED}" font-size="17">{escape(str(line))}</text>'
        )
    return "\n".join(parts)


def svg_arrow(x1: int, y1: int, x2: int, y2: int) -> str:
    return (
        f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{ARROW}" stroke-width="3" '
        'marker-end="url(#arrow)"/>'
    )


def render_svg() -> str:
    pieces = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" viewBox="0 0 {WIDTH} {HEIGHT}">',
        '<defs><marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="5" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#526273"/></marker></defs>',
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#f8fafc"/>',
        f'<text x="55" y="70" fill="{INK}" font-size="34" font-family="Arial" font-weight="700">Pipeline NYC TLC từ nguồn đến rà soát</text>',
        f'<text x="55" y="112" fill="{MUTED}" font-size="19" font-family="Arial">Bảy giai đoạn theo đề án; Storage gồm raw tạm và kết quả bền vững trên Drive.</text>',
        svg_arrow(LEFTS[0] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[1], TOP_Y + BOX_H // 2),
        svg_arrow(LEFTS[1] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[2], TOP_Y + BOX_H // 2),
        svg_arrow(LEFTS[2] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[3], TOP_Y + BOX_H // 2),
        svg_arrow(LEFTS[3] + BOX_W // 2, TOP_Y + BOX_H, LEFTS[3] + BOX_W // 2, BOTTOM_Y),
        svg_arrow(LEFTS[3], BOTTOM_Y + BOX_H // 2, LEFTS[2] + BOX_W, BOTTOM_Y + BOX_H // 2),
        svg_arrow(LEFTS[2], BOTTOM_Y + BOX_H // 2, LEFTS[1] + BOX_W, BOTTOM_Y + BOX_H // 2),
        svg_arrow(LEFTS[1], BOTTOM_Y + BOX_H // 2, LEFTS[0] + BOX_W, BOTTOM_Y + BOX_H // 2),
    ]
    pieces.extend(svg_node(node) for node in NODES)
    pieces.extend([
        f'<text x="55" y="940" fill="{MUTED}" font-size="16" font-family="Arial">Checkpoint lịch sử thiếu hash/thời điểm được để trống. Forecast tương lai chưa có actual; hành động trong hàng đợi cần người phụ trách xem xét.</text>',
        '</svg>',
    ])
    return "\n".join(pieces)


def render_png() -> None:
    image = Image.new("RGB", (WIDTH, HEIGHT), "#f8fafc")
    draw = ImageDraw.Draw(image)
    draw.text((55, 34), "Pipeline NYC TLC từ nguồn đến rà soát", font=font(34, True), fill=INK)
    draw.text((55, 87), "Bảy giai đoạn theo đề án; Storage gồm raw tạm và kết quả bền vững trên Drive.", font=font(19), fill=MUTED)

    def arrow(x1: int, y1: int, x2: int, y2: int) -> None:
        draw.line((x1, y1, x2, y2), fill=ARROW, width=4)
        if y1 == y2:
            direction = 1 if x2 > x1 else -1
            tip = (x2, y2)
            left = (x2 - direction * 13, y2 - 9)
            right = (x2 - direction * 13, y2 + 9)
        else:
            direction = 1 if y2 > y1 else -1
            tip = (x2, y2)
            left = (x2 - 9, y2 - direction * 13)
            right = (x2 + 9, y2 - direction * 13)
        draw.polygon((tip, left, right), fill=ARROW)

    arrow(LEFTS[0] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[1], TOP_Y + BOX_H // 2)
    arrow(LEFTS[1] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[2], TOP_Y + BOX_H // 2)
    arrow(LEFTS[2] + BOX_W, TOP_Y + BOX_H // 2, LEFTS[3], TOP_Y + BOX_H // 2)
    arrow(LEFTS[3] + BOX_W // 2, TOP_Y + BOX_H, LEFTS[3] + BOX_W // 2, BOTTOM_Y)
    arrow(LEFTS[3], BOTTOM_Y + BOX_H // 2, LEFTS[2] + BOX_W, BOTTOM_Y + BOX_H // 2)
    arrow(LEFTS[2], BOTTOM_Y + BOX_H // 2, LEFTS[1] + BOX_W, BOTTOM_Y + BOX_H // 2)
    arrow(LEFTS[1], BOTTOM_Y + BOX_H // 2, LEFTS[0] + BOX_W, BOTTOM_Y + BOX_H // 2)

    for node in NODES:
        x, y, color = int(node["x"]), int(node["y"]), str(node["color"])
        draw.rounded_rectangle((x, y, x + BOX_W, y + BOX_H), radius=18, fill="#ffffff", outline=color, width=3)
        draw.text((x + 22, y + 18), str(node["stage"]), font=font(16, True), fill=color)
        draw.text((x + 22, y + 56), str(node["title"]), font=font(24, True), fill=INK)
        for index, line in enumerate(node["lines"]):
            draw.text((x + 22, y + 112 + index * 29), str(line), font=font(17), fill=MUTED)

    draw.text((55, 940), "Checkpoint lịch sử thiếu hash/thời điểm được để trống. Forecast tương lai chưa có actual; hành động trong hàng đợi cần người phụ trách xem xét.", font=font(16), fill=MUTED)
    image.save(PNG_OUT, optimize=True)


def main() -> None:
    SVG_OUT.write_text(render_svg(), encoding="utf-8")
    render_png()
    print(f"Rendered {PNG_OUT} and {SVG_OUT} ({WIDTH}x{HEIGHT}).")


if __name__ == "__main__":
    main()
