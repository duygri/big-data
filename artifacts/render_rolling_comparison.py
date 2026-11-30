"""Render a PNG comparison from the project's actual 36-month backtest CSV."""

from __future__ import annotations

import csv
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "artifacts/rolling-seasonal-naive-comparison.csv"
OUTPUT = ROOT / "artifacts/rolling-seasonal-naive-comparison.png"

WIDTH, HEIGHT = 1800, 900
LEFT, RIGHT, TOP, BOTTOM = 110, 1690, 190, 740
Y_MIN, Y_MAX = 10.0, 36.0

COLORS = {
    "actual": (28, 49, 78),
    "frozen": (195, 74, 65),
    "rolling": (34, 137, 115),
    "grid": (220, 226, 234),
    "axis": (67, 78, 92),
    "text": (35, 45, 58),
}


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    candidates = [
        Path("C:/Windows/Fonts/arialbd.ttf" if bold else "C:/Windows/Fonts/arial.ttf"),
        Path("C:/Windows/Fonts/segoeui.ttf"),
    ]
    for path in candidates:
        if path.exists():
            return ImageFont.truetype(str(path), size)
    return ImageFont.load_default()


def main() -> None:
    with SOURCE.open("r", newline="", encoding="utf-8-sig") as source:
        rows = list(csv.DictReader(source))
    if len(rows) != 36:
        raise ValueError(f"Expected 36 real holdout rows, found {len(rows)}")

    image = Image.new("RGB", (WIDTH, HEIGHT), "white")
    draw = ImageDraw.Draw(image)
    title_font, subtitle_font = font(32, True), font(19)
    label_font, small_font = font(17), font(14)
    draw.text((LEFT, 42), "Doanh thu bình quân trên chuyến: thực tế và Seasonal Naive", fill=COLORS["text"], font=title_font)
    draw.text((LEFT, 92), "Kỳ kiểm định 36 tháng · Rolling cập nhật sau mỗi tháng có actual", fill=COLORS["axis"], font=subtitle_font)

    def x_at(index: float) -> float:
        return LEFT + index * (RIGHT - LEFT) / (len(rows) - 1)

    def y_at(value: float) -> float:
        return BOTTOM - (value - Y_MIN) * (BOTTOM - TOP) / (Y_MAX - Y_MIN)

    # Highlight the three review-flag months from the original open-loop forecast.
    highlight_start, highlight_end = 24, 26
    x0 = x_at(highlight_start) - 12
    x1 = x_at(highlight_end) + 12
    draw.rectangle((x0, TOP, x1, BOTTOM), fill=(250, 240, 226))

    for tick in range(10, 37, 5):
        y = y_at(tick)
        draw.line((LEFT, y, RIGHT, y), fill=COLORS["grid"], width=2)
        draw.text((LEFT - 62, y - 12), f"${tick}", fill=COLORS["axis"], font=label_font)
    draw.line((LEFT, TOP, LEFT, BOTTOM), fill=COLORS["axis"], width=2)
    draw.line((LEFT, BOTTOM, RIGHT, BOTTOM), fill=COLORS["axis"], width=2)

    for i, row in enumerate(rows):
        if i % 3 == 0:
            month = row["month"]
            label = f"{month[5:7]}/{month[2:4]}"
            draw.text((x_at(i) - 25, BOTTOM + 18), label, fill=COLORS["axis"], font=small_font)

    def points(field: str) -> list[tuple[float, float]]:
        return [(x_at(i), y_at(float(row[field]))) for i, row in enumerate(rows)]

    series = [
        ("actual_usd_per_trip", COLORS["actual"], 4),
        ("frozen_seasonal_naive_usd_per_trip", COLORS["frozen"], 3),
        ("rolling_seasonal_naive_usd_per_trip", COLORS["rolling"], 3),
    ]
    for field, color, width in series:
        pts = points(field)
        draw.line(pts, fill=color, width=width, joint="curve")
        for x, y in pts:
            draw.ellipse((x - 3, y - 3, x + 3, y + 3), fill=color)

    # Compact legend.
    legend_y = 145
    legend_items = [
        ("Thực tế", COLORS["actual"]),
        ("Seasonal Naive cố định", COLORS["frozen"]),
        ("Rolling Seasonal Naive", COLORS["rolling"]),
    ]
    cursor = LEFT
    for text, color in legend_items:
        draw.line((cursor, legend_y + 10, cursor + 36, legend_y + 10), fill=color, width=4)
        draw.text((cursor + 46, legend_y - 2), text, fill=COLORS["text"], font=label_font)
        cursor += 390

    draw.text((x0 + 8, TOP + 8), "10–12/2025", fill=(135, 83, 45), font=small_font)
    draw.text((LEFT, HEIGHT - 60), "USD/chuyến · Vùng tô màu là ba tháng bị gắn cờ trong dự báo cố định.", fill=COLORS["axis"], font=small_font)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    image.save(OUTPUT, format="PNG", optimize=True)
    print(OUTPUT)


if __name__ == "__main__":
    main()
