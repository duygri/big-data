"""Render a chart from the completed Spark event-log metrics."""

from __future__ import annotations

import json
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


ROOT = Path(__file__).resolve().parents[2]
METRICS = ROOT / "evidence/spark_cluster/two_worker_shuffle_metrics.json"
OUTPUT = ROOT / "evidence/spark_cluster/spark-two-worker-metrics.png"
WIDTH, HEIGHT = 1800, 980
LEFT, RIGHT = 430, 1570
BAR_TOP, BAR_BOTTOM = 310, 760
MIB = 1024 * 1024


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    candidates = [
        Path("C:/Windows/Fonts/segoeuib.ttf" if bold else "C:/Windows/Fonts/segoeui.ttf"),
        Path("C:/Windows/Fonts/arialbd.ttf" if bold else "C:/Windows/Fonts/arial.ttf"),
    ]
    for path in candidates:
        if path.exists():
            return ImageFont.truetype(str(path), size)
    return ImageFont.load_default()


def main() -> None:
    metrics = json.loads(METRICS.read_text(encoding="utf-8"))
    if metrics["worker_count_seen_in_task_events"] != 2:
        raise ValueError("Expected completed task events from both Spark workers")
    workers = metrics["workers"]
    stage_by_host = {
        row["host"]: row["executor_id"]
        for row in metrics["stage_executor_metrics"]
        if row["host"] in workers
    }
    fields = [
        ("shuffle_write_bytes", "Shuffle write", (45, 108, 170)),
        ("shuffle_remote_read_bytes", "Đọc shuffle từ worker kia", (226, 133, 58)),
        ("shuffle_local_read_bytes", "Đọc shuffle cục bộ", (65, 151, 121)),
    ]
    ordered = sorted(workers.items(), key=lambda item: item[0])

    image = Image.new("RGB", (WIDTH, HEIGHT), "white")
    draw = ImageDraw.Draw(image)
    title = font(48, True)
    subtitle = font(30)
    row_font = font(31, True)
    label_font = font(25)
    small_font = font(22)
    text_color = (34, 45, 60)
    muted = (83, 97, 113)
    grid = (223, 229, 235)

    draw.text((80, 46), "Spark standalone: shuffle trên hai worker", fill=text_color, font=title)
    draw.text(
        (80, 101),
        "Event log của job mẫu NYC TLC 2019-01 + 2019-02 · 14.745.987 chuyến có pickup zone · 263 zone tổng hợp",
        fill=muted,
        font=subtitle,
    )
    draw.text(
        (80, 143),
        f"Application {metrics['application_id']} · 1 master, 2 worker containers, 1 executor core/worker",
        fill=muted,
        font=small_font,
    )

    # Legend
    legend_x = LEFT
    for _, label, color in fields:
        draw.rounded_rectangle((legend_x, 205, legend_x + 23, 228), radius=4, fill=color)
        draw.text((legend_x + 34, 203), label, fill=text_color, font=label_font)
        legend_x += 365

    axis_max = 80
    chart_height = BAR_BOTTOM - BAR_TOP
    tick_step = 20
    for tick in range(0, axis_max + 1, tick_step):
        x = LEFT + (tick / axis_max) * (RIGHT - LEFT)
        draw.line((x, BAR_TOP, x, BAR_BOTTOM), fill=grid, width=2)
        draw.text((x - 12, BAR_BOTTOM + 12), str(tick), fill=muted, font=label_font)
    draw.text((RIGHT + 5, BAR_BOTTOM + 10), "MiB", fill=muted, font=label_font)

    group_height = chart_height // 2
    bar_height = 35
    offsets = [-48, 0, 48]
    for group_index, (host, worker) in enumerate(ordered):
        center = BAR_TOP + group_height * group_index + group_height // 2
        executor = stage_by_host.get(host, "?")
        draw.text((70, center - 42), f"Executor {executor}", fill=text_color, font=row_font)
        draw.text((70, center - 10), host, fill=muted, font=label_font)
        draw.text((70, center + 20), f"{worker['tasks']} task events", fill=muted, font=label_font)
        for offset, (field, _, color) in zip(offsets, fields):
            value = int(worker[field]) / MIB
            y0 = center + offset - bar_height // 2
            y1 = center + offset + bar_height // 2
            x1 = LEFT + (value / axis_max) * (RIGHT - LEFT)
            draw.rounded_rectangle((LEFT, y0, x1, y1), radius=7, fill=color)
            draw.text((x1 + 10, y0 + 5), f"{value:.2f}", fill=text_color, font=label_font)

    totals = metrics["totals"]
    total_remote_mib = totals["shuffle_remote_read_bytes"] / MIB
    total_write_mib = totals["shuffle_write_bytes"] / MIB
    total_local_mib = totals["shuffle_local_read_bytes"] / MIB
    draw.text(
        (80, 840),
        f"Tổng event log: ghi {total_write_mib:.2f} MiB · đọc từ worker khác {total_remote_mib:.2f} MiB · đọc cục bộ {total_local_mib:.2f} MiB",
        fill=text_color,
        font=subtitle,
    )
    draw.text(
        (80, 888),
        "Nguồn: SparkListenerTaskEnd trong event log. Hai worker là container Docker trên cùng một máy, không phải hai máy vật lý.",
        fill=muted,
        font=small_font,
    )

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    image.save(OUTPUT, format="PNG", optimize=True)
    print(OUTPUT)


if __name__ == "__main__":
    main()
