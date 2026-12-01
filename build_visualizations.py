"""Build the Task 5.3 chart set from the completed monthly checkpoints."""

from __future__ import annotations

import argparse
import calendar
import json
import shutil
from collections import Counter, defaultdict
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import FuncFormatter


FIRST_MONTH = pd.Timestamp("2016-01-01")
LAST_MONTH = pd.Timestamp("2026-09-01")
COVID_START = pd.Timestamp("2020-03-01")
COVID_END = pd.Timestamp("2021-07-01")
CONGESTION_START = pd.Timestamp("2025-01-01")


def load_inputs(args):
    expected_months = pd.date_range(FIRST_MONTH, LAST_MONTH, freq="MS")
    checkpoints = {}
    for month in expected_months:
        key = month.strftime("%Y_%m")
        path = args.checkpoint_dir / f"checkpoint_{key}.json"
        if not path.is_file():
            raise FileNotFoundError(f"Missing checkpoint: {path}")
        checkpoints[month] = json.loads(path.read_text(encoding="utf-8"))

    master = pd.read_csv(args.master_csv, parse_dates=["ds"]).sort_values("ds")
    forecast = pd.read_csv(args.forecast_csv, parse_dates=["ds"]).sort_values("ds")
    if len(master) != len(expected_months):
        raise ValueError(f"Expected 129 master rows, received {len(master)}.")
    if len(forecast) != 36:
        raise ValueError(f"Expected 36 forecast rows, received {len(forecast)}.")
    if not master["ds"].reset_index(drop=True).equals(pd.Series(expected_months, name="ds")):
        raise ValueError("Master months are not the expected 2016-01 to 2026-09 sequence.")
    return expected_months, checkpoints, master, forecast


def analytics_from_checkpoints(expected_months, checkpoints, zone_lookup):
    hourly_counts = np.zeros((2, 24), dtype=np.int64)
    service_days = np.zeros(2, dtype=np.int64)
    zone_totals = Counter()
    annual_card = defaultdict(lambda: {"n_card": 0, "tip": 0.0, "fare": 0.0})

    for month in expected_months:
        checkpoint = checkpoints[month]
        behavioral = checkpoint["tier_b_behavioral"]

        month_days = pd.date_range(month, periods=calendar.monthrange(month.year, month.month)[1], freq="D")
        for day in month_days:
            service_days[int(day.weekday() >= 5)] += 1

        for row in behavioral["hourly_weekend_dist"]:
            day_type = int(row["is_weekend"])
            hour = int(row["hour"])
            if day_type not in (0, 1) or hour not in range(24):
                raise ValueError(f"Invalid hour/day-type bucket in checkpoint {month:%Y-%m}.")
            hourly_counts[day_type, hour] += int(row["count"])

        # Task 3.1 excludes early months with incomplete pickup-zone coverage.
        if month >= pd.Timestamp("2016-07-01"):
            for zone_id, count in behavioral["zone_counts"].items():
                try:
                    zone_totals[int(zone_id)] += int(count)
                except (TypeError, ValueError):
                    continue

        card = behavioral["card_tips"]
        yearly = annual_card[month.year]
        yearly["n_card"] += int(card.get("n_card") or 0)
        yearly["tip"] += float(card.get("sum_tip_card") or 0.0)
        yearly["fare"] += float(card.get("sum_fare_card") or 0.0)

    hourly_rows = []
    for day_type in (0, 1):
        for hour in range(24):
            hourly_rows.append({
                "hour": hour,
                "day_type": "Cuối tuần (T7–CN)" if day_type else "Ngày thường (T2–T6)",
                "tier_b_trips": int(hourly_counts[day_type, hour]),
                "calendar_days": int(service_days[day_type]),
                "trips_per_day": hourly_counts[day_type, hour] / service_days[day_type],
            })
    hourly = pd.DataFrame(hourly_rows)

    lookup = zone_lookup.copy()
    lookup["LocationID"] = pd.to_numeric(lookup["LocationID"], errors="coerce").astype("Int64")
    lookup = lookup.rename(columns={"LocationID": "pulocationid"})
    zone_rows = pd.DataFrame(
        [{"pulocationid": zone_id, "trips": count} for zone_id, count in zone_totals.items()]
    )
    zone_denominator = int(zone_rows["trips"].sum()) if not zone_rows.empty else 0
    zone_rows = zone_rows.merge(
        lookup[["pulocationid", "Borough", "Zone"]],
        on="pulocationid",
        how="left",
    )
    if zone_denominator:
        zone_rows["share_pct"] = zone_rows["trips"] / zone_denominator * 100
    else:
        zone_rows["share_pct"] = 0.0
    zone_rows["zone_label"] = zone_rows.apply(
        lambda row: (
            f"{row['Zone']} — {row['Borough']}"
            if pd.notna(row["Zone"])
            else f"Zone ID {int(row['pulocationid'])}"
        ),
        axis=1,
    )
    top_zones = zone_rows.nlargest(10, "trips").sort_values("trips", ascending=False)

    annual_rows = []
    for year, values in sorted(annual_card.items()):
        annual_rows.append({
            "year": year,
            "n_card": values["n_card"],
            "sum_tip_card": values["tip"],
            "sum_fare_card": values["fare"],
            "tip_rate_pct": values["tip"] / values["fare"] * 100 if values["fare"] else np.nan,
        })
    annual_tips = pd.DataFrame(annual_rows)
    return hourly, top_zones, annual_tips, zone_denominator


def add_time_axis(ax, start, end):
    ax.set_xlim(start, end)
    ax.xaxis.set_major_locator(mdates.YearLocator(2))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.grid(axis="y", color="#d9dee7", linewidth=0.7, alpha=0.8)
    ax.set_axisbelow(True)


def mark_context(ax):
    ax.axvspan(
        COVID_START,
        COVID_END,
        color="#9aa4b2",
        alpha=0.14,
        label="COVID shock window",
        zorder=0,
    )
    ax.axvline(
        CONGESTION_START,
        color="#7a5195",
        linestyle="--",
        linewidth=1.4,
        label="Congestion fee starts",
    )


def plot_monthly_trips(master, output):
    fig, ax = plt.subplots(figsize=(11.5, 5.8))
    ax.plot(master["ds"], master["n_trips"], color="#2166ac", linewidth=1.8)
    mark_context(ax)
    ax.set_title("NYC Yellow Taxi — Số chuyến hợp lệ theo tháng", loc="left", weight="semibold")
    ax.set_xlabel("Tháng đón khách")
    ax.set_ylabel("Số chuyến Tầng A")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value / 1e6:.0f}M"))
    add_time_axis(ax, FIRST_MONTH, LAST_MONTH)
    ax.legend(frameon=False, ncols=2, loc="upper left")
    fig.tight_layout()
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def plot_revenue_per_trip(master, output):
    fig, ax = plt.subplots(figsize=(11.5, 5.8))
    ax.plot(master["ds"], master["revenue_per_trip"], color="#b2182b", linewidth=1.8)
    mark_context(ax)
    ax.set_title("Doanh thu danh nghĩa trên mỗi chuyến", loc="left", weight="semibold")
    ax.set_xlabel("Tháng đón khách")
    ax.set_ylabel("USD / chuyến")
    add_time_axis(ax, FIRST_MONTH, LAST_MONTH)
    ax.legend(frameon=False, ncols=2, loc="upper left")
    fig.text(
        0.01,
        0.005,
        "revenue_per_trip = tổng total_amount / n_trips; giá trị danh nghĩa, chưa điều chỉnh lạm phát.",
        fontsize=9,
        color="#4b5563",
    )
    fig.tight_layout(rect=(0, 0.035, 1, 1))
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def plot_hourly_profile(hourly, output):
    fig, ax = plt.subplots(figsize=(11.5, 5.8))
    styles = [
        ("Ngày thường (T2–T6)", "#2166ac", "o", "-"),
        ("Cuối tuần (T7–CN)", "#d95f02", "s", "-"),
    ]
    for label, color, marker, linestyle in styles:
        frame = hourly.loc[hourly["day_type"] == label]
        ax.plot(
            frame["hour"],
            frame["trips_per_day"],
            color=color,
            marker=marker,
            markersize=4,
            linewidth=1.8,
            linestyle=linestyle,
            label=label,
        )
    ax.set_title("Phân bố chuyến theo giờ đón khách", loc="left", weight="semibold")
    ax.set_xlabel("Giờ trong ngày (timestamp TLC)")
    ax.set_ylabel("Chuyến Tầng B trung bình / ngày")
    ax.set_xticks(range(24))
    ax.grid(axis="y", color="#d9dee7", linewidth=0.7, alpha=0.8)
    ax.set_axisbelow(True)
    ax.legend(frameon=False)
    fig.text(
        0.01,
        0.005,
        "Mỗi điểm = tổng chuyến trong bucket / số ngày lịch cùng loại; cuối tuần là thứ Bảy và Chủ nhật.",
        fontsize=9,
        color="#4b5563",
    )
    fig.tight_layout(rect=(0, 0.035, 1, 1))
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def plot_top_zones(top_zones, output):
    plot_data = top_zones.sort_values("trips", ascending=True)
    fig, ax = plt.subplots(figsize=(11.5, 7.0))
    bars = ax.barh(
        plot_data["zone_label"],
        plot_data["trips"],
        color="#2c7fb8",
        height=0.7,
    )
    ax.set_title("Top 10 taxi zone đón khách (07/2016–09/2026)", loc="left", weight="semibold")
    ax.set_xlabel("Số chuyến Tầng B (07/2016–09/2026)")
    ax.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value / 1e6:.0f}M"))
    ax.set_ylabel("")
    ax.grid(axis="x", color="#d9dee7", linewidth=0.7, alpha=0.8)
    ax.set_axisbelow(True)
    right = float(plot_data["trips"].max()) * 1.24
    ax.set_xlim(0, right)
    for bar, (_, row) in zip(bars, plot_data.iterrows()):
        ax.text(
            bar.get_width() + right * 0.012,
            bar.get_y() + bar.get_height() / 2,
            f"{int(row['trips']):,}  ·  {row['share_pct']:.2f}%",
            va="center",
            fontsize=9,
            color="#253247",
        )
    fig.text(
        0.01,
        0.005,
        "Tỷ trọng tính trên tổng chuyến có pickup zone hợp lệ trong giai đoạn 07/2016–09/2026.",
        fontsize=9,
        color="#4b5563",
    )
    fig.tight_layout(rect=(0, 0.035, 1, 1))
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def plot_annual_tips(annual_tips, output):
    frame = annual_tips.copy()
    frame["year_label"] = frame["year"].astype(str)
    partial = frame["year"] == 2026
    fig, ax = plt.subplots(figsize=(11.5, 5.8))
    colors = np.where(partial, "#f0a35e", "#59a14f")
    bars = ax.bar(frame["year_label"], frame["tip_rate_pct"], color=colors, width=0.72)
    for bar, is_partial in zip(bars, partial):
        if is_partial:
            bar.set_hatch("//")
            bar.set_edgecolor("#8a4b08")
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.18,
            f"{bar.get_height():.1f}%",
            ha="center",
            va="bottom",
            fontsize=8.5,
        )
    ax.set_title("Tip rate theo năm — chuyến thanh toán bằng thẻ", loc="left", weight="semibold")
    ax.set_xlabel("Năm")
    ax.set_ylabel("Tỷ lệ tip / fare, %")
    ax.grid(axis="y", color="#d9dee7", linewidth=0.7, alpha=0.8)
    ax.set_axisbelow(True)
    ax.set_ylim(0, float(frame["tip_rate_pct"].max()) * 1.22)
    fig.text(
        0.01,
        0.005,
        "payment_type = 1, Tầng B; tỷ lệ năm tính bằng tổng tip / tổng fare. 2026 chỉ gồm tháng 01–09.",
        fontsize=9,
        color="#4b5563",
    )
    fig.tight_layout(rect=(0, 0.035, 1, 1))
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def plot_forecast(master, forecast, output):
    history = master.copy()
    history["total_revenue"] = history["n_trips"] * history["revenue_per_trip"]
    panels = [
        ("n_trips", "n_trips_forecast", "Số chuyến / tháng", "#2166ac", True),
        (
            "revenue_per_trip",
            "revenue_per_trip_forecast",
            "Doanh thu danh nghĩa / chuyến (USD)",
            "#b2182b",
            True,
        ),
        ("total_revenue", "total_revenue_forecast", "Tổng doanh thu suy ra / tháng (USD)", "#238b45", False),
    ]
    fig, axes = plt.subplots(3, 1, figsize=(12, 10.5), sharex=True)
    for ax, (actual_col, predicted_col, title, color, has_interval) in zip(axes, panels):
        ax.plot(history["ds"], history[actual_col], color=color, linewidth=1.5, label="Thực tế")
        ax.plot(
            forecast["ds"],
            forecast[predicted_col],
            color=color,
            linewidth=1.8,
            linestyle="--",
            label="Dự báo 36 tháng",
        )
        if has_interval:
            ax.fill_between(
                forecast["ds"],
                forecast[f"{actual_col}_lower_95"],
                forecast[f"{actual_col}_upper_95"],
                color=color,
                alpha=0.17,
                label="Khoảng tin cậy 95%",
            )
        ax.axvline(pd.Timestamp("2026-10-01"), color="#555555", linestyle=":", linewidth=1.2)
        ax.set_title(title, loc="left", weight="semibold")
        if actual_col in ("n_trips", "total_revenue"):
            ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value / 1e6:.0f}M"))
        ax.grid(axis="y", color="#d9dee7", linewidth=0.7, alpha=0.8)
        ax.set_axisbelow(True)
        ax.legend(frameon=False, ncols=3 if has_interval else 2, loc="upper left")
    axes[0].set_ylabel("Chuyến")
    axes[1].set_ylabel("USD / chuyến")
    axes[2].set_ylabel("USD")
    axes[-1].set_xlabel("Tháng")
    add_time_axis(axes[-1], FIRST_MONTH, pd.Timestamp("2029-09-01"))
    fig.suptitle("NYC Yellow Taxi — Dự báo 36 tháng (10/2026–09/2029)", x=0.01, ha="left", weight="semibold")
    fig.text(
        0.01,
        0.005,
        "CI 95% áp dụng cho n_trips và revenue_per_trip; tổng doanh thu là tích điểm, không có CI riêng.",
        fontsize=9,
        color="#4b5563",
    )
    fig.tight_layout(rect=(0, 0.035, 1, 0.97))
    fig.savefig(output, dpi=230, bbox_inches="tight")
    plt.close(fig)


def build(args):
    expected_months, checkpoints, master, forecast = load_inputs(args)
    lookup = pd.read_csv(args.zone_lookup_csv)
    hourly, top_zones, annual_tips, zone_denominator = analytics_from_checkpoints(
        expected_months,
        checkpoints,
        lookup,
    )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    outputs = {
        "monthly-n-trips.png": plot_monthly_trips,
        "monthly-revenue-per-trip.png": plot_revenue_per_trip,
        "hourly-weekday-weekend.png": plot_hourly_profile,
        "top-10-pickup-zones.png": plot_top_zones,
        "annual-card-tip-rate.png": plot_annual_tips,
        "forecast-36-months-with-ci.png": plot_forecast,
    }
    data = {
        "monthly-n-trips.png": (master,),
        "monthly-revenue-per-trip.png": (master,),
        "hourly-weekday-weekend.png": (hourly,),
        "top-10-pickup-zones.png": (top_zones,),
        "annual-card-tip-rate.png": (annual_tips,),
        "forecast-36-months-with-ci.png": (master, forecast),
    }
    for filename, function in outputs.items():
        function(*data[filename], args.output_dir / filename)

    if not args.cleaning_image.is_file():
        raise FileNotFoundError(f"Missing cleaning histogram: {args.cleaning_image}")
    cleaning_output = args.output_dir / "cleaning-trip-distance-2019-01.png"
    shutil.copy2(args.cleaning_image, cleaning_output)

    top_zones.to_csv(args.output_dir / "top-10-pickup-zones.csv", index=False)
    hourly.to_csv(args.output_dir / "hourly-weekday-weekend.csv", index=False)
    annual_tips.to_csv(args.output_dir / "annual-card-tip-rate.csv", index=False)
    forecast.to_csv(args.output_dir / "forecast-36-months.csv", index=False)

    image_paths = [args.output_dir / filename for filename in outputs]
    image_paths.append(cleaning_output)
    print(f"Monthly observations: {len(master)} ({master['ds'].min():%Y-%m} to {master['ds'].max():%Y-%m})")
    print(f"Forecast horizon: {len(forecast)} ({forecast['ds'].min():%Y-%m} to {forecast['ds'].max():%Y-%m})")
    print(f"Top-zone share denominator: {zone_denominator:,} valid pickup-zone trips (07/2016–09/2026)")
    print("Top 10 zones:")
    print(top_zones[["pulocationid", "Zone", "Borough", "trips", "share_pct"]].to_string(index=False))
    print("Annual card tip rates:")
    print(annual_tips[["year", "n_card", "tip_rate_pct"]].to_string(index=False))
    print("Generated seven figures:")
    for image_path in image_paths:
        print(f"  {image_path}")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint-dir", type=Path, required=True)
    parser.add_argument("--zone-lookup-csv", type=Path, required=True)
    parser.add_argument(
        "--master-csv",
        type=Path,
        default=None,
        help="Defaults to df_master.csv beside the monthly checkpoints.",
    )
    parser.add_argument(
        "--forecast-csv",
        type=Path,
        default=None,
        help="Defaults to artifacts/forecast_taxi_3years.csv under checkpoint-dir.",
    )
    parser.add_argument(
        "--cleaning-image",
        type=Path,
        default=Path(__file__).with_name("evidence") / "cleaning-2019-01-trip-distance.png",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).with_name("artifacts"),
    )
    args = parser.parse_args()
    if args.master_csv is None:
        args.master_csv = args.checkpoint_dir / "df_master.csv"
    if args.forecast_csv is None:
        args.forecast_csv = args.checkpoint_dir / "artifacts" / "forecast_taxi_3years.csv"
    return args


if __name__ == "__main__":
    build(parse_args())
