"""Build a self-contained offline dashboard from verified project CSV layers."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from .manifest import read_csv_rows


def _read_required(data_root: Path, relative: str) -> list[dict[str, str]]:
    _, rows = read_csv_rows(data_root / relative)
    if not rows:
        raise ValueError(f"Dashboard input has no rows: data/{relative}")
    return rows


def _float(row: dict[str, str], key: str, file_name: str) -> float:
    try:
        return float(row[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"data/{file_name} has invalid {key} value: {row.get(key)!r}") from exc


def _payload(data_root: Path) -> dict[str, object]:
    master_rows = _read_required(data_root, "silver/monthly_master.csv")
    backtest_rows = _read_required(data_root, "gold/models/backtest-thuc-te-du-bao-36-thang.csv")
    forecast_rows = _read_required(data_root, "gold/models/forecast-36-months.csv")
    hourly_rows = _read_required(data_root, "gold/analytics/hourly-weekday-weekend.csv")
    zone_rows = _read_required(data_root, "gold/analytics/top-10-pickup-zones.csv")
    tip_rows = _read_required(data_root, "gold/analytics/annual-card-tip-rate.csv")
    queue_rows = _read_required(data_root, "gold/decision/monthly_review_queue.csv")

    master = [{
        "month": row["ds"][:7],
        "trips": int(_float(row, "n_trips", "silver/monthly_master.csv")),
        "revenue": _float(row, "sum_total", "silver/monthly_master.csv"),
        "usd_per_trip": _float(row, "revenue_per_trip", "silver/monthly_master.csv"),
    } for row in master_rows]
    backtest = [{
        "month": row["thang"][:7],
        "actual_revenue": _float(row, "tong_tien_thuc_te_usd", "gold/models/backtest-thuc-te-du-bao-36-thang.csv"),
        "forecast_revenue": _float(row, "tong_tien_du_bao_ket_hop_usd", "gold/models/backtest-thuc-te-du-bao-36-thang.csv"),
        "actual_trips": int(_float(row, "so_chuyen_thuc_te", "gold/models/backtest-thuc-te-du-bao-36-thang.csv")),
        "forecast_trips": _float(row, "so_chuyen_du_bao_prophet", "gold/models/backtest-thuc-te-du-bao-36-thang.csv"),
    } for row in backtest_rows]
    forecast = [{
        "month": row["ds"][:7],
        "trips": _float(row, "n_trips_forecast", "gold/models/forecast-36-months.csv"),
        "trips_lower": _float(row, "n_trips_lower_95", "gold/models/forecast-36-months.csv"),
        "trips_upper": _float(row, "n_trips_upper_95", "gold/models/forecast-36-months.csv"),
        "usd_per_trip": _float(row, "revenue_per_trip_forecast", "gold/models/forecast-36-months.csv"),
        "usd_per_trip_lower": _float(row, "revenue_per_trip_lower_95", "gold/models/forecast-36-months.csv"),
        "usd_per_trip_upper": _float(row, "revenue_per_trip_upper_95", "gold/models/forecast-36-months.csv"),
        "total_revenue_point": _float(row, "total_revenue_forecast", "gold/models/forecast-36-months.csv"),
    } for row in forecast_rows]
    hourly = [{
        "hour": int(_float(row, "hour", "gold/analytics/hourly-weekday-weekend.csv")),
        "day_type": row["day_type"],
        "trips_per_day": _float(row, "trips_per_day", "gold/analytics/hourly-weekday-weekend.csv"),
    } for row in hourly_rows]
    zones = [{
        "label": row.get("zone_label") or row.get("Zone", ""),
        "borough": row.get("Borough", ""),
        "trips": int(_float(row, "trips", "gold/analytics/top-10-pickup-zones.csv")),
        "share_pct": _float(row, "share_pct", "gold/analytics/top-10-pickup-zones.csv"),
    } for row in zone_rows]
    tips = [{
        "year": int(_float(row, "year", "gold/analytics/annual-card-tip-rate.csv")),
        "tip_rate_pct": _float(row, "tip_rate_pct", "gold/analytics/annual-card-tip-rate.csv"),
    } for row in tip_rows]
    decisions = [{
        "month": row.get("month", ""),
        "dataset_role": row.get("dataset_role", ""),
        "actual": row.get("actual_total_revenue_usd", ""),
        "forecast": row.get("forecast_total_revenue_usd", ""),
        "ape": row.get("ape_pct", ""),
        "threshold": row.get("threshold_pct", ""),
        "status": row.get("status", ""),
        "alert": row.get("alert", "false"),
        "action": row.get("review_action", ""),
    } for row in queue_rows]

    threshold_values = [float(row["threshold"]) for row in decisions if row["threshold"]]
    if not threshold_values:
        raise ValueError("Dashboard decision queue has no calibration threshold.")
    latest = master[-1]
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="minutes").replace("+00:00", "Z"),
        "source": "NYC Taxi & Limousine Commission (NYC TLC), Yellow Taxi Trip Records",
        "source_url": "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page",
        "scope_start": master[0]["month"],
        "scope_end": master[-1]["month"],
        "forecast_end": forecast[-1]["month"],
        "observed_months": len(master),
        "observed_trips": sum(row["trips"] for row in master),
        "observed_revenue_usd": sum(row["revenue"] for row in master),
        "latest_usd_per_trip": latest["usd_per_trip"],
        "threshold_pct": threshold_values[0],
        "flagged_months": [row["month"] for row in decisions if row["status"] == "review_required"],
        "pending_months": sum(row["status"] == "forecast_pending_actual" for row in decisions),
        "master": master,
        "backtest": backtest,
        "forecast": forecast,
        "hourly": hourly,
        "zones": zones,
        "tips": tips,
        "queue": decisions,
    }


HTML_TEMPLATE = r'''<!doctype html>
<html lang="vi">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light">
  <title>NYC Yellow Taxi | Big Data Pipeline</title>
  <style>
    :root{--ink:#13233c;--muted:#5a6c82;--line:#d7e1ed;--paper:#f3f6fa;--card:#fff;--blue:#1474c8;--orange:#e17a25;--teal:#168778;--purple:#7656b5;--red:#b54747;--green:#26774c}
    *{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
    header{background:linear-gradient(120deg,#10213e,#173a63);color:#fff;padding:28px max(22px,calc((100vw - 1280px)/2)) 26px}
    header h1{margin:0 0 8px;font-size:clamp(24px,3vw,36px);line-height:1.15}header p{margin:0;color:#d6e6f8;max-width:1000px}
    main{max-width:1280px;margin:22px auto 50px;padding:0 20px}.filters,.card,.note{background:var(--card);border:1px solid var(--line);border-radius:12px;box-shadow:0 2px 10px #162d4a0a}
    .filters{padding:14px 16px;display:flex;flex-wrap:wrap;gap:12px 18px;align-items:end;margin-bottom:18px}.filters label{display:grid;gap:4px;color:var(--muted);font-size:13px;font-weight:650}
    input,select{font:inherit;color:var(--ink);background:white;border:1px solid #9caec2;border-radius:7px;padding:8px 10px;min-height:40px}input:focus,select:focus,button:focus{outline:3px solid #ffb347;outline-offset:2px}
    .kpis{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:12px;margin-bottom:18px}.card{padding:16px;min-width:0}.kpi-label{color:var(--muted);font-size:13px}.kpi-value{font-size:clamp(18px,2.2vw,25px);font-weight:750;margin-top:4px;overflow-wrap:anywhere}.kpi-foot{font-size:12px;color:var(--muted);margin-top:4px}
    .grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}.chart-card h2,.table-card h2,.note h2{font-size:18px;margin:0 0 4px}.chart-card p,.table-card p{margin:0 0 12px;color:var(--muted);font-size:13px}.chart{width:100%;min-height:240px;display:block;overflow:visible}.chart text{font:11px system-ui,sans-serif;fill:#53677e}.chart .axis{stroke:#9fb0c2;stroke-width:1}.chart .gridline{stroke:#e4eaf1;stroke-width:1}.legend{display:flex;flex-wrap:wrap;gap:8px 16px;margin:8px 0 0;font-size:12px;color:var(--muted)}.legend span{display:inline-flex;gap:6px;align-items:center}.swatch{width:11px;height:11px;border-radius:50%;display:inline-block}
    .zones{display:grid;gap:8px}.zone-row{display:grid;grid-template-columns:minmax(100px,1.3fr) 3fr auto;gap:10px;align-items:center;font-size:12px}.zone-name{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.bar-track{height:12px;border-radius:8px;background:#e9eff6;overflow:hidden}.bar-fill{height:100%;border-radius:8px;background:var(--blue)}.zone-value{min-width:90px;text-align:right;color:var(--muted);font-variant-numeric:tabular-nums}
    .table-card{margin-top:14px}.table-tools{display:flex;flex-wrap:wrap;gap:10px;margin:12px 0}.table-wrap{overflow:auto;border:1px solid var(--line);border-radius:8px}table{width:100%;border-collapse:collapse;min-width:1080px;font-size:13px}caption{text-align:left;padding:10px;color:var(--muted)}th,td{padding:9px 10px;border-bottom:1px solid #e4eaf1;text-align:left;vertical-align:top}th{background:#eaf1f8;position:sticky;top:0;font-weight:700}th:first-child,td:first-child{white-space:nowrap}td.num{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}.badge{display:inline-block;padding:2px 8px;border-radius:99px;font-size:12px;font-weight:700;background:#edf2f8;color:#394f67}.badge.alert{background:#fde9e7;color:#8d2924}.badge.pending{background:#fff3d9;color:#77520e}.badge.ok{background:#e4f4e8;color:#205d3a}.note{margin-top:14px;padding:16px}.note ul{margin:8px 0 0;padding-left:20px}.note li{margin:5px 0}.source{font-size:13px;color:var(--muted)}footer{padding:18px 0 0;color:var(--muted);font-size:12px}
    @media(max-width:900px){.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}.grid{grid-template-columns:1fr}}
    @media(max-width:560px){main{padding:0 12px}.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}.filters{align-items:stretch}.filters label{width:100%}.filters input,.filters select{width:100%}.zone-row{grid-template-columns:minmax(82px,1.2fr) 2fr auto}.zone-value{min-width:68px}}
  </style>
</head>
<body>
<header>
  <h1>NYC Yellow Taxi | Pipeline dữ liệu đầu cuối</h1>
  <p>Phân tích 129 tháng dữ liệu TLC thật, kiểm định dự báo theo tháng và theo dõi các mục cần con người rà soát. Dashboard tự chứa dữ liệu và hoạt động khi mở tệp HTML offline.</p>
</header>
<main>
  <section class="filters" aria-label="Bộ lọc thời gian">
    <label>Từ tháng <input id="date-start" type="month"></label>
    <label>Đến tháng <input id="date-end" type="month"></label>
    <p id="range-status" aria-live="polite" style="margin:0;color:var(--muted)"></p>
  </section>
  <section class="kpis" aria-label="Tóm tắt dữ liệu">
    <article class="card"><div class="kpi-label">Tháng thực tế</div><div class="kpi-value" id="kpi-months"></div><div class="kpi-foot" id="kpi-period"></div></article>
    <article class="card"><div class="kpi-label">Chuyến đã xử lý</div><div class="kpi-value" id="kpi-trips"></div><div class="kpi-foot">Tổng Tier A từ master</div></article>
    <article class="card"><div class="kpi-label">Tổng tiền danh nghĩa</div><div class="kpi-value" id="kpi-revenue"></div><div class="kpi-foot">Cộng sum_total trong master</div></article>
    <article class="card"><div class="kpi-label">Ngưỡng rà soát</div><div class="kpi-value" id="kpi-threshold"></div><div class="kpi-foot">P95 APE của 24 tháng đầu</div></article>
    <article class="card"><div class="kpi-label">Tháng cần xem lại</div><div class="kpi-value" id="kpi-flagged"></div><div class="kpi-foot" id="kpi-pending"></div></article>
  </section>
  <section class="grid" aria-label="Biểu đồ dữ liệu thật">
    <article class="card chart-card"><h2>Số chuyến theo tháng</h2><p>Master đã tổng hợp bằng Spark; bộ lọc áp dụng theo tháng.</p><svg id="chart-trips" class="chart" role="img" aria-label="Số chuyến thực tế theo tháng"></svg><div id="legend-trips" class="legend"></div></article>
    <article class="card chart-card"><h2>Doanh thu danh nghĩa mỗi chuyến</h2><p>Giá trị tháng trong master; không điều chỉnh lạm phát.</p><svg id="chart-usd-trip" class="chart" role="img" aria-label="Doanh thu danh nghĩa mỗi chuyến theo tháng"></svg><div id="legend-usd-trip" class="legend"></div></article>
    <article class="card chart-card"><h2>Thực tế và dự báo trong kỳ kiểm định</h2><p>Tổng tiền thực tế so với dự báo kết hợp theo từng tháng.</p><svg id="chart-backtest" class="chart" role="img" aria-label="So sánh tổng tiền thực tế và dự báo trong 36 tháng kiểm định"></svg><div id="legend-backtest" class="legend"></div></article>
    <article class="card chart-card"><h2>Dự báo số chuyến 36 tháng</h2><p>Dải 95% chỉ áp dụng cho số chuyến, không phải tổng doanh thu.</p><svg id="chart-forecast-trips" class="chart" role="img" aria-label="Dự báo số chuyến với dải 95 phần trăm"></svg><div id="legend-forecast-trips" class="legend"></div></article>
    <article class="card chart-card"><h2>Dự báo USD mỗi chuyến</h2><p>Dải 95% cho USD/chuyến; không nhân các dải để suy ra dải tổng tiền.</p><svg id="chart-forecast-usd" class="chart" role="img" aria-label="Dự báo USD mỗi chuyến với dải 95 phần trăm"></svg><div id="legend-forecast-usd" class="legend"></div></article>
    <article class="card chart-card"><h2>Hoạt động theo giờ</h2><p>Trips mỗi ngày lịch trung bình theo giờ, ngày thường và cuối tuần.</p><svg id="chart-hourly" class="chart" role="img" aria-label="Trips mỗi ngày theo giờ, so sánh ngày thường và cuối tuần"></svg><div id="legend-hourly" class="legend"></div></article>
    <article class="card chart-card"><h2>Top 10 pickup zone</h2><p>Tỷ trọng chuyến theo tổng hợp pickup zone trong bộ dữ liệu.</p><div id="chart-zones" class="zones" aria-label="Biểu đồ thanh top 10 pickup zone"></div></article>
    <article class="card chart-card"><h2>Tip rate thanh toán thẻ theo năm</h2><p>Tỷ lệ tip/tổng fare thẻ trong từng năm theo CSV phân tích.</p><svg id="chart-tips" class="chart" role="img" aria-label="Tỷ lệ tip trên thanh toán thẻ theo năm"></svg><div id="legend-tips" class="legend"></div></article>
  </section>
  <section class="card table-card">
    <h2>Hàng đợi rà soát</h2>
    <p>Ngưỡng chỉ tạo đề xuất kiểm tra cho người phụ trách; không tự điều khiển hoạt động taxi.</p>
    <div class="table-tools">
      <label for="queue-search">Tìm tháng</label><input id="queue-search" type="search" placeholder="Ví dụ 2025-10">
      <label for="queue-status">Trạng thái</label><select id="queue-status"><option value="">Tất cả</option><option value="review_required">Cần xem lại</option><option value="within_threshold">Trong ngưỡng</option><option value="calibration_reference">Hiệu chỉnh</option><option value="forecast_pending_actual">Chờ actual</option></select>
      <span id="queue-count" aria-live="polite" style="align-self:center;color:var(--muted)"></span>
    </div>
    <div class="table-wrap"><table><caption>APE tổng tiền chỉ có với tháng đã có actual. Forecast tương lai chưa có actual nên chưa phát cảnh báo.</caption><thead><tr><th scope="col">Tháng</th><th scope="col">Loại dữ liệu</th><th scope="col">Actual (USD)</th><th scope="col">Dự báo (USD)</th><th scope="col">APE</th><th scope="col">Ngưỡng</th><th scope="col">Trạng thái</th><th scope="col">Hành động đề xuất</th></tr></thead><tbody id="queue-body"></tbody></table></div>
  </section>
  <section class="note" aria-labelledby="limits-title">
    <h2 id="limits-title">Nguồn và giới hạn</h2>
    <ul>
      <li>Nguồn: <a id="source-link" href="#"></a>. Phạm vi thực tế <span id="source-period"></span>; dự báo đến <span id="forecast-period"></span>.</li>
      <li>Manifest cũ chỉ có metadata được xác nhận từ master; hash và thời điểm không có trong checkpoint cũ được để trống.</li>
      <li>Ngưỡng rà soát được hiệu chỉnh trên 24 tháng đầu của kỳ kiểm định, rồi áp dụng riêng cho 12 tháng cuối. Đây là quy tắc rà soát nội bộ, không chứng minh nguyên nhân sai số.</li>
      <li>36 tháng tương lai là dự báo, chưa có actual. Tổng tiền chỉ có điểm dự báo; không có khoảng tin cậy tổng tiền trong nguồn.</li>
      <li>Spark chạy theo batch trên Colab với local[*], không phải cụm phân tán. Dashboard là bản trình bày; hàng đợi không gửi thông báo hoặc tự ra quyết định.</li>
    </ul>
  </section>
  <footer id="footer"></footer>
</main>
<script id="dashboard-data" type="application/json">__DATA__</script>
<script>
(()=>{
  'use strict';
  const D=JSON.parse(document.getElementById('dashboard-data').textContent);
  const colors=['#1474c8','#e17a25','#168778','#7656b5'];
  const fmtInt=new Intl.NumberFormat('vi-VN',{maximumFractionDigits:0});
  const fmtMoney=new Intl.NumberFormat('en-US',{style:'currency',currency:'USD',maximumFractionDigits:0});
  const fmtPct=x=>`${Number(x).toFixed(2)}%`;
  const monthDate=s=>`${s}-01`;
  const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const start=document.getElementById('date-start'),end=document.getElementById('date-end');
  start.min=D.scope_start;start.max=D.forecast_end;end.min=D.scope_start;end.max=D.forecast_end;start.value=D.scope_start;end.value=D.forecast_end;
  document.getElementById('source-link').href=D.source_url;document.getElementById('source-link').textContent=D.source;
  document.getElementById('source-period').textContent=`${D.scope_start} đến ${D.scope_end}`;
  document.getElementById('forecast-period').textContent=D.forecast_end;
  document.getElementById('footer').textContent=`Dữ liệu được đóng gói từ CSV dự án · tạo ${D.generated_at_utc} · tổng chuyến quan sát ${fmtInt.format(D.observed_trips)}`;
  function filterRange(rows){const a=start.value||D.scope_start,b=end.value||D.forecast_end;return rows.filter(r=>r.month>=a&&r.month<=b)}
  function setLegend(id,defs){document.getElementById(id).innerHTML=defs.map(s=>`<span><i class="swatch" style="background:${s.color}"></i>${esc(s.label)}</span>`).join('')}
  function drawLine(id,legendId,rows,defs,format){
    const svg=document.getElementById(id);svg.replaceChildren();
    const W=900,H=260,L=66,R=20,T=16,B=40,plotW=W-L-R,plotH=H-T-B;
    svg.setAttribute('viewBox',`0 0 ${W} ${H}`);setLegend(legendId,defs);
    if(!rows.length){svg.innerHTML='<text x="50%" y="50%" text-anchor="middle">Không có điểm trong khoảng lọc.</text>';return}
    const values=[];for(const r of rows)for(const s of defs){for(const key of [s.lowerKey,s.key,s.upperKey])if(key&&Number.isFinite(Number(r[key])))values.push(Number(r[key]))}
    let ymin=Math.min(...values),ymax=Math.max(...values);if(ymin===ymax){const pad=Math.abs(ymin)*.05||1;ymin-=pad;ymax+=pad}else{const pad=(ymax-ymin)*.08;ymin=ymin>=0?Math.max(0,ymin-pad):ymin-pad;ymax+=pad}
    const x=i=>L+(rows.length===1?plotW/2:(i/(rows.length-1))*plotW),y=v=>T+(1-(v-ymin)/(ymax-ymin))*plotH;
    for(let i=0;i<=4;i++){const val=ymin+(ymax-ymin)*i/4,yy=y(val);svg.insertAdjacentHTML('beforeend',`<line class="gridline" x1="${L}" y1="${yy}" x2="${W-R}" y2="${yy}"/><text x="${L-8}" y="${yy+4}" text-anchor="end">${esc(format(val))}</text>`)}
    svg.insertAdjacentHTML('beforeend',`<line class="axis" x1="${L}" y1="${T}" x2="${L}" y2="${H-B}"/><line class="axis" x1="${L}" y1="${H-B}" x2="${W-R}" y2="${H-B}"/>`);
    const step=Math.max(1,Math.ceil(rows.length/8));for(let i=0;i<rows.length;i+=step){const label=rows[i].hour===undefined?rows[i].month.slice(2):String(rows[i].hour);svg.insertAdjacentHTML('beforeend',`<text x="${x(i)}" y="${H-12}" text-anchor="middle">${esc(label)}</text>`)}
    for(const s of defs){if(s.lowerKey&&s.upperKey){const upper=rows.map((r,i)=>`${x(i)},${y(Number(r[s.upperKey]))}`).join(' '),lower=[...rows].reverse().map((r,j)=>`${x(rows.length-1-j)},${y(Number(r[s.lowerKey]))}`).join(' ');svg.insertAdjacentHTML('beforeend',`<polygon points="${upper} ${lower}" fill="${s.color}" opacity=".14"/>`)}const points=rows.map((r,i)=>`${x(i)},${y(Number(r[s.key]))}`).join(' ');svg.insertAdjacentHTML('beforeend',`<polyline points="${points}" fill="none" stroke="${s.color}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>`);for(let i=0;i<rows.length;i++){svg.insertAdjacentHTML('beforeend',`<circle cx="${x(i)}" cy="${y(Number(rows[i][s.key]))}" r="2.7" fill="${s.color}"><title>${esc(rows[i].month)} · ${esc(s.label)}: ${esc(format(rows[i][s.key]))}</title></circle>`)}}
  }
  function drawZones(){const box=document.getElementById('chart-zones');box.replaceChildren();const max=Math.max(...D.zones.map(r=>r.trips));for(const r of D.zones){const row=document.createElement('div');row.className='zone-row';row.innerHTML=`<span class="zone-name" title="${esc(r.label)}">${esc(r.label)}</span><span class="bar-track" aria-hidden="true"><span class="bar-fill" style="display:block;width:${(r.trips/max*100).toFixed(2)}%"></span></span><span class="zone-value">${fmtInt.format(r.trips)} · ${fmtPct(r.share_pct)}</span>`;box.append(row)}}
  function drawQueue(){const search=document.getElementById('queue-search').value.trim().toLowerCase(),status=document.getElementById('queue-status').value,a=start.value||D.scope_start,b=end.value||D.forecast_end;const rows=D.queue.filter(r=>r.month>=a&&r.month<=b&&(!search||r.month.toLowerCase().includes(search))&&(!status||r.status===status));const body=document.getElementById('queue-body');body.replaceChildren();for(const r of rows){const badge=r.status==='review_required'?'alert':r.status==='forecast_pending_actual'?'pending':r.status==='within_threshold'?'ok':'';const tr=document.createElement('tr');tr.innerHTML=`<td>${esc(r.month)}</td><td>${esc(r.dataset_role==='backtest'?'Kiểm định':'Dự báo tương lai')}</td><td class="num">${r.actual===''?'Chưa có':fmtMoney.format(Number(r.actual))}</td><td class="num">${r.forecast===''?'—':fmtMoney.format(Number(r.forecast))}</td><td class="num">${r.ape===''?'Chưa có':fmtPct(r.ape)}</td><td class="num">${fmtPct(r.threshold)}</td><td><span class="badge ${badge}">${esc(r.status)}</span></td><td>${esc(r.action)}</td>`;body.append(tr)}document.getElementById('queue-count').textContent=`Hiển thị ${rows.length}/${D.queue.length} tháng`}
  function render(){let a=start.value,b=end.value;if(a>b){end.value=a;b=a}const master=filterRange(D.master),bt=filterRange(D.backtest),fc=filterRange(D.forecast);document.getElementById('range-status').textContent=`${master.length} tháng thực tế · ${bt.length} tháng kiểm định · ${fc.length} tháng dự báo`;
    document.getElementById('kpi-months').textContent=fmtInt.format(master.length);document.getElementById('kpi-period').textContent=master.length?`${master[0].month} đến ${master[master.length-1].month}`:'Không có tháng thực tế';document.getElementById('kpi-trips').textContent=fmtInt.format(master.reduce((s,r)=>s+r.trips,0));document.getElementById('kpi-revenue').textContent=fmtMoney.format(master.reduce((s,r)=>s+r.revenue,0));document.getElementById('kpi-threshold').textContent=fmtPct(D.threshold_pct);document.getElementById('kpi-flagged').textContent=fmtInt.format(D.flagged_months.length);document.getElementById('kpi-pending').textContent=`${fmtInt.format(D.pending_months)} dự báo đang chờ actual`;
    drawLine('chart-trips','legend-trips',master,[{key:'trips',label:'Số chuyến thực tế',color:colors[0]}],v=>fmtInt.format(v));drawLine('chart-usd-trip','legend-usd-trip',master,[{key:'usd_per_trip',label:'USD/chuyến danh nghĩa',color:colors[2]}],v=>fmtMoney.format(v));drawLine('chart-backtest','legend-backtest',bt,[{key:'actual_revenue',label:'Tổng tiền thực tế',color:colors[0]},{key:'forecast_revenue',label:'Tổng tiền dự báo kết hợp',color:colors[1]}],v=>fmtMoney.format(v));drawLine('chart-forecast-trips','legend-forecast-trips',fc,[{key:'trips',lowerKey:'trips_lower',upperKey:'trips_upper',label:'Số chuyến · dải 95%',color:colors[0]}],v=>fmtInt.format(v));drawLine('chart-forecast-usd','legend-forecast-usd',fc,[{key:'usd_per_trip',lowerKey:'usd_per_trip_lower',upperKey:'usd_per_trip_upper',label:'USD/chuyến · dải 95%',color:colors[2]}],v=>fmtMoney.format(v));
    const hourly=Array.from({length:24},(_,hour)=>({month:`h${String(hour).padStart(2,'0')}`,hour,...Object.fromEntries([...new Set(D.hourly.map(r=>r.day_type))].map(t=>[t,D.hourly.find(r=>r.hour===hour&&r.day_type===t)?.trips_per_day??0]))}));const hdefs=[...new Set(D.hourly.map(r=>r.day_type))].map((label,i)=>({key:label,label,color:colors[i%colors.length]}));drawLine('chart-hourly','legend-hourly',hourly,hdefs,v=>fmtInt.format(v));const tipRows=D.tips.filter(r=>String(r.year)>=start.value.slice(0,4)&&String(r.year)<=end.value.slice(0,4)).map(r=>({...r,month:String(r.year)}));drawLine('chart-tips','legend-tips',tipRows,[{key:'tip_rate_pct',label:'Tip rate thẻ',color:colors[3]}],v=>fmtPct(v));drawZones();drawQueue()}
  start.addEventListener('change',render);end.addEventListener('change',render);document.getElementById('queue-search').addEventListener('input',drawQueue);document.getElementById('queue-status').addEventListener('change',drawQueue);render();
})();
</script>
</body>
</html>
'''


def build_dashboard(data_root: Path, output_path: Path) -> Path:
    """Write a single-file offline dashboard using only local CSV-derived data."""
    data = _payload(Path(data_root))
    serialized = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    serialized = serialized.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    html = HTML_TEMPLATE.replace("__DATA__", serialized)
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".part")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as destination:
            destination.write(html)
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, output)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return output
