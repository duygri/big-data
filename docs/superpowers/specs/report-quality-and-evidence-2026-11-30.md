# Report Quality and Evidence Specification

## Goal
Bring the NYC Yellow Taxi report into closer alignment with the instructor rubric and the seven-stage Big Data pipeline while keeping every claim traceable to project data or an authoritative source.

## Requirements
1. Criterion 4: add concise formulas for MAPE, RMSE and MAE; document Seasonal Naive, the AIC-selected SARIMAX order and Prophet configuration; explain predicted total revenue, the 95% intervals, P95 review rule, and one-pass monthly ETL pseudocode.
2. Criterion 2: consolidate the source profile with the source field inventory, 10.34 GB total and annual file sizes, and physical row counts for all 129 months. State where schemas vary.
3. Criterion 6: separate advantages and limitations into distinct sections with a few evidence-backed bullets each.
4. Criterion 3: expand Section 3.2 to approximately half a page and justify all seven stages, monthly batch, Spark local[*], and the two quality tiers, citing DDL_1 slides 33/41 and DDL_5 slide 9.
5. Criterion 1: repair table numbering/cross-references and add authoritative references for Prophet, statsmodels, Spark, DuckDB and Parquet.
6. Include actual Grafana + Prometheus evidence from the approved Spark two-worker demo. State that it is a one-host Docker demo and does not monitor the historical Colab ETL. Keep the existing HTML and Power BI outputs.

## Evidence constraints
- Base monthly and annual data counts on `artifacts/ingestion_manifest.csv` (129 months, 689,093,408 physical rows, 10,342,525,667 bytes).
- Distinguish the 19-column Parquet schema inspected in `tmp/yellow_tripdata_2019-02.parquet` from the 20 fields in the 2025 NYC TLC data dictionary; `cbd_congestion_fee` is a later field and schemas vary by year.
- Preserve existing backtest and forecast values. Record the reproduced SARIMAX AIC comparison and library version separately from the original Colab run.
- No synthetic images or invented performance claims. Do not rerun the 129-month ETL and do not create a ZIP.
- Render DOCX and inspect every page before delivering the revised DOCX/PDF.
