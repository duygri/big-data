# NYC TLC Report Quality and Evidence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Track steps with checkboxes.

**Goal:** Upgrade the NYC TLC report and handoff docs with rubric-complete, evidence-backed methods, data profiling, pipeline reasoning, limitations, references and Grafana proof.

**Architecture:** Edit the existing DOCX in place with python-docx/OOXML while preserving layout, tables and images. Derive data summaries from the real manifest and model settings from the notebook/code; place the SARIMAX rerun details in a small provenance artifact. Sync project documentation, then render and inspect all report pages.

**Tech Stack:** Python 3.12, python-docx, bundled `render_docx.py`, Spark 3.5.7, Prometheus, Grafana, PowerShell.

**Spec:** `docs/superpowers/specs/report-quality-and-evidence-2026-11-30.md`

## Global Constraints

- Preserve the existing 129-month baseline and forecast results; do not rerun full ETL.
- Use real manifest/Parquet/model evidence only; label the 2019 sample schema and 2025 dictionary version distinctly.
- Keep Grafana and Prometheus optional and local-only; the Grafana demo observed only Docker Spark metrics on one physical host.
- Keep HTML and Power BI dashboards; do not create a ZIP.
- Preserve the A4 report page size and visually verify every page after rendering.

## Review Focus

- Source inventory and annual/month totals must reconcile to all 129 manifest rows.
- Model settings and intervals must match notebook implementation and distinguish test-time from future forecast configuration.
- Table numbering and every prose cross-reference must be consistent after adding captions.
- Grafana images/captions must describe the real app run and distinguish active from post-run state.
- Word/PDF pagination must not clip tables, images, equations, or captions.

---

### Task 1: Dataset profile and source fields

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`
- Create: `artifacts/source_field_inventory.json` and `artifacts/sarimax_train_aic_selection_2026-11-30.json`

- [x] Reconcile 129 monthly rows, 689,093,408 physical rows, and 10,342,525,667 source bytes from the manifest.
- [x] Add concise source-field table, annual summary, and compact 129-month row-count table under Section 2.4.
- [x] Assign captions and labels to existing Section 2 tables.
- [x] Validate document text and table totals against the manifest.

### Task 2: Forecast method, metrics and ETL pseudocode

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`
- Create: `artifacts/sarimax_train_aic_selection_2026-11-30.json`

- [x] Record the selected SARIMAX candidate with training-only AIC and the rerun library version.
- [x] Add the three metric formulas, Seasonal Naive equation, SARIMAX/Prophet parameters, derived revenue equation, interval construction, P95 rule, and monthly ETL pseudocode.
- [x] Verify each value against notebook/code and source artifacts.

### Task 3: Pipeline rationale and conclusion structure

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`

- [x] Expand Section 3.2 to about half a page with the seven-stage rationale, batch/local[*], Tier A/B and required slide citations.
- [x] Replace Section 8 prose with separate concise `Ưu điểm`, `Nhược điểm` and future-work subsections.
- [x] Check that each bullet is directly supported by current evidence or explicitly named as a limitation.

### Task 4: Grafana evidence and project documentation

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`, `README.md`, `ARCHITECTURE.md`, `PROGRESS.md`, `REVIEW.md`, `TASKS.md`, `COLAB_RUN.md`
- Use: `evidence/grafana/grafana-spark-monitoring.png`, `evidence/grafana/grafana-spark-monitoring-after-run.png`, `evidence/grafana/README.md`

- [x] Add a short Section 5.6 with active and post-run screenshots and verified scope.
- [x] Add Grafana/Prometheus to the technology comparison and appendix file inventory.
- [x] Update handoff docs so seven-stage pipeline, monitoring scope, and report outputs agree.

### Task 5: Table numbering and references

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`

- [x] Caption existing uncaptained tables and apply unique per-section numbering.
- [x] Renumber the incorrect `Bảng 7.1a` and subsequent Section 7 tables; repair references in body text.
- [x] Add official Prophet, statsmodels, Apache Spark, DuckDB and Apache Parquet references and cite them near methods/implementation claims.
- [x] Scan captions and cross-references for duplicates, gaps and stale labels.

### Task 6: Render, inspect and verify

**Files:**
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.pdf`

- [x] Render DOCX to PDF with Microsoft Word COM because LibreOffice was unavailable; rasterize every page with bundled Poppler.
- [x] Inspect every page and correct any overflow, clipped image/table, or awkward blank page.
- [x] Run content assertions, `git diff --check`, and relevant Grafana configuration/evidence checks.
