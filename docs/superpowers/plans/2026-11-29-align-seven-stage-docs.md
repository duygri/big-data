# Align Project Documentation with Seven Pipeline Stages Plan

> **For agentic workers:** Execute inline. Verify each review claim against source code, real data, or the current specification before editing.

**Goal:** Reconcile project documentation with the implemented seven-stage pipeline, actual source data, model behavior, and final report.

**Architecture:** Treat the final report and pipeline implementation as evidence, then update architecture, task and progress records, review, rules, plan, and README together. Keep provenance honest, use relative paths, and remove internal handoff notes.

**Tech Stack:** Markdown, Mermaid, Python source inspection, Parquet metadata, Git.

**Spec:** `docs/superpowers/specs/full-pipeline-nyc-tlc.md`; current report `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`.

## Global Constraints

- Describe all seven stages and distinguish what ran in the full ETL from what the CLI derives from existing CSV outputs.
- Do not claim clustering, automated actions, or historical hashes/timestamps that were not observed.
- Resolve technical statements from executable source and the real TLC Parquet file.
- Use relative repository links and truthful sample/example labels.
- Preserve existing history while clearly marking superseded artifacts.

## Review Focus

- Seven-stage coverage includes Presentation and Decision/Action in prose, diagrams, and task tracking.
- Top-10 zone, row-count metadata, and filter conditions match the implementation exactly.
- Source schema, month-to-month percent comparison, and observed forecast policy are supported by real data/artifacts.
- ADR and status statements agree with code, report, and task completion records.
- Paths, headings, README inventory, and handoff language are suitable for public readers.

---

### Task 1: Verify technical findings

**Files:** source code, forecast/master CSVs, TLC January 2016 Parquet, current report.

- [x] Inspect code paths for zone joins, data counts, filtering, model policy, CLI, manifest, and dashboard.
- [x] Verify January 2016 source schema from the official Parquet file.
- [x] Recompute September 2026 change against July 2026 from the checked-in master.

### Task 2: Align project documentation

**Files:** `ARCHITECTURE.md`, `plan.md`, `PROGRESS.md`, `REVIEW.md`, `TASKS.md`, `RULES.md`, `README.md`.

- [x] Update seven-stage descriptions, diagrams, tasks, rules, ADRs, statuses, counts, and report references.
- [x] Correct technical claims and example/mock data labels.
- [x] Replace machine-local paths and remove internal handoff instructions.

### Task 3: Verify and publish

- [x] Run markdown consistency and path checks, inspect final diffs, and validate calculations against checked-in data.
- [x] Commit and push the documentation update to `main` under the previously authorized repository task.
- [x] Recreate and integrity-check the repository ZIP in `D:\bigdata`.
