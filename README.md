# Manufacturing Production & Quality Analytics

### End-to-End Data Engineering Project | Databricks · PySpark · Delta Lake · Lakeflow SDP

A manufacturing analytics data engineering project built around **four CSV datasets** covering machines, production activities, quality inspections, and machine downtime. It follows the **Medallion Architecture (Bronze → Silver → Gold)** to turn raw operational records into validated, analysis-ready data for a **Databricks AI/BI dashboard**.

The project demonstrates file ingestion, data-quality checks, rejected-record tracking, analytical aggregations, and pipeline orchestration using Databricks technologies.

## Project overview

Manufacturers often manage information about production output, machine availability, and product defects in separate sources. Joining these files directly can produce misleading reporting when records are duplicated, incomplete, or inconsistent.

This solution organizes the data into layers so teams can answer questions such as:

- How many units were produced, and how does actual output compare with planned or ideal output?
- Which factories, products, and production lines contribute the most output?
- Which machines have the highest production output or downtime?
- What is the product defect rate, and which defect types occur most frequently?
- How many incoming records passed data-quality validation, and how many were rejected?

## Technology stack

| Area | Technology |
| --- | --- |
| Data platform | Databricks |
| Processing | PySpark / Apache Spark |
| Storage | Delta Lake |
| Architecture | Bronze, Silver, Gold (Medallion) |
| File ingestion | Databricks Auto Loader (`cloudFiles`) |
| Declarative pipeline | Lakeflow Spark Declarative Pipelines (SDP) |
| Orchestration | Databricks Workflows |
| Catalog and data organization | Unity Catalog catalog, schemas, and Volume |
| Analytics and reporting | Databricks AI/BI Dashboard |
| Source format | CSV |

## Solution architecture

```text
Four CSV source files
  ├── machines.csv
  ├── production.csv
  ├── quality_inspections.csv
  └── machine_downtime.csv
           │
           ▼
Databricks Volume (landing)
           │
           ▼
BRONZE — Auto Loader / raw Delta streaming tables
           │  retain original values + ingestion metadata
           ▼
SILVER — standardized and validated Delta datasets
           │  ├── Valid records
           │  └── Rejected records + validation reasons
           ▼
GOLD — analytical materialized views
           ├── gold_daily_production
           ├── gold_machine_performance
           ├── gold_quality_analysis
           └── gold_downtime_analysis
           │
           ▼
Databricks AI/BI Dashboard

Lakeflow Spark Declarative Pipelines defines the dependencies;
Databricks Workflows orchestrates pipeline execution.
```

## Repository structure

The folders and filenames below match this repository layout.

```text
Manufacturing-Production-Quality-Data-Engineering/
├── README.md
├── docs/
│   └── Manufacturing_Analytics_Documentation.pdf
├── pipeline/
│   └── Manufacturing_Analytics_ETL_SDP/
│       └── transformations/
│           ├── Bronze_manufacturing_sdp.py
│           ├── Silver_manufacturing_sdp.py
│           ├── gold_daily_production.py
│           ├── gold_downtime_analysis.py
│           ├── gold_machine_performance.py
│           └── gold_quality_analysis.py
├── screenshots/
│   ├── ManufacturingDashboard.png
│   └── ManufacturingPipelineGraph.png
├── machine_downtime.csv
├── machines.csv
├── production.csv
└── quality_inspections.csv
```

## Source datasets

| File | Contains | Main link key |
| --- | --- | --- |
| `machines.csv` | Machine master data: factory, production line, machine type, capacity and status | `machine_id` |
| `production.csv` | Production runs: dates, machines, products, shifts, output, ideal units and running time | `production_id`, `machine_id` |
| `quality_inspections.csv` | Inspections, good units, defective units and defect types | `production_id` |
| `machine_downtime.csv` | Downtime timestamps, reasons, duration and maintenance flag | `machine_id`, optional `production_id` |

**Relationships:** `machines.machine_id → production.machine_id`; `production.production_id → quality_inspections.production_id`; `production.production_id → machine_downtime.production_id` (where present); `machines.machine_id → machine_downtime.machine_id`.

## Medallion pipeline implementation

### Bronze — raw ingestion

- Uses **Auto Loader (`cloudFiles`)** to ingest the four CSV sources from a Databricks landing Volume.
- Preserves source values as strings before cleansing.
- Adds `ingestion_timestamp` and `source_file_name` metadata.
- Defines four Bronze streaming tables: `bronze_machines`, `bronze_production`, `bronze_quality_inspections`, and `bronze_machine_downtime`.

**Source file:** [`Bronze_manufacturing_sdp.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/Bronze_manufacturing_sdp.py)

### Silver — cleaning, validation and rejected records

- Standardizes selected names and text fields, parses dates/timestamps, and converts numeric and Boolean fields.
- Checks required identifiers, duplicate business keys, nonnegative quantities/durations, timestamp ordering and inspection totals.
- Separates each source into **validated**, **valid**, and **rejected** datasets.
- Retains validation reasons on rejected records so data-quality problems remain visible.

**Examples of quality rules:**

- Each production record must have a `production_id` and `machine_id`.
- `units_produced` and `ideal_units` must not be negative.
- `production_end` must be after `production_start`.
- `defective_units` must not exceed `inspected_units`.
- `inspected_units = defective_units + good_units`.
- Machine downtime duration must not be negative.

**Source file:** [`Silver_manufacturing_sdp.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/Silver_manufacturing_sdp.py)

### Gold — manufacturing analytics

| Gold dataset | Reporting purpose | Source file |
| --- | --- | --- |
| `gold_daily_production` | Daily, factory and product output; output vs. ideal percentage | [`gold_daily_production.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/gold_daily_production.py) |
| `gold_machine_performance` | Machine production, run time, downtime and performance percentage | [`gold_machine_performance.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/gold_machine_performance.py) |
| `gold_quality_analysis` | Inspected, good and defective units; defect rate by product/category/type | [`gold_quality_analysis.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/gold_quality_analysis.py) |
| `gold_downtime_analysis` | Downtime minutes and event counts by machine/reason | [`gold_downtime_analysis.py`](pipeline/Manufacturing_Analytics_ETL_SDP/transformations/gold_downtime_analysis.py) |

**Metric definitions:**

- **Output vs. ideal (%)** = `total_units_produced / total_ideal_units × 100` (where ideal units > 0)
- **Machine performance (%)** = `machine total units / machine total ideal units × 100` (where ideal units > 0)
- **Defect rate (%)** = `total_defective_units / total_inspected_units × 100` (where inspected units > 0)
- **Total downtime** = sum of `downtime_minutes`

## Pipeline and dashboard screenshots

### Lakeflow pipeline dependency graph

![Manufacturing Lakeflow pipeline dependency graph](screenshots/ManufacturingPipelineGraph.png)

### Manufacturing analytics dashboard

![Manufacturing analytics dashboard](screenshots/ManufacturingDashboard.png)

The dashboard reporting areas described in the project documentation are **Production Overview**, **Machine Performance**, and **Quality & Downtime**. Gold datasets provide the measures used in these views.

## How to run in Databricks

> This repository contains Databricks pipeline transformation source files. The project is **not** intended to run as a standalone local Python script: it uses Databricks Spark, Auto Loader, Lakeflow SDP and Delta tables.

### 1. Prepare the catalog, schemas and landing Volume

Run in Databricks SQL (subject to appropriate workspace permissions):

```sql
CREATE CATALOG IF NOT EXISTS manufacturing;
CREATE SCHEMA IF NOT EXISTS manufacturing.default;
CREATE SCHEMA IF NOT EXISTS manufacturing.manufacturing_schema;
CREATE VOLUME IF NOT EXISTS manufacturing.manufacturing_schema.landing;
```

Upload these four files to `/Volumes/manufacturing/manufacturing_schema/landing/`:

```text
machines.csv
production.csv
quality_inspections.csv
machine_downtime.csv
```

### 2. Create a Lakeflow Spark Declarative Pipeline

1. In Databricks, open **Jobs & Pipelines** and create a pipeline.
2. Set the pipeline language to **Python**, catalog to `manufacturing`, and target schema to `default`.
3. Add the six Python source files from `pipeline/Manufacturing_Analytics_ETL_SDP/transformations/` to the pipeline configuration.
4. Confirm the Bronze and Silver definitions use the landing path `/Volumes/manufacturing/manufacturing_schema/landing/`.
5. Start with **triggered execution** and review the pipeline dependency graph and table results.

### 3. Validate output tables

Run the following examples in Databricks SQL:

```sql
SELECT COUNT(*) AS bronze_production_records
FROM manufacturing.default.bronze_production;

SELECT COUNT(*) AS valid_production_records
FROM manufacturing.default.silver_production;

SELECT COUNT(*) AS rejected_production_records
FROM manufacturing.default.silver_production_rejected;

SELECT *
FROM manufacturing.default.gold_daily_production;

SELECT *
FROM manufacturing.default.gold_machine_performance;

SELECT *
FROM manufacturing.default.gold_quality_analysis;

SELECT *
FROM manufacturing.default.gold_downtime_analysis;
```

A key data-quality reconciliation is **Bronze count = Silver valid count + Silver rejected count** for each source. Gold production and quality totals should also reconcile with their relevant Silver sources, subject to the join assumptions described in the documentation.

### 4. Orchestrate and report

- Create a Databricks Workflow with a **Pipeline** task referencing the manufacturing SDP pipeline.
- Optionally add a validation notebook task after successful pipeline execution.
- Configure a schedule after verifying successful test runs.
- Build or review the AI/BI dashboard using the four Gold datasets.

## Project deliverables

- Four CSV source datasets.
- Four Bronze raw ingestion tables.
- Silver validated/valid/rejected processing for each source.
- Four Gold reporting datasets.
- Lakeflow SDP pipeline source definitions.
- Pipeline and dashboard screenshots.
- Detailed [project documentation (PDF)](docs/Manufacturing_Analytics_Documentation.pdf).

The PDF documents the intended Databricks Workflow and a **three-page dashboard design**. Check your workspace for the actual deployed workflow, dashboard configuration and latest successful execution; those live objects are not exported as code files in the repository structure shown here.

## Scope and limitations

- Focuses on **batch/file-based manufacturing analytics**, not predictive maintenance or a deployed ML model.
- No Kafka ingestion, complex CDC, or real-time alerting is included in the documented scope.
- The documented parsing patterns expect dates as `yyyy-MM-dd` and timestamps as `yyyy-MM-dd HH:mm:ss`.
- Unique business keys and valid relationships are assumed for accurate joins and aggregations.
- Replacing existing landing files rather than appending new ones may require a different refresh or ingestion strategy.

## Documentation

For implementation details, data schemas, transformation logic, validation rules, SQL checks and dashboard design, see:

**[Manufacturing Analytics Documentation (PDF)](docs/Manufacturing_Analytics_Documentation.pdf)**

---

**Project focus:** Building trustworthy manufacturing reporting through repeatable ingestion, validation, transformation and analytics with Databricks and PySpark.
