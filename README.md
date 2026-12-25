# End-to-End Azure E-Commerce Data Engineering

## Project Overview
A production-style data engineering project using the Brazilian E-Commerce Public Dataset by Olist.

## Technology Stack
- MySQL
- Python and Pandas
- Azure Data Factory
- ADLS Gen2
- Azure Databricks
- PySpark
- Delta Lake
- Unity Catalog
- dbt
- Power BI
- Git and GitHub

## Architecture
MySQL → ADF → ADLS Gen2 → Databricks → Bronze → Silver → Gold → Power BI

## Dataset
Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## Implementation Progress
- [x] Local environment setup
- [x] MySQL configuration
- [x] Dataset extraction
- [x] Dataset exploration
- [x] Data profiling
- [x] Primary and foreign key validation
- [x] MySQL table creation
- [ ] Data ingestion
- [ ] Azure infrastructure
- [ ] Full and incremental loading
- [ ] PySpark transformations
- [ ] Medallion architecture
- [ ] Dimensional modeling
- [ ] dbt integration
- [ ] Power BI dashboard
- [ ] Monitoring and CI/CD

Phase 1 completed.
Next Phase: Azure Cloud Infrastructure Setup.

## Phase 2: Automated Data Ingestion

- [x] Local Data Lake setup
- [x] Python MySQL connectivity
- [x] Automated Full Load
- [x] Batch extraction
- [x] Parquet storage
- [x] Source-to-target reconciliation
- [x] Watermark-based incremental loading
- [x] Insert and update testing
- [x] ETL pipeline
- [x] Error handling and logging
- [x] Failure and recovery testing

Next Phase: Apache Spark, PySpark and Delta Lake.

## Phase 3: PySpark and Bronze Layer

- [x] Apache Spark and PySpark
- [x] Databricks Free Edition
- [x] Unity Catalog
- [x] Delta Lake
- [x] Bronze Layer implementation

## Phase 4: Silver Layer

- [x] Data cleaning and standardization
- [x] NULL handling and deduplication
- [x] PySpark joins
- [x] Business transformations
- [x] Silver Layer implementation

## Phase 5: Incremental Delta Processing

- [x] Window functions
- [x] Schema alignment
- [x] Delta MERGE and UPSERT
- [x] Idempotency testing
- [x] Delta Time Travel
- [x] ACID concepts
- [x] Change Data Feed
- [x] Explicit PyArrow schema
- [x] Bronze incremental history correction
- [x] Silver synchronization

Next Phase: Gold Layer and Dimensional Modeling.


## Phase 6: Gold Layer and Data Warehousing

- [x] Dimensional Modeling
- [x] Fact and Dimension Tables
- [x] Surrogate Keys
- [x] Star Schema and Galaxy Schema
- [x] SCD Type 1 and Type 2 demonstration
- [x] Business KPIs and Analytical SQL
- [x] Aggregation Tables and Data Marts
- [x] CDF-based Incremental Fact Orders
- [x] Checkpoint Management
- [x] Data Reconciliation and Validation

Next Phase: dbt (Data Build Tool).


## Phase 7: dbt Transformation Framework

- [x] dbt Core and Databricks Integration
- [x] OAuth Authentication
- [x] Sources and Staging Models
- [x] Intermediate and Mart Models
- [x] Table and View Materializations
- [x] Jinja and Custom Macros
- [x] DRY Principle and SQL Refactoring
- [x] Generic and Singular Data Tests
- [x] Automated Data Quality Validation
- [x] Incremental Models and Delta MERGE
- [x] INSERT and UPDATE Testing
- [x] Idempotency and Row-level Reconciliation
- [x] Full Refresh Testing
- [x] Snapshots - Check and Timestamp Strategies
- [x] Automated SCD Type 2
- [x] Documentation and Data Lineage

### dbt Data Lineage

![dbt Data Lineage](docs/dbt_lineage.png)

Next Phase: Apache Airflow - Pipeline Orchestration.