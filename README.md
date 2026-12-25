# End-to-End Azure E-Commerce Data Engineering

## Project Overview

A production-style, end-to-end data engineering project built using the Brazilian E-Commerce Public Dataset by Olist.

The project demonstrates automated data ingestion, distributed data processing, lakehouse architecture, dimensional modeling, incremental data processing, data quality validation, and workflow orchestration.

An isolated test environment was successfully executed using Apache Airflow, Databricks, and dbt.

## Project Highlights

| Metric | Result |
|---|---:|
| Source datasets validated | 9 |
| Total source records | 1,550,922 |
| Orders processed | 99,441 |
| Databricks ETL tasks | 6 |
| Successful Airflow tasks | 9/9 |
| Bronze-to-Silver order count difference | 0 |
| Silver-to-Gold order count difference | 0 |
| End-to-end test execution | Successful |
| dbt execution and testing | Successful |

## End-to-End Architecture

```mermaid
flowchart TD
    A[Olist E-Commerce Dataset] --> B[MySQL Database]
    B --> C[Python ETL Ingestion]
    C --> D[Parquet Landing Files]
    D --> E[Bronze Layer]
    E --> F[Silver Layer]
    F --> G[Gold Layer]
    G --> H[Business KPIs and Aggregations]
    F --> I[dbt Staging Models]
    I --> J[dbt Intermediate Models]
    J --> K[dbt Data Marts]
    K --> L[Analytics and Reporting]

    M[Apache Airflow] -. Orchestration .-> D
    M -. Job Trigger and Monitoring .-> E
    M -. dbt Execution .-> I
    N[Data Quality Validation] -.-> F
    N -.-> G
    N -.-> K
```

## Technology Stack

| Technology | Purpose |
|---|---|
| MySQL | Relational source database |
| Python and Pandas | Data ingestion and profiling |
| PyArrow | Explicit schema management |
| Apache Spark and PySpark | Distributed data processing |
| Databricks Free Edition | Lakehouse processing platform |
| Delta Lake | ACID transactions and incremental processing |
| Unity Catalog | Catalog and schema management |
| SQL | Data transformation and analytics |
| dbt Core | Analytics engineering and automated testing |
| Apache Airflow | Workflow orchestration |
| OAuth 2.0 | Service principal authentication |
| Git and GitHub | Version control |
| GitHub Codespaces | Development environment |

## Dataset

Brazilian E-Commerce Public Dataset by Olist.

Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

| Dataset | Records |
|---|---:|
| Customers | 99,441 |
| Sellers | 3,095 |
| Products | 32,951 |
| Orders | 99,441 |
| Order Items | 112,650 |
| Order Payments | 103,886 |
| Order Reviews | 99,224 |
| Geolocation | 1,000,163 |
| Category Translation | 71 |

## 1. Automated Data Ingestion

- MySQL source database integration
- Python-based batch extraction
- Automated full and incremental loading
- Watermark-based incremental processing
- Parquet file generation
- Source-to-target reconciliation
- Error handling and logging
- Failure and recovery testing

## 2. Medallion Architecture

### Bronze Layer

- Raw data ingestion
- Delta table creation
- Source system metadata
- Explicit schema management
- Raw data preservation

### Silver Layer

- Data cleaning and standardization
- NULL handling
- Deduplication
- Data type conversions
- Business transformations
- Referential integrity validation
- Data quality checks

### Gold Layer

- Fact and dimension tables
- Dimensional modeling
- Star and galaxy schema concepts
- Surrogate keys
- Business KPIs
- Analytical aggregations
- Data marts
- Revenue reconciliation

## 3. Incremental Data Processing

- Delta MERGE and UPSERT operations
- Change Data Feed (CDF)
- Delta Time Travel
- ACID transactions
- Checkpoint-based incremental processing
- Insert and update testing
- Idempotency testing
- Bronze and Silver synchronization
- Incremental Gold fact processing

## 4. Slowly Changing Dimensions

Implemented and demonstrated:

- SCD Type 1
- SCD Type 2
- Historical customer attribute tracking
- SHA-256 attribute hashing
- Version-specific surrogate keys
- Effective start and end timestamps
- Current-record indicators

## 5. dbt Transformation Framework

- Source definitions
- Staging, intermediate, and mart models
- Table and view materializations
- Jinja templating and reusable macros
- Generic and singular data tests
- Incremental models
- Full refresh testing
- Check-based and timestamp-based snapshots
- Data lineage and documentation
- Dynamic catalog resolution

### dbt Data Lineage

![dbt Data Lineage](docs/dbt_lineage.png)

## 6. Apache Airflow Orchestration

Apache Airflow orchestrates Databricks ETL execution and downstream dbt transformations.

### Master Test DAG

```mermaid
flowchart TD
    A[start_pipeline] --> B[validate_full_refresh]
    B --> C[validate_landing_files]
    C --> D[trigger_databricks_job]
    D --> E[monitor_databricks_job]
    E --> F[dbt_debug]
    F --> G[dbt_run]
    G --> H[dbt_test]
    H --> I[end_pipeline]
```

### Orchestration Features

- TaskFlow API
- Task dependencies
- REST API integration
- OAuth authentication
- Databricks job triggering
- Job lifecycle monitoring
- Idempotency tokens
- Execution timeouts
- Failure propagation
- Full refresh approval guard
- Automated landing file validation
- Manual execution control

### Databricks ETL Workflow

```mermaid
flowchart LR
    A[Bronze Ingestion] --> B[Silver Transformation]
    B --> C[Silver Validation]
    C --> D[Gold Transformation]
    D --> E[Gold Aggregations]
    E --> F[Gold Validation]
```

## 7. Environment Isolation and Security

Separate catalogs and workflows were configured for development and testing.

| Component | Development | Test |
|---|---|---|
| Catalog | ecommerce | ecommerce_test |
| dbt target | dev | test |
| Airflow DAG | ecommerce_master_pipeline | ecommerce_master_test_pipeline |
| Databricks workflow | Master ETL Job | Test Master ETL Job |

Security and operational controls include:

- OAuth 2.0 machine-to-machine authentication
- Scoped service principal credentials
- Catalog and schema permissions
- Explicit full refresh approval
- Separate test notebooks
- Dynamic dbt source catalog configuration
- Git exclusions for credentials and runtime files

## 8. Data Quality and Execution Results

The end-to-end Airflow test pipeline completed successfully with all nine tasks reporting success.

### Order Count Reconciliation

| Layer | Order Count | Status |
|---|---:|---|
| Bronze | 99,441 | Passed |
| Silver | 99,441 | Passed |
| Gold | 99,441 | Passed |

The reconciliation confirms consistent order counts across the three test layers.

Additional validations include:

- Source file availability and non-empty record checks
- Silver data quality checks
- Gold revenue reconciliation
- dbt catalog isolation checks
- dbt model execution and testing
- SCD Type 2 consistency validation
- Incremental checkpoint synchronization

## 9. Repository Structure

```text
Azure-Ecommerce-Data-Engineering/
├── airflow_workspace/
│   └── dags/
├── databricks/
│   └── test_pipeline/
├── ecommerce/
│   ├── models/
│   ├── macros/
│   ├── snapshots/
│   └── dbt_project.yml
├── ingestion/
├── docs/
├── .gitignore
└── README.md
```

## 10. Execution Guide

1. Download the Olist dataset.
2. Configure the MySQL source database.
3. Execute the Python ingestion workflows.
4. Configure Databricks catalogs, schemas, and landing storage.
5. Import the Databricks notebooks.
6. Configure the Databricks ETL job and task dependencies.
7. Configure dbt profiles and OAuth authentication.
8. Configure Apache Airflow connections.
9. Verify the isolated test catalog and notebook destinations.
10. Trigger the test DAG with explicit full refresh approval.

```json
{
  "approve_full_refresh": true
}
```

Full refresh execution should only be approved after verifying the intended target environment.

Credentials, workspace-specific identifiers, and local runtime configuration must be configured separately.

## 11. Planned Enhancements

- Azure Data Factory orchestration and ingestion
- Azure Data Lake Storage Gen2 integration
- Azure Databricks cloud deployment
- Power BI dashboards
- CI/CD automation
- Centralized monitoring and alerting
- Automated snapshot execution within the master DAG
- Stronger automated environment isolation checks

## Project Status

Core data engineering workflows and the isolated end-to-end test pipeline have been successfully implemented and executed.

The project demonstrates practical experience with ingestion, lakehouse engineering, incremental processing, dimensional modeling, analytics engineering, data quality, and workflow orchestration.

## Author

**Piyush Kumar**

GitHub: https://github.com/Piyush07-prog
## Pipeline Execution Screenshots

### Successful End-to-End Airflow Pipeline

![Airflow Master Pipeline](docs/ecommerce_master_test_pipeline-graph.png)

### Databricks Job Monitoring

![Databricks Monitoring](docs/databricks_job_monitoring_pipeline-graph.png)

### Databricks Remote Job Execution

![Databricks Execution](docs/databricks_remote_job_execution_success.png.png)

### dbt Orchestration

![dbt Orchestration](docs/dbt_orchestration_pipeline-graph.png)

### Parallel ETL Pipeline

![Parallel ETL](docs/parallel_etl_pipeline-graph.png)

### TaskFlow API and XCom

![TaskFlow XCom](docs/taskflow_xcom_pipeline-graph.png)
