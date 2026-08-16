# Data Platform Project

A modern data pipeline for a consumer electronics company, designed to ingest, clean, transform, and enrich data from multiple sources for analytics and reporting.

```mermaid
flowchart LR
    A[customers.csv] --> S1[(S3 Raw)]
    B[sales.csv] --> S1
    C[user_profiles.jsonl] --> S1

    S1 --> A1[Airflow Orchestration]
    A1 --> G1[AWS Glue ETL]

    G1 --> BZ[(Bronze)]
    BZ --> AG[Data Quality & Cleaning]
    AG --> SV[(Silver)]

    SV --> EN[Enrichment Layer]
    EN --> GD[(Gold / Redshift)]
    GD --> AN[BI & Analytics]

    U1[user_profiles] --> EN
```

## Overview

This project demonstrates a practical end-to-end data engineering workflow built on AWS services:

- **S3** for raw and processed data storage
- **AWS Glue** for ETL processing
- **Amazon Redshift** for analytical gold data
- **Apache Airflow** for orchestration and scheduling

The solution brings together customer, sales, and user profile data into a unified analytics layer for downstream business questions.

## Architecture

- **Raw layer** — original source files stored in S3
- **Bronze layer** — minimally transformed data to preserve source fidelity
- **Silver layer** — cleaned, typed, and standardized data for analytics
- **Gold layer** — enriched analytical dataset ready for business consumption

## Data Sources

- **customers** — daily CSV dump
- **sales** — date-partitioned CSV files
- **user_profiles** — JSON Lines data with high quality attributes

## ETL Pipelines

1. **process_sales_pipeline** — sales data flow from raw to bronze to silver using Glue
2. **process_customers_pipeline** — customer data flow from raw to bronze to silver using Glue
3. **process_user_profiles_pipeline** — user profile data flow from raw to silver using Glue
4. **enrich_user_profiles_pipeline** — enriches customer records with user profile data and writes the result to Redshift gold

### Why this pipeline structure?

- **Modularity**: each pipeline is scoped to a specific source or stage
- **Flexibility**: some DAGs run on schedule, while others are triggered manually
- **Transparency**: each stage can be monitored independently
- **Scalability**: new data sources can be added without altering existing pipelines

> Keeping pipelines grouped into fewer DAGs would reduce observability, reuse, and flexibility for running individual stages.

## Data Layer Design

### Bronze
- keeps raw structure and original column names
- stores all values as `STRING` for traceability and auditability

### Silver
- cleanses and normalizes the data
- fixes data types and renames fields to company conventions
- partitions sales data by date for efficient analytics

### Gold
- contains enriched, business-ready records such as `user_profiles_enriched`
- combines customer and user profile attributes like full names, states, age, and phone number

## Orchestration and Automation

- All ETL and enrichment logic is managed through **Apache Airflow**
- DAGs use **GlueJobOperator** for Glue jobs and **RedshiftDataOperator** for Redshift work
- Data is automatically moved through the pipeline as new files arrive

## Deployment

1. Deploy the CloudFormation stack from `DataPlatform.yml`
2. Upload the raw data to the S3 bucket
3. Run the Glue Crawler to create tables in the Data Catalog
4. Airflow DAGs pick up the new data and trigger the processing flow

## Project Goals

This project demonstrates:

- data ingestion and organization
- schema-on-read and schema enforcement
- data cleansing and wrangling
- enrichment with additional business attributes
- analytics-ready output for BI and reporting

## Author

- Nataliia Fedorets