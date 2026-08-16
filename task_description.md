# Final Project

## General Information

The final project can be completed in one of two ways:
- Using AWS, specifically the S3, Glue, and Redshift services
- Using PySpark locally

Regardless of which option you choose, the data workflow must be orchestrated using Apache Airflow.

**Important!!**
The rest of the task description is written under the assumption that you chose the first approach (AWS). If you choose the second approach, you will need to adapt the task description yourself. In that case, instead of using the words "bucket" or "dataset," use the word "directory."

Of course, you can complete the task using both approaches. While this does not affect the score, it will help you better understand the differences between both approaches.

When using the PySpark option, make sure to do all of the work locally only! A similar task executed in the cloud would be almost indistinguishable from the one done locally (except for the DevOps part — deployment, permission management, etc.). However, using PySpark in the cloud can be expensive!

## Prerequisites

1. The data files for the project are located in the `data` directory, and example code is in the `airflow`, `glue`, and `spark_standalone` folders.
2. The platform architecture is available in the `DataPlatform.yml` file. You need to deploy it using the AWS CloudFormation service:
```bash
aws cloudformation create-stack \
  --stack-name <your_user>-data-platform \
  --template-url file://DataPlatform.yaml \
  --parameters \
    ParameterKey=ProjectName, ParameterValue=<your-user>-data-platform \
    ParameterKey=RedshiftMasterUsername, ParameterValue=admin \
    ParameterKey=RedshiftMasterPassword, ParameterValue=<redshift_password> \
    ParameterKey=AirflowAdminUsername, ParameterValue=admin \
    ParameterKey=AirflowAdminPassword, ParameterValue=<airflow_password> \
    ParameterKey=AirflowBucket, ParameterValue=<airflow_DAG_bucket>
  --capabilities CAPABILITY_NAMED_IAM \
  --region us-east-1
```
You can monitor the deployment in the [AWS CloudFormation console](https://us-east-1.console.aws.amazon.com/cloudformation/home?region=us-east-1).
3. After deployment, go to the `Resources` tab and find `DataLakeBucket`. Copy its name and move the data into the `raw` directory of that bucket:
```bash
aws s3 cp --recursive data s3://<DataLakeBucketName>/raw
```
4. In Glue ETL, you need to process the `raw` data into `bronze` and `silver`.
5. In Redshift, you need to work on populating the `gold` dataset.
6. In a real project, files are stored on an external source and the ingestion stage occurs there. For simplicity, we will run the S3 Glue Data Crawler once, when the `raw` data is loaded:
```bash
aws glue start-crawler --name <GlueCrawlerName>
```
After it runs (about 5 minutes), tables should appear in the [Data Catalog](https://us-east-1.console.aws.amazon.com/glue/home?region=us-east-1#/v2/data-catalog/tables). The ETL process should read from those tables.
7. Go to [Redshift Serverless](https://us-east-1.console.aws.amazon.com/redshiftv2/home?region=us-east-1#serverless-dashboard) and connect to the database in the Data Catalog using the username and password from step 2.
8. DAG files must be moved to the Airflow bucket. The code synchronizes every 5 minutes.

## Requirements

5. Glue/Spark orchestration must be handled by Apache Airflow. Any movement or transformation of data must be managed through Apache Airflow.
6. The pull request must contain a commit history that matches the project legend. If there is only one commit, it will result in **0 points**.

## Background / Story

You work in the Data department of a company that sells consumer electronics. Your team has been assigned the task of analyzing sales by customer geographic location (by state) and by age. To do this, you managed to integrate two data sources: `customers` and `sales`.
For this, you need to develop two data pipelines:

## 1. `process_sales` pipeline

You decide to load data from the raw bucket into `bronze` by reading the file as an external table (schema-on-read), because the file format is `.csv`, and this is the safest approach. You decide to apply a schema where every field in the file is treated as `STRING`. In the `sales` table in the `bronze` dataset, all fields are also `STRING`.

You decide to keep the column names in `bronze` as they are in the source file to make it easier to locate errors, namely:
``` 
CustomerId, PurchaseDate, Product, Price
```

When transferring the data to `silver`, you notice that the data contains some "dirty" values and decide to clean it.

The schema in `silver` already contains the data types that are convenient for analysis. The columns should have names according to the company standards, namely:

```
client_id, purchase_date, product_name, price
```

You decide to partition the data because there is a lot of it and analysts need to run queries based on date.

The data already arrives partitioned — each date is stored in a separate folder.

## 2. `process_customers` pipeline

This data source arrives in a strange way: the vendor does not agree to place the data for each day into a separate folder; instead, they send the full table dump every day. In other words, each subsequent day contains data for all previous days.

You decide not to partition this data because there is not much of it.

You load the data into both the `bronze` and `silver` layers.

In the `silver` table, the columns should be:
``` 
client_id, first_name, last_name, email, registration_date, state
```

In `bronze`, the column names remain as they were originally (the same as in the CSV file).

---------------------------------------------------------------------------
You run both DAGs, and all data transfers successfully.

Analysts review the data in `silver` and notice that some customers have blank fields. The most important missing values are the state names, because without them, it is impossible to do geographic analysis. Data about the customers' age is also missing altogether.
Additionally, the company plans to introduce customer notifications, and some first and last names are incomplete (users tend to fill in either the first name or last name selectively).

To solve the issues above, you agree to integrate a third data source: `user_profiles`.

## 3. `process_user_profiles` pipeline

This data is delivered in JSONLine format. You build a pipeline and transfer it to the `silver` layer. The data has ideal quality.

This pipeline runs manually, not on a schedule.

After all the data is processed successfully, you need to enrich the `customers` data using data from `user_profiles`.

## 4. `enrich_user_profiles` pipeline

This is the only pipeline that writes data to the `gold` layer. In the `gold` dataset, a table named `user_profiles_enriched` must be created as a result of this pipeline. This table contains all data from `silver.customers`, but all first names, last names, and states must be populated using data from `silver.user_profiles`. It should also include all fields that exist in `silver.user_profiles` and are missing from `silver.customers` (for example, `phone_number`).

This pipeline also needs to be run manually (not on a schedule).

Optionally, you can implement logic where `process_user_profiles` triggers `enrich_user_profiles` after a successful run.

In the end, once all pipelines are built, try to answer the following analytical question:

> In which state were the most televisions sold to customers aged 20 to 30 during the first decade of September?

## Notes and Hints
1. Check what the `MERGE` expression does in SQL. It may come in handy.
2. In the context of this task, you should try to apply the following data engineering approaches in practice: Data Cleansing, Data Wrangling, and Data Enrichment
