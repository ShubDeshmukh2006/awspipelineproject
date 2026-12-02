AWS Serverless Data Pipeline

A small data pipeline on AWS that takes raw weather CSV data, cleans it, transforms it, and shows it in a QuickSight dashboard.

S3 (raw) -> Lambda -> S3 (processed) -> Glue Crawler -> Glue ETL -> S3 (final) -> QuickSight

Working-
Raw CSVs uploaded to the S3 raw bucket trigger a Lambda function, which removes rows with missing values and saves the cleaned file to a processed bucket a
 Glue reads that file's schema,and a Glue ETL job rounds the values,adds a weather category,renames the columns and writes one CSV to the final bucket.
QuickSight reads the final CSV through manifest.json to build the dashboard
