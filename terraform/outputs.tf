# ---------------------------------------------------------------------------
# S3 Bucket Names & ARNs
# ---------------------------------------------------------------------------

output "raw_bucket_name" {
  description = "Name of the S3 bucket storing raw YouTube trending JSON files."
  value       = aws_s3_bucket.raw.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the S3 bucket storing raw YouTube trending JSON files."
  value       = aws_s3_bucket.raw.arn
}

output "processed_bucket_name" {
  description = "Name of the S3 bucket storing transformed Parquet data and Glue scripts."
  value       = aws_s3_bucket.processed.bucket
}

output "processed_bucket_arn" {
  description = "ARN of the S3 bucket storing transformed Parquet data and Glue scripts."
  value       = aws_s3_bucket.processed.arn
}

output "athena_results_bucket_name" {
  description = "Name of the S3 bucket storing Athena query results."
  value       = aws_s3_bucket.athena_results.bucket
}

output "athena_results_bucket_arn" {
  description = "ARN of the S3 bucket storing Athena query results."
  value       = aws_s3_bucket.athena_results.arn
}

# ---------------------------------------------------------------------------
# Compute, Catalog & Analytics ARNs
# ---------------------------------------------------------------------------

output "lambda_function_name" {
  description = "Name of the YouTube ingestion Lambda function."
  value       = aws_lambda_function.fetch_trending.function_name
}

output "lambda_function_arn" {
  description = "ARN of the YouTube ingestion Lambda function."
  value       = aws_lambda_function.fetch_trending.arn
}

output "eventbridge_rule_arn" {
  description = "ARN of the 6-hour EventBridge ingestion schedule rule."
  value       = aws_cloudwatch_event_rule.every_6_hours.arn
}

output "glue_database_name" {
  description = "Name of the AWS Glue Data Catalog database."
  value       = aws_glue_catalog_database.youtube_trending.name
}

output "glue_database_arn" {
  description = "ARN of the AWS Glue Data Catalog database."
  value       = aws_glue_catalog_database.youtube_trending.arn
}

output "glue_job_name" {
  description = "Name of the AWS Glue PySpark transformation job."
  value       = aws_glue_job.transform_trending.name
}

output "glue_job_arn" {
  description = "ARN of the AWS Glue PySpark transformation job."
  value       = aws_glue_job.transform_trending.arn
}

output "glue_crawler_name" {
  description = "Name of the AWS Glue Crawler."
  value       = aws_glue_crawler.processed_trending.name
}

output "glue_crawler_arn" {
  description = "ARN of the AWS Glue Crawler."
  value       = aws_glue_crawler.processed_trending.arn
}

output "athena_workgroup_name" {
  description = "Name of the Amazon Athena analytics workgroup."
  value       = aws_athena_workgroup.youtube_analytics.name
}

output "athena_workgroup_arn" {
  description = "ARN of the Amazon Athena analytics workgroup."
  value       = aws_athena_workgroup.youtube_analytics.arn
}

# ---------------------------------------------------------------------------
# IAM Role ARNs
# ---------------------------------------------------------------------------

output "lambda_iam_role_arn" {
  description = "ARN of the least-privilege Lambda execution role."
  value       = aws_iam_role.lambda_ingest.arn
}

output "glue_etl_iam_role_arn" {
  description = "ARN of the least-privilege Glue ETL service role."
  value       = aws_iam_role.glue_etl.arn
}

output "glue_crawler_iam_role_arn" {
  description = "ARN of the least-privilege Glue Crawler service role."
  value       = aws_iam_role.glue_crawler.arn
}
