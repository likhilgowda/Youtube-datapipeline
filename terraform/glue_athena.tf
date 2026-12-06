# ---------------------------------------------------------------------------
# Glue Data Catalog Database
# ---------------------------------------------------------------------------

resource "aws_glue_catalog_database" "youtube_trending" {
  name        = local.glue_database_name
  description = "YouTube trending videos analytics database (curated Parquet tables)."
}

# ---------------------------------------------------------------------------
# Glue PySpark ETL Job (On-demand G.1X to keep costs low)
# ---------------------------------------------------------------------------

resource "aws_glue_job" "transform_trending" {
  name              = local.glue_job_name
  description       = "Transforms raw YouTube trending JSON into deduplicated, partitioned Parquet."
  role_arn          = aws_iam_role.glue_etl.arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  max_retries       = 1
  timeout           = 30

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.processed.bucket}/${aws_s3_object.glue_script.key}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--TempDir"                          = "s3://${aws_s3_bucket.processed.bucket}/temp/"
    "--RAW_BUCKET"                       = aws_s3_bucket.raw.bucket
    "--PROCESSED_BUCKET"                 = aws_s3_bucket.processed.bucket
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.youtube_trending.name
  }

  depends_on = [
    aws_s3_object.glue_script,
    aws_iam_role_policy.glue_etl,
  ]
}

resource "aws_glue_trigger" "transform_schedule" {
  name     = "${local.name_prefix}-transform-schedule"
  type     = "SCHEDULED"
  schedule = var.glue_job_schedule

  actions {
    job_name = aws_glue_job.transform_trending.name
  }
}

# ---------------------------------------------------------------------------
# Glue Crawler (Creates & updates Athena-queryable tables in Data Catalog)
# ---------------------------------------------------------------------------

resource "aws_glue_crawler" "processed_trending" {
  name          = local.glue_crawler_name
  description   = "Crawls processed Parquet partitions to maintain Athena tables."
  database_name = aws_glue_catalog_database.youtube_trending.name
  role          = aws_iam_role.glue_crawler.arn
  schedule      = var.glue_crawler_schedule

  s3_target {
    path = "s3://${aws_s3_bucket.processed.bucket}/processed/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })

  depends_on = [aws_iam_role_policy.glue_crawler]
}

# ---------------------------------------------------------------------------
# Athena Workgroup (Enforces query output bucket & scan cutoff)
# ---------------------------------------------------------------------------

resource "aws_athena_workgroup" "youtube_analytics" {
  name        = "${local.name_prefix}-analytics"
  description = "Workgroup for querying curated YouTube trending Parquet tables."
  state       = "ENABLED"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10737418240 # 10 GB safety guardrail

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/query-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
