# ---------------------------------------------------------------------------
# Package Lambda Source Code
# ---------------------------------------------------------------------------

data "archive_file" "lambda_zip" {
  type        = "zip"
  source_file = "${path.module}/../src/lambda/fetch_trending.py"
  output_path = "${path.module}/.build/fetch_trending.zip"
}

resource "aws_cloudwatch_log_group" "lambda_ingest" {
  name              = "/aws/lambda/${local.lambda_function_name}"
  retention_in_days = 14
}

# ---------------------------------------------------------------------------
# Ingestion Lambda Function
# Note: AWS_REGION is automatically injected by the AWS Lambda runtime and
# cannot be set explicitly under environment.variables (reserved key).
# ---------------------------------------------------------------------------

resource "aws_lambda_function" "fetch_trending" {
  function_name    = local.lambda_function_name
  description      = "Fetches trending YouTube videos for 10 regions and stores raw JSON in S3."
  role             = aws_iam_role.lambda_ingest.arn
  handler          = "fetch_trending.lambda_handler"
  runtime          = "python3.11"
  filename         = data.archive_file.lambda_zip.output_path
  source_code_hash = data.archive_file.lambda_zip.output_base64sha256
  timeout          = 120
  memory_size      = 256

  environment {
    variables = {
      YOUTUBE_API_KEY   = var.youtube_api_key
      RAW_BUCKET        = aws_s3_bucket.raw.bucket
      DAILY_QUOTA_LIMIT = tostring(var.daily_quota_limit)
      CACHE_TTL_SECONDS = "1800"
      LOG_LEVEL         = "INFO"
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda_ingest,
    aws_iam_role_policy.lambda_ingest,
  ]
}

# ---------------------------------------------------------------------------
# EventBridge Schedule Rule (Every 6 Hours)
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_event_rule" "every_6_hours" {
  name                = "${local.name_prefix}-fetch-schedule"
  description         = "Triggers YouTube trending ingestion Lambda every 6 hours."
  schedule_expression = var.schedule_expression
}

resource "aws_cloudwatch_event_target" "lambda_ingest" {
  rule      = aws_cloudwatch_event_rule.every_6_hours.name
  target_id = "youtube-trending-lambda"
  arn       = aws_lambda_function.fetch_trending.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.fetch_trending.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.every_6_hours.arn
}
