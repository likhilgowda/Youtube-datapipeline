variable "project_name" {
  description = "Base name prefix for all YouTube Trending pipeline resources."
  type        = string
  default     = "youtube-trending"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "project_name must contain only lowercase letters, numbers, and hyphens."
  }
}

variable "environment" {
  description = "Deployment environment name (dev, staging, prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region where pipeline resources are deployed."
  type        = string
  default     = "us-east-1"
}

variable "youtube_api_key" {
  description = "YouTube Data API v3 key used by the ingestion Lambda."
  type        = string
  sensitive   = true

  validation {
    condition     = length(trimspace(var.youtube_api_key)) > 0
    error_message = "youtube_api_key must not be empty."
  }
}

variable "schedule_expression" {
  description = "EventBridge schedule expression for triggering Lambda ingestion."
  type        = string
  default     = "rate(6 hours)"
}

variable "raw_glacier_transition_days" {
  description = "Number of days before raw JSON objects transition to Glacier storage."
  type        = number
  default     = 90

  validation {
    condition     = var.raw_glacier_transition_days >= 1
    error_message = "raw_glacier_transition_days must be at least 1."
  }
}

variable "glue_worker_type" {
  description = "AWS Glue worker type (G.1X keeps on-demand costs low)."
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["G.025X", "G.1X", "G.2X"], var.glue_worker_type)
    error_message = "glue_worker_type must be G.025X, G.1X, or G.2X."
  }
}

variable "glue_number_of_workers" {
  description = "Number of on-demand AWS Glue workers."
  type        = number
  default     = 2

  validation {
    condition     = var.glue_number_of_workers >= 2
    error_message = "glue_number_of_workers must be at least 2."
  }
}

variable "glue_job_schedule" {
  description = "Cron schedule for AWS Glue ETL job (UTC), offset after ingestion."
  type        = string
  default     = "cron(15 */6 * * ? *)"
}

variable "glue_crawler_schedule" {
  description = "Cron schedule for AWS Glue Crawler (UTC) to refresh Athena partitions."
  type        = string
  default     = "cron(30 */6 * * ? *)"
}

variable "daily_quota_limit" {
  description = "Daily YouTube Data API v3 quota unit budget."
  type        = number
  default     = 10000
}
