provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project                                    = var.project_name
      Environment                                = "learning"
      ManagedBy                                  = "terraform"
      "for-use-with-amazon-emr-managed-policies" = "true"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

# Select an AZ that is actually available to this account in this region.
data "aws_availability_zones" "available" {
  state = "available"
}

resource "random_id" "suffix" {
  byte_length = 4
}

# ----------------------------- S3 lakehouse -----------------------------
resource "aws_s3_bucket" "lakehouse" {
  bucket        = "${var.project_name}-${random_id.suffix.hex}"
  force_destroy = false
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  bucket                  = aws_s3_bucket.lakehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

resource "aws_s3_bucket_policy" "https_only" {
  bucket     = aws_s3_bucket.lakehouse.id
  depends_on = [aws_s3_bucket_public_access_block.lakehouse]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource = [
        aws_s3_bucket.lakehouse.arn,
        "${aws_s3_bucket.lakehouse.arn}/*"
      ]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

# ----------------------------- Glue + Athena ----------------------------
resource "aws_glue_catalog_database" "lakehouse" {
  name         = var.glue_database_name
  description  = "FASTag event-driven Iceberg lakehouse learning project"
  location_uri = "s3://${aws_s3_bucket.lakehouse.bucket}/warehouse/"
}

resource "aws_athena_workgroup" "lab" {
  name = "${var.project_name}-wg"
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# ----------------------------- EMR network ------------------------------
# A public subnet is used so a short-lived EMR cluster can reach Confluent
# Cloud and Maven without a NAT Gateway. S3 traffic uses a Gateway endpoint.
# EMR creates managed security groups because this starter does not supply
# custom group IDs; inspect the generated rules and do not attach a key pair
# for the no-SSH learning flow. For production, use private networking.
resource "aws_vpc" "emr" {
  cidr_block           = var.emr_vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags = {
    Name = "${var.project_name}-emr-vpc"

    "for-use-with-amazon-emr-managed-policies" = "true"
  }
}

resource "aws_internet_gateway" "emr" {
  vpc_id = aws_vpc.emr.id
}

resource "aws_subnet" "emr_public" {
  vpc_id                  = aws_vpc.emr.id
  cidr_block              = var.emr_subnet_cidr
  map_public_ip_on_launch = true
  availability_zone       = "${var.aws_region}a"

  tags = {
    Name = "${var.project_name}-emr-subnet"

    "for-use-with-amazon-emr-managed-policies" = "true"
  }
}

resource "aws_route_table" "emr_public" {
  vpc_id = aws_vpc.emr.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.emr.id
  }
}

resource "aws_route_table_association" "emr_public" {
  subnet_id      = aws_subnet.emr_public.id
  route_table_id = aws_route_table.emr_public.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.emr.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.emr_public.id]
}


# Required by AmazonEMRServicePolicy_v2

resource "aws_ec2_tag" "emr_vpc_policy_tag" {
  resource_id = aws_vpc.emr.id
  key         = "for-use-with-amazon-emr-managed-policies"
  value       = "true"
}

resource "aws_ec2_tag" "emr_subnet_policy_tag" {
  resource_id = aws_subnet.emr_public.id
  key         = "for-use-with-amazon-emr-managed-policies"
  value       = "true"
}


# ----------------------------- EMR IAM -----------------------------------
resource "aws_iam_role" "emr_service" {
  name = "${var.project_name}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "elasticmapreduce.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_service" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

# EMR managed scaling requires a separate role that Application Auto Scaling
# can assume to resize core/task instance groups.
resource "aws_iam_role" "emr_autoscaling" {
  name = "${var.project_name}-emr-autoscaling"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "application-autoscaling.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
        ArnLike = {
          "aws:SourceArn" = "arn:${data.aws_partition.current.partition}:application-autoscaling:${var.aws_region}:${data.aws_caller_identity.current.account_id}:scalable-target/*"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_autoscaling" {
  role       = aws_iam_role.emr_autoscaling.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AmazonElasticMapReduceforAutoScalingRole"
}

resource "aws_iam_role" "emr_ec2" {
  name = "${var.project_name}-emr-ec2"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_instance_profile" "emr_ec2" {
  # EMR requires the instance profile name to match its role name.
  name = aws_iam_role.emr_ec2.name
  role = aws_iam_role.emr_ec2.name
}

resource "aws_secretsmanager_secret" "confluent" {
  name                    = "${var.project_name}/confluent"
  description             = "Confluent Cloud credentials for the FASTag EMR lab. Secret value is added manually, not stored in Terraform state."
  recovery_window_in_days = 7
}

resource "aws_cloudwatch_log_group" "emr" {
  name              = "/aws/emr/${var.project_name}"
  retention_in_days = 7
}


resource "aws_iam_role_policy" "emr_custom_role_passrole" {
  name = "${var.project_name}-emr-custom-passrole"
  role = aws_iam_role.emr_service.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid      = "PassCustomEmrEc2Role"
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = aws_iam_role.emr_ec2.arn

        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ec2.amazonaws.com"
          }
        }
      },
      {
        Sid      = "PassCustomAutoScalingRole"
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = aws_iam_role.emr_autoscaling.arn

        Condition = {
          StringEquals = {
            "iam:PassedToService" = "application-autoscaling.amazonaws.com"
          }
        }
      }
    ]
  })
}


resource "aws_iam_role_policy" "emr_ec2_access" {
  name = "${var.project_name}-emr-data-access"
  role = aws_iam_role.emr_ec2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "LakehouseBucketList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = [aws_s3_bucket.lakehouse.arn]
      },
      {
        Sid    = "LakehouseObjectReadWrite"
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
          "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"
        ]
        Resource = ["${aws_s3_bucket.lakehouse.arn}/*"]
      },
      {
        Sid    = "GlueCatalogMetadata"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetDatabases", "glue:CreateDatabase", "glue:UpdateDatabase",
          "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
          "glue:GetPartitions", "glue:BatchGetPartition", "glue:BatchCreatePartition", "glue:BatchDeletePartition"
        ]
        Resource = [
          "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}",
          "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_database_name}/*"
        ]
      },
      {
        Sid      = "ReadConfluentCredentials"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [aws_secretsmanager_secret.confluent.arn]
      },
      {
        Sid    = "CloudWatchMetricsAndLogs"
        Effect = "Allow"
        Action = [
          "cloudwatch:PutMetricData",
          "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents",
          "logs:DescribeLogGroups", "logs:DescribeLogStreams"
        ]
        Resource = "*"
      }
    ]
  })
}


# ----------------------------- CloudWatch alarms -------------------------
resource "aws_cloudwatch_metric_alarm" "emr_step_failure" {
  alarm_name          = "${var.project_name}-emr-step-failure"
  alarm_description   = "An EMR Spark step reported a failure."
  namespace           = "FASTag/LakehouseLab"
  metric_name         = "EMRStepFailure"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "kafka_offset_lag" {
  alarm_name          = "${var.project_name}-kafka-offset-lag"
  alarm_description   = "Spark reports more than the configured Kafka offsets behind latest."
  namespace           = "FASTag/LakehouseLab"
  metric_name         = "KafkaMaxOffsetsBehindLatest"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 10000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}


# ----------------------------- EMR cluster -------------------------------
resource "time_sleep" "wait_for_emr_iam" {
  depends_on = [
    aws_iam_role_policy_attachment.emr_service,
    aws_iam_role_policy_attachment.emr_autoscaling,
    aws_iam_role_policy.emr_custom_role_passrole
  ]

  create_duration = "60s"
}

resource "aws_emr_cluster" "fastag" {
  name          = "${var.project_name}-fastag-emr"
  release_label = var.emr_release_label
  applications  = ["Spark", "Hadoop"]

  service_role     = aws_iam_role.emr_service.arn
  autoscaling_role = aws_iam_role.emr_autoscaling.arn

  ec2_attributes {
    subnet_id        = aws_subnet.emr_public.id
    instance_profile = aws_iam_instance_profile.emr_ec2.arn
  }

  master_instance_group {
    instance_type  = var.emr_instance_type
    instance_count = 1

    ebs_config {
      size                 = 32
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.emr_instance_type
    instance_count = var.emr_core_instance_count

    ebs_config {
      size                 = 32
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  configurations_json = jsonencode([
    {
      Classification = "spark"
      Properties = {
        maximizeResourceAllocation = "true"
      }
    }
  ])

  log_uri = "s3://${aws_s3_bucket.lakehouse.bucket}/emr-logs/"

  keep_job_flow_alive_when_no_steps = true
  termination_protection            = false
  scale_down_behavior               = "TERMINATE_AT_TASK_COMPLETION"

  # Automatically terminate an idle learning cluster after one hour.
  auto_termination_policy {
    idle_timeout = 3600
  }

  tags = {
    Name                                       = "${var.project_name}-fastag-emr"
    "for-use-with-amazon-emr-managed-policies" = "true"
  }

  depends_on = [
    aws_iam_role_policy_attachment.emr_service,
    aws_iam_role_policy_attachment.emr_autoscaling,
    aws_iam_role_policy.emr_ec2_access,
    aws_iam_instance_profile.emr_ec2,
    aws_route_table_association.emr_public,
    aws_vpc_endpoint.s3,
    aws_iam_role_policy_attachment.emr_service,
    aws_iam_role_policy_attachment.emr_autoscaling,
    aws_iam_role_policy.emr_custom_role_passrole,
    time_sleep.wait_for_emr_iam
  ]

  # Protect against accidental terraform destroy. Remove deliberately
  # when you intend to destroy this cluster.
  lifecycle {
    prevent_destroy = true
  }
}
