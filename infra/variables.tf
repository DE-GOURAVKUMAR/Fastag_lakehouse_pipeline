variable "aws_region" {
  description = "AWS region. Use ap-south-1 for the Mumbai learning environment."
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Prefix for project resources."
  type        = string
  default     = "fastag-lakehouse-lab"
}

variable "glue_database_name" {
  description = "Glue Data Catalog database name."
  type        = string
  default     = "fastag_lakehouse"
}

variable "athena_bytes_scanned_cutoff" {
  description = "Maximum bytes scanned by a single Athena query (10 GB default)."
  type        = number
  default     = 10000000000
}

variable "emr_vpc_cidr" {
  description = "Dedicated VPC CIDR for the ephemeral EMR learning cluster."
  type        = string
  default     = "10.0.0.0/16"
}

variable "emr_subnet_cidr" {
  description = "Public subnet CIDR for ephemeral EMR nodes."
  type        = string
  default     = "10.0.1.0/24"
}
