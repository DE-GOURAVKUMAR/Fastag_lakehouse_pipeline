# Add this file alongside your existing variables.tf.
# These are only the additional variables required by the EMR cluster block.

variable "emr_release_label" {
  description = "Amazon EMR release label."
  type        = string
  default     = "emr-7.9.0"
}

variable "emr_instance_type" {
  description = "EC2 instance type for EMR master and core nodes."
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_instance_count" {
  description = "Number of EMR core nodes. Keep at least one for this lab."
  type        = number
  default     = 1

  validation {
    condition     = var.emr_core_instance_count >= 1
    error_message = "emr_core_instance_count must be at least 1."
  }
}
