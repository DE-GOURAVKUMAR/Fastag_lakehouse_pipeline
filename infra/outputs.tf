output "lakehouse_bucket_name" {
  description = "S3 lakehouse bucket created by Terraform."
  value       = aws_s3_bucket.lakehouse.bucket
}

output "glue_database_name" {
  description = "Glue Data Catalog database."
  value       = aws_glue_catalog_database.lakehouse.name
}

output "emr_cluster_id" {
  description = "EMR cluster ID."
  value       = aws_emr_cluster.fastag.id
}

output "emr_cluster_name" {
  description = "EMR cluster name."
  value       = aws_emr_cluster.fastag.name
}

output "emr_cluster_log_uri" {
  description = "S3 location for EMR logs."
  value       = aws_emr_cluster.fastag.log_uri
}

output "emr_subnet_id" {
  description = "Subnet used by the EMR cluster."
  value       = aws_subnet.emr_public.id
}
