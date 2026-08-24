output "project_id" {
  description = "Atlas project ID"
  value       = data.mongodbatlas_project.demo.id
}

output "cluster_state" {
  description = "Cluster provisioning state (should be IDLE when ready)"
  value       = mongodbatlas_advanced_cluster.demo.state_name
}

output "connection_strings" {
  description = "SRV connection string (no credentials). Use with mongosh or Node driver."
  value       = mongodbatlas_advanced_cluster.demo.connection_strings[0].standard_srv
}

# Print the ready-to-export CONN line. Marked sensitive to avoid accidental log leakage;
# retrieve with: terraform output -raw mongosh_uri
output "mongosh_uri" {
  description = "Full URI including credentials — set as CONN env var"
  value = format(
    "mongodb+srv://%s:%s@%s/verify_demo",
    var.db_username,
    var.db_password,
    split("//", mongodbatlas_advanced_cluster.demo.connection_strings[0].standard_srv)[1]
  )
  sensitive = true
}
