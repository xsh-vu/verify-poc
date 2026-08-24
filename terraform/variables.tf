variable "project_id" {
  description = "Existing MongoDB Atlas project ID"
  type        = string
}

variable "cluster_name" {
  description = "Atlas cluster name"
  type        = string
  default     = "verify-demo"
}

# Atlas region names use underscore format: US_EAST_1, EU_WEST_1, etc.
variable "site_a_region" {
  description = "Primary region (Site A) — Atlas format, e.g. US_EAST_1"
  type        = string
  default     = "US_EAST_1"
}

variable "site_b_region" {
  description = "Read-only replica region (Site B) — Atlas format, e.g. US_WEST_2. Used only when multi_region = true."
  type        = string
  default     = "US_WEST_2"
}

variable "multi_region" {
  description = "When true, adds a read-only node in site_b_region to demo nearest-read latency."
  type        = bool
  default     = true
}

variable "db_username" {
  description = "MongoDB database user created in verify_demo"
  type        = string
  default     = "verify_demo"
}

variable "db_password" {
  description = "Password for the database user"
  type        = string
  sensitive   = true
}

variable "allowed_ip" {
  description = "Your public IP in CIDR notation, e.g. 1.2.3.4/32"
  type        = string
}
