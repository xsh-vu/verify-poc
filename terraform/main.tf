# ── Project ──────────────────────────────────────────────────────────────────
data "mongodbatlas_project" "demo" {
  project_id = var.project_id
}

# ── Cluster ───────────────────────────────────────────────────────────────────
# M10: Site A (us-east-1) 3 electable nodes + Site B (us-west-2) 1 read-only node.
# Set multi_region = false to drop Site B and run single-region.
resource "mongodbatlas_advanced_cluster" "demo" {
  project_id   = data.mongodbatlas_project.demo.id
  name         = var.cluster_name
  cluster_type = "REPLICASET"

  replication_specs {
    # Site A — 3 electable nodes (primary + 2 secondaries)
    region_configs {
      provider_name = "AWS"
      region_name   = var.site_a_region
      priority      = 7

      electable_specs {
        instance_size = "M10"
        node_count    = 3
      }

      auto_scaling {
        disk_gb_enabled = false
      }
    }

    # Site B — 1 read-only replica for nearest-read demo
    dynamic "region_configs" {
      for_each = var.multi_region ? [1] : []

      content {
        provider_name = "AWS"
        region_name   = var.site_b_region
        priority      = 0

        read_only_specs {
          instance_size = "M10"
          node_count    = 1
        }

        auto_scaling {
          disk_gb_enabled = false
        }
      }
    }
  }
}

# ── Database user ─────────────────────────────────────────────────────────────
resource "mongodbatlas_database_user" "demo" {
  project_id         = data.mongodbatlas_project.demo.id
  username           = var.db_username
  password           = var.db_password
  auth_database_name = "admin"

  roles {
    role_name     = "readWrite"
    database_name = "verify_demo"
  }
}

# ── IP access list ────────────────────────────────────────────────────────────
resource "mongodbatlas_project_ip_access_list" "demo" {
  project_id = data.mongodbatlas_project.demo.id
  cidr_block = var.allowed_ip
  comment    = "Demo workstation"
}
