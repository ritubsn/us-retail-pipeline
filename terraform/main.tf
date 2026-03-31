locals {
  common_labels = {
    project     = "us-retail-pipeline"
    environment = "dev"
    managed_by  = "terraform"
  }

  raw_prefix     = "raw/us_retail/"
  curated_prefix = "processed/us_retail/"
  logs_prefix    = "logs/"
}

resource "google_storage_bucket" "data_lake" {
  name                        = var.bucket_name
  location                    = var.location
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.common_labels

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }
}

resource "google_bigquery_dataset" "warehouse" {
  dataset_id                  = var.bq_dataset_id
  location                    = var.location
  delete_contents_on_destroy  = true
  max_time_travel_hours       = 168
  labels                      = local.common_labels
}
