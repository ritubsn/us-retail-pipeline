############################################
# GCP Project Configuration
############################################
project_id = "us-retail-pipeline"

############################################
# Region / Location
############################################
region   = "us-central1"
location = "US"

############################################
# Storage (GCS)
############################################
bucket_name = "retail-pipeline-bucket-2026"

# Optional prefixes (used by pipeline)
raw_prefix     = "raw/us_retail"
curated_prefix = "processed/us_retail"
logs_prefix    = "logs/us_retail"

# Storage class
storage_class = "STANDARD"

############################################
# BigQuery
############################################
bq_dataset_id = "us_retail"

# Default raw table name
raw_table_id = "raw_orders"

############################################
# Labels (recommended)
############################################
labels = {
  project     = "us-retail-pipeline"
  environment = "dev"
  owner       = "data-engineering"
}

