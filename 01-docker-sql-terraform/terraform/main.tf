terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.6"
    }
  }
}

# use_emulator = true : trỏ provider vào container giả lập, không cần tài khoản GCP.
# use_emulator = false: chạy thật, xác thực bằng `gcloud auth application-default login`.
provider "google" {
  project                 = var.project
  region                  = var.region
  access_token            = var.use_emulator ? "local-emulator" : null
  storage_custom_endpoint = var.use_emulator ? "http://gcs:4443/storage/v1/" : null
}

resource "google_storage_bucket" "lake" {
  name          = var.bucket_name
  location      = var.location
  force_destroy = true # chỉ hợp cho lab: destroy xoá luôn dữ liệu bên trong

  lifecycle_rule {
    condition { age = 1 }
    action { type = "AbortIncompleteMultipartUpload" }
  }
}

# Chỉ tạo khi chạy với GCP thật: provider google bị crash với BigQuery emulator.
resource "google_bigquery_dataset" "warehouse" {
  count      = var.use_emulator ? 0 : 1
  dataset_id = var.dataset_id
  location   = var.location
}

output "bucket_url" { value = google_storage_bucket.lake.url }
output "dataset" { value = one(google_bigquery_dataset.warehouse[*].id) }
