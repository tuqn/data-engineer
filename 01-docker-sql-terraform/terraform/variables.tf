variable "use_emulator" {
  type    = bool
  default = true
}
variable "project" { default = "de-local" }
variable "region" { default = "us-central1" }
variable "location" { default = "US" }
variable "bucket_name" { default = "de-zoomcamp-lake" }
variable "dataset_id" { default = "ny_taxi" }
