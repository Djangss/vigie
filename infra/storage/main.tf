# The two Vigie buckets, imported (they predate this file). Keys come only from the shell:
# the provider reads MINIO_USER and MINIO_PASSWORD from the environment. Never put them in a file.
# Provider pin from Hetzner's guide "Creating a Bucket via MinIO Terraform Provider".
terraform {
  required_providers {
    minio = {
      source  = "aminueza/minio"
      version = "3.33.1"
    }
  }
}

# Raw (fsn1) and lake (nbg1) live in different locations: one provider per endpoint.
provider "minio" {
  alias        = "fsn1"
  minio_server = "fsn1.your-objectstorage.com"
  minio_region = "fsn1"
  minio_ssl    = true
}

provider "minio" {
  alias        = "nbg1"
  minio_server = "nbg1.your-objectstorage.com"
  minio_region = "nbg1"
  minio_ssl    = true
}

# Not managed: ACLs beyond private, lifecycle rules, bucket policies (Hetzner's MinIO compatibility has gaps there).
resource "minio_s3_bucket" "raw" {
  provider = minio.fsn1
  bucket   = "vigie--raw"
  acl      = "private"
  lifecycle {
    prevent_destroy = true # raw is immutable and kept (spec §6)
  }
}

resource "minio_s3_bucket" "lake" {
  provider = minio.nbg1
  bucket   = "vigie--lake"
  acl      = "private"
  lifecycle {
    prevent_destroy = true
  }
}
