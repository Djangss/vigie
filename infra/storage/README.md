# Storage buckets (Terraform, run on THOR only)

1. In the shell only, export the Hetzner S3 keys: `export MINIO_USER=... MINIO_PASSWORD=...`. Never write them to a file.
2. First time: `terraform init`, then `terraform import minio_s3_bucket.raw vigie--raw` and `terraform import minio_s3_bucket.lake vigie--lake`.
3. `terraform plan` must say `No changes.`. Never apply a change to a live bucket; `prevent_destroy` blocks any destroy.
4. State is local (`terraform.tfstate`, gitignored) and never synced to the node.
