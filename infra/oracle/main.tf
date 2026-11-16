# Vigie data node on Oracle Cloud Always Free (eu-paris-1).
# Sized to the Always Free allowance: A1 2 OCPU / 12 GB, boot + data <= 200 GB total.

terraform {
  required_providers {
    oci = {
      source  = "oracle/oci"
      version = "~> 7.0"
    }
  }
}

provider "oci" {
  config_file_profile = "DEFAULT" # ~/.oci/config
}

variable "tenancy_ocid" { type = string }

variable "ssh_public_key_path" {
  type    = string
  default = "~/.ssh/id_ed25519.pub"
}

# Open to the world until Tailscale is up, then set to a narrow CIDR or remove the rule.
variable "ssh_cidr" {
  type    = string
  default = "0.0.0.0/0"
}

variable "ocpus" {
  type    = number
  default = 2
}

variable "memory_gb" {
  type    = number
  default = 12
}

variable "boot_gb" {
  type    = number
  default = 50 # OCI minimum is 47
}

variable "data_gb" {
  type    = number
  default = 150
}

locals {
  compartment = var.tenancy_ocid # root compartment
}

check "free_storage" {
  assert {
    condition     = var.boot_gb + var.data_gb <= 200
    error_message = "boot_gb + data_gb exceeds the 200 GB Always Free storage."
  }
}

data "oci_identity_availability_domains" "ads" {
  compartment_id = local.compartment
}

data "oci_core_images" "ubuntu" {
  compartment_id           = local.compartment
  operating_system         = "Canonical Ubuntu"
  operating_system_version = "24.04"
  shape                    = "VM.Standard.A1.Flex"
  sort_by                  = "TIMECREATED"
  sort_order               = "DESC"
}

resource "oci_core_vcn" "vigie" {
  compartment_id = local.compartment
  cidr_blocks    = ["10.0.0.0/16"]
  display_name   = "vigie"
  dns_label      = "vigie"
}

resource "oci_core_internet_gateway" "igw" {
  compartment_id = local.compartment
  vcn_id         = oci_core_vcn.vigie.id
  display_name   = "vigie-igw"
}

resource "oci_core_route_table" "public" {
  compartment_id = local.compartment
  vcn_id         = oci_core_vcn.vigie.id
  display_name   = "vigie-public"
  route_rules {
    destination       = "0.0.0.0/0"
    network_entity_id = oci_core_internet_gateway.igw.id
  }
}

resource "oci_core_security_list" "node" {
  compartment_id = local.compartment
  vcn_id         = oci_core_vcn.vigie.id
  display_name   = "vigie-node"

  egress_security_rules {
    destination = "0.0.0.0/0"
    protocol    = "all"
  }

  ingress_security_rules {
    source   = var.ssh_cidr
    protocol = "6" # TCP
    tcp_options {
      min = 22
      max = 22
    }
  }

  # Tailscale direct connections (WireGuard over UDP); without it traffic falls back to DERP relays.
  ingress_security_rules {
    source   = "0.0.0.0/0"
    protocol = "17" # UDP
    udp_options {
      min = 41641
      max = 41641
    }
  }

  # Path MTU discovery.
  ingress_security_rules {
    source   = "0.0.0.0/0"
    protocol = "1" # ICMP
    icmp_options {
      type = 3
      code = 4
    }
  }
}

resource "oci_core_subnet" "public" {
  compartment_id    = local.compartment
  vcn_id            = oci_core_vcn.vigie.id
  cidr_block        = "10.0.1.0/24"
  display_name      = "vigie-public"
  dns_label         = "public"
  route_table_id    = oci_core_route_table.public.id
  security_list_ids = [oci_core_security_list.node.id]
}

resource "oci_core_instance" "node" {
  compartment_id      = local.compartment
  availability_domain = data.oci_identity_availability_domains.ads.availability_domains[0].name
  display_name        = "vigie-node"
  shape               = "VM.Standard.A1.Flex"

  shape_config {
    ocpus         = var.ocpus
    memory_in_gbs = var.memory_gb
  }

  source_details {
    source_type             = "image"
    source_id               = data.oci_core_images.ubuntu.images[0].id
    boot_volume_size_in_gbs = var.boot_gb
  }

  create_vnic_details {
    subnet_id        = oci_core_subnet.public.id
    assign_public_ip = true
    hostname_label   = "node"
  }

  metadata = {
    ssh_authorized_keys = file(pathexpand(var.ssh_public_key_path))
  }

  lifecycle {
    ignore_changes = [source_details[0].source_id] # newer images must not force a rebuild
  }
}

# Separate volume so data survives instance rebuild or reclaim.
resource "oci_core_volume" "data" {
  compartment_id      = local.compartment
  availability_domain = oci_core_instance.node.availability_domain
  display_name        = "vigie-data"
  size_in_gbs         = var.data_gb
  vpus_per_gb         = 10 # Balanced; higher tiers are not free

  lifecycle {
    prevent_destroy = true
  }
}

resource "oci_core_volume_attachment" "data" {
  attachment_type = "paravirtualized" # no iSCSI login needed
  instance_id     = oci_core_instance.node.id
  volume_id       = oci_core_volume.data.id
}

output "public_ip" {
  value = oci_core_instance.node.public_ip
}

output "image" {
  value = data.oci_core_images.ubuntu.images[0].display_name
}
