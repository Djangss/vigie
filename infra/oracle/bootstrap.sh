#!/usr/bin/env bash
# Bootstrap the Vigie data node (plan Task 8). Run from THOR:
#   TS_AUTHKEY=tskey-... ./infra/oracle/bootstrap.sh <public-ip>
# Must be idempotent: a second run changes nothing (no mkfs, no duplicate fstab line, no reinstall).
# Each remote step runs as root on the node and checks its own result.
set -euo pipefail

IP=${1:?usage: bootstrap.sh <ip>}
SSH_TARGET="ubuntu@$IP"
REPO_ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DATA_SIZE=150G   # the block volume from main.tf (data_gb)

# ---------------------------------------------------------------- remote steps (run as root on the node)

step_data_volume() {
  # Goal: 150 GB volume mounted at /data, by UUID, surviving reboots.
  local devs dev uuid
  devs=$(lsblk -dno NAME,SIZE | awk -v s="$DATA_SIZE" '$2 == s {print "/dev/" $1}')
  [[ $(wc -w <<<"$devs") -eq 1 ]] || { echo "expected exactly one $DATA_SIZE disk, got: '$devs'" >&2; return 1; }
  dev=$devs
  if [[ -z $(blkid -o value -s TYPE "$dev" || true) ]]; then  # blkid exits 2 on a blank disk
    echo "formatting $dev"
    mkfs.ext4 -q -L vigie-data "$dev"
  fi
  uuid=$(blkid -o value -s UUID "$dev")
  grep -q "UUID=$uuid " /etc/fstab || echo "UUID=$uuid /data ext4 defaults,_netdev,nofail 0 2" >>/etc/fstab
  mkdir -p /data
  mountpoint -q /data || mount /data
  mountpoint -q /data || { echo "/data is not mounted" >&2; return 1; }
  echo "data volume: $dev -> /data ($(df -h --output=size /data | tail -1 | tr -d ' '))"
}

step_harden_ssh() {
  # Goal: key-only SSH, no root login, automatic security updates.
  # sshd keeps the FIRST value it reads and drop-ins load in name order: 00- beats cloud-init's 50-.
  printf '%s\n' 'PasswordAuthentication no' 'KbdInteractiveAuthentication no' 'PermitRootLogin no' \
    >/etc/ssh/sshd_config.d/00-vigie.conf
  sshd -t  # invalid config: stop here, before the reload can lock us out
  systemctl reload ssh
  local eff; eff=$(sshd -T)  # not `sshd -T | grep -q`: grep's early exit SIGPIPEs sshd -> rc 141 under pipefail
  grep -qx 'passwordauthentication no' <<<"$eff" || { echo "password auth still on" >&2; return 1; }
  grep -qx 'permitrootlogin no' <<<"$eff" || { echo "root login still allowed" >&2; return 1; }
  export DEBIAN_FRONTEND=noninteractive
  dpkg -s unattended-upgrades >/dev/null 2>&1 || { apt-get update -qq && apt-get install -y -qq unattended-upgrades; }
  echo "ssh: key-only, no root; unattended-upgrades installed"
}

step_docker() {
  # Goal: Docker Engine + compose plugin (arm64) with data-root on /data so Redpanda lands on the 150 GB disk.
  mountpoint -q /data || { echo "/data not mounted: refusing to put Docker on the boot disk" >&2; return 1; }
  mkdir -p /etc/docker /data/docker
  [[ -f /etc/docker/daemon.json ]] || echo '{"data-root": "/data/docker"}' >/etc/docker/daemon.json  # before first start
  if ! docker compose version >/dev/null 2>&1; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -qq && apt-get install -y -qq ca-certificates curl
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
      >/etc/apt/sources.list.d/docker.list
    apt-get update -qq
    apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  fi
  usermod -aG docker ubuntu
  systemctl enable --now docker >/dev/null
  [[ $(docker info --format '{{.DockerRootDir}}') == /data/docker ]] || { echo "docker data-root is not /data/docker" >&2; return 1; }
  echo "docker: $(docker --version | cut -d, -f1), compose $(docker compose version --short), root /data/docker"
}

step_tailscale() {
  # Goal: node reachable as vigie-node over the tailnet, so public port 22 can be closed afterwards.
  command -v tailscale >/dev/null || curl -fsSL https://tailscale.com/install.sh | sh
  if ! tailscale status >/dev/null 2>&1; then  # non-zero while logged out
    tailscale up --authkey "$TS_AUTHKEY" --hostname vigie-node  # key never echoed
  fi
  echo "tailscale: $(tailscale ip -4) as vigie-node"
}

# ---------------------------------------------------------------- local driver

run_remote() {  # ship the named functions to the node and run them as root
  # secrets travel inside stdin, never on the ssh command line (visible in `ps` on the node)
  ssh "$SSH_TARGET" "sudo bash -euo pipefail -s" <<EOF
TS_AUTHKEY=$(printf '%q' "${TS_AUTHKEY:-}")
DATA_SIZE=$(printf '%q' "$DATA_SIZE")
$(declare -f "$@")
$(printf '%s\n' "$@")
EOF
}

sync_code() {
  # Repo is private: push the code from THOR instead of cloning on the node.
  ssh "$SSH_TARGET" 'sudo install -d -o ubuntu -g ubuntu /opt/vigie'
  # excluded files are never deleted on the node by --delete (so its .env survives)
  rsync -a --delete \
    --exclude .git --exclude .venv --exclude .superpowers --exclude __pycache__ --exclude .pytest_cache \
    --exclude deploy/.env --exclude infra/oracle/.terraform --exclude '*.tfstate*' \
    --exclude infra/oracle/terraform.tfvars --exclude infra/oracle/apply.log \
    "$REPO_ROOT/" "$SSH_TARGET:/opt/vigie/"
  rsync -a --chmod=F600 "$REPO_ROOT/deploy/.env" "$SSH_TARGET:/opt/vigie/deploy/.env"
  echo "code synced to /opt/vigie (.env mode 600)"
}

main() {
  [[ -f "$REPO_ROOT/deploy/.env" ]] || { echo "missing deploy/.env (copy .env.example)"; exit 1; }
  for v in AISSTREAM_API_KEY S3_ENDPOINT S3_ACCESS_KEY S3_SECRET_KEY S3_BUCKET; do
    grep -q "^$v=." "$REPO_ROOT/deploy/.env" || { echo "deploy/.env: $v is empty"; exit 1; }
  done
  run_remote step_data_volume step_harden_ssh step_docker
  if [[ -n "${TS_AUTHKEY:-}" ]]; then run_remote step_tailscale; else echo "TS_AUTHKEY unset: skipping tailscale"; fi
  sync_code
  echo "done. next: ssh ubuntu@vigie-node 'cd /opt/vigie/deploy && docker compose up -d --build'"
}

main "$@"
