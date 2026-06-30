#!/usr/bin/env bash
# K3s containerd 镜像加速器配置（适用于墙内环境）
# 使用方法: sudo bash scripts/k3s/setup-mirrors.sh
set -euo pipefail

REGISTRIES_FILE="/etc/rancher/k3s/registries.yaml"

log() { echo "[$(date +%H:%M:%S)] $*"; }

if [[ "$(id -u)" != "0" ]]; then
  echo "请使用 sudo 执行此脚本"
  exit 1
fi

log "创建 k3s containerd 镜像加速配置: $REGISTRIES_FILE"

cat > "$REGISTRIES_FILE" <<'EOF'
mirrors:
  docker.io:
    endpoint:
      - "https://docker.m.daocloud.io"
      - "https://dockerhub.azk8s.cn"
      - "https://registry.cn-hangzhou.aliyuncs.com"
  registry-1.docker.io:
    endpoint:
      - "https://docker.m.daocloud.io"
  gcr.io:
    endpoint:
      - "https://gcr.m.daocloud.io"
  ghcr.io:
    endpoint:
      - "https://ghcr.m.daocloud.io"
  quay.io:
    endpoint:
      - "https://quay.m.daocloud.io"
  k8s.gcr.io:
    endpoint:
      - "https://k8s-gcr.m.daocloud.io"
      - "https://registry.cn-hangzhou.aliyuncs.com/google_containers"
EOF

log "配置文件内容:"
cat "$REGISTRIES_FILE"

log "重启 k3s 使配置生效..."
if systemctl is-active --quiet k3s 2>/dev/null; then
  systemctl restart k3s
elif systemctl is-active --quiet k3s-agent 2>/dev/null; then
  systemctl restart k3s-agent
fi

sleep 5
log "验证 k3s 服务状态..."
systemctl status k3s --no-pager 2>/dev/null || systemctl status k3s-agent --no-pager 2>/dev/null || true

log "镜像加速器配置完成。可以通过 kubectl 拉取镜像验证。"
