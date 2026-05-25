#!/usr/bin/env bash
set -euo pipefail

#
# start-minikube.sh — 使用国内镜像加速启动 Minikube
#
# 功能：
#   1. 配置 Docker 多级镜像加速（DaoCloud / 南京大学 / 网易 / USTC 兜底）
#   2. 预热拉取关键基础镜像（eclipse-temurin, mysql 等）
#   3. 使用阿里云 k8s 镜像仓库启动 Minikube
#
# 用法：
#   bash scripts/minikube/start-minikube.sh            # 默认 4 核 8G
#   CPUS=8 MEMORY=16384 bash scripts/minikube/start-minikube.sh
#

CPUS="${CPUS:-4}"
MEMORY="${MEMORY:-8192}"
DRIVER="${DRIVER:-docker}"

# ── Docker 多级镜像加速 ──────────────────────────────────────────────
MIRRORS=(
  "https://docker.m.daocloud.io"
  "https://docker.nju.edu.cn"
  "https://hub-mirror.c.163.com"
)

configure_docker_mirrors() {
  echo ">>> 配置 Docker 镜像加速（多级兜底）"
  echo "    ${MIRRORS[*]}"
  sudo mkdir -p /etc/docker
  local config
  config=$(printf '    "%s",\n' "${MIRRORS[@]}" | sed '$ s/,$//')
  sudo tee /etc/docker/daemon.json > /dev/null <<EOF
{
  "registry-mirrors": [
${config}
  ],
  "exec-opts": ["native.cgroupdriver=systemd"],
  "log-driver": "json-file",
  "log-opts": {
    "max-size": "100m"
  },
  "storage-driver": "overlay2"
}
EOF
  sudo systemctl daemon-reexec 2>/dev/null || true
  sudo systemctl restart docker
  # 等待 docker 恢复
  sleep 2
  docker info > /dev/null 2>&1 || {
    echo "!!! Docker 重启失败，请检查配置"
    exit 1
  }
}

# 只在 mirror 列表变化时重新配置
current_mirrors=$(docker info --format '{{json .RegistryConfig.Mirrors}}' 2>/dev/null || echo "[]")
needs_reconfig=0
for m in "${MIRRORS[@]}"; do
  if ! echo "$current_mirrors" | grep -q "$m"; then
    needs_reconfig=1
    break
  fi
done
[[ "$needs_reconfig" == "0" ]] || configure_docker_mirrors

# ── 预热关键基础镜像 ──────────────────────────────────────────────────
echo ">>> 预热拉取基础镜像（构建用）"
IMAGES_TO_PREWARM=(
  "eclipse-temurin:21-jre"
  "mysql:8.4"
)
for img in "${IMAGES_TO_PREWARM[@]}"; do
  if docker image inspect "$img" > /dev/null 2>&1; then
    echo "    ✅ $img 已缓存"
  else
    echo "    ⏳ 拉取 $img ..."
    if docker pull "$img"; then
      echo "    ✅ $img 拉取成功"
    else
      echo "    ⚠️  $img 拉取失败，尝试直连镜像仓库..."
      # 兜底：直接从 DaoCloud 镜像仓库拉取
      docker pull "docker.m.daocloud.io/$img" && \
        docker tag "docker.m.daocloud.io/$img" "$img" || \
        echo "    ⚠️  $img 拉取失败，构建时可能重试"
    fi
  fi
done

# ── Minikube 启动 ────────────────────────────────────────────────────
echo ">>> 启动 Minikube (CPUs=$CPUS, Memory=${MEMORY}MB, Driver=$DRIVER)"
minikube start \
  --cpus="$CPUS" \
  --memory="${MEMORY}mb" \
  --driver="$DRIVER" \
  --image-repository=registry.cn-hangzhou.aliyuncs.com/google_containers \
  --image-mirror-country=cn \
  --kubernetes-version=stable

echo ">>> 验证节点状态"
kubectl wait --for=condition=Ready node --all --timeout=60s

echo ">>> 启用 metrics-server（可选）"
minikube addons enable metrics-server 2>/dev/null || true

echo ">>> Minikube 就绪: $(minikube status --format '{{.Host}}')"
minikube ip
