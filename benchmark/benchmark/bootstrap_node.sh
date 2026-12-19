#!/bin/bash

# Exit if any command in this script fails
set -e
# Record the last executed command
trap 'last_command=$current_command; current_command=$BASH_COMMAND' DEBUG
# Echo an error message before exiting
trap 'echo "\"${last_command}\" returned exit code $?." >&2' EXIT

if [ "$#" -ne 3 ]; then
    echo "Usage: ./bootstrap_node.sh <git_repo_url> <git_repo_name> <repo_branch_name>"
    exit 1
fi

REPO_URL="$1"
REPO_NAME="$2"
BRANCH_NAME="$3"

HOME_DIR="$HOME"
FUNC="install"

# Wait until any concurrent package manager operation releases its lock.
while sudo fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1 || sudo fuser /var/lib/dpkg/lock >/dev/null 2>&1; do
    sleep 3
done

# Backup limits.conf
LIMITS="/etc/security/limits.conf"
if [ ! -f "$LIMITS".bak ]; then
    sudo cp "$LIMITS" "$LIMITS".bak
fi

# Overwrite default file limits. Essential for large networks (200+).
printf "* soft     nproc          65535 \n\
* hard     nproc          65535 \n\
* soft     nofile         65535 \n\
* hard     nofile         65535 \n\
root soft     nproc          65535 \n\
root hard     nproc          65535 \n\
root soft     nofile         65535 \n\
root hard     nofile         65535\n" | sudo tee "$LIMITS" >/dev/null

sudo sysctl -w fs.nr_open=65535
sudo sysctl -w net.core.somaxconn=65535
sudo sysctl -w net.ipv4.tcp_tw_reuse=1
sudo sysctl -w net.ipv4.tcp_rmem="4096 87380 33554432"
sudo sysctl -w net.ipv4.tcp_wmem="4096 65535 33554432"

echo "ulimit -n 65535" >> "$HOME_DIR/.bashrc"
echo "ulimit -n 65535" >> "$HOME_DIR/.profile"

# Update the distro
sudo apt-get update
sudo apt-get -y autoremove
sudo apt-get -y install build-essential cmake pkg-config zlib1g-dev clang tmux git curl iproute2

# Install rust via the domestic mirror (non-interactive).
export RUSTUP_DIST_SERVER=https://rsproxy.cn
export RUSTUP_UPDATE_ROOT=https://rsproxy.cn/rustup
if [ ! -x "$HOME_DIR/.cargo/bin/rustup" ]; then
    curl --proto "=https" --tlsv1.2 -sSf https://rsproxy.cn/rustup-init.sh | sh -s -- -y
fi
source "$HOME_DIR"/.cargo/env
mkdir -p "$HOME_DIR/.cargo"
printf '[source.crates-io]\nreplace-with = "rsproxy"\n\n[source.rsproxy]\nregistry = "sparse+https://rsproxy.cn/index/"\n\n[registries.rsproxy]\nindex = "sparse+https://rsproxy.cn/index/"\n' > "$HOME_DIR/.cargo/config.toml"
rustup default stable

cd "$HOME_DIR"

if [ -d "$REPO_NAME/.git" ]; then
    cd "$REPO_NAME"
    git remote set-url origin "$REPO_URL"
    git fetch origin "$BRANCH_NAME"
    git checkout -B "$BRANCH_NAME" FETCH_HEAD
else
    git clone --branch "$BRANCH_NAME" "$REPO_URL" "$REPO_NAME"
fi

echo "$FUNC complete"
