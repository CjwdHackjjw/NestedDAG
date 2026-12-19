#!/bin/bash

# Exit if any command in this script fails
set -eo pipefail
# Record the last executed command
trap 'last_command=$current_command; current_command=$BASH_COMMAND' DEBUG
# Echo an error message before exiting
trap 'echo "\"${last_command}\" returned exit code $?." >&2' EXIT

if [ "$#" -ne 3 ]; then
    echo "Usage: ./update_node.sh <git_repo_name> <repo_branch_name> <git_repo_url>"
    exit 1
fi

REPO_NAME="$1"
BRANCH_NAME="$2"
REPO_URL="$3"

HOME_DIR="$HOME"
FUNC="update"

echo 'stage: Git update'
export GIT_TERMINAL_PROMPT=0
cd "$HOME_DIR/$REPO_NAME"
git remote set-url origin "$REPO_URL"
timeout --kill-after=10s 300s git fetch origin "$BRANCH_NAME"
git checkout -B "$BRANCH_NAME" FETCH_HEAD

source "$HOME_DIR"/.cargo/env
cd "$HOME_DIR/$REPO_NAME"/node
echo 'stage: release build'
export CARGO_HTTP_TIMEOUT=60 CARGO_NET_RETRY=3
timeout --kill-after=10s 1800s cargo build --release --features benchmark

echo 'stage: binary checks'

test -x "$HOME_DIR/$REPO_NAME/target/release/node"
test -x "$HOME_DIR/$REPO_NAME/target/release/benchmark_client"

cd "$HOME_DIR"
rm -f node
rm -f benchmark_client
ln -s ./"$REPO_NAME"/target/release/node .
ln -s ./"$REPO_NAME"/target/release/benchmark_client .

echo "$FUNC complete"
