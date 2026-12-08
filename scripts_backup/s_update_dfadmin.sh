#!/usr/bin/env bash
set -eo pipefail

repo="$HOME/workspaces/controlplane"
build_tree="$HOME/workspaces/controlplane-dfadmin-build"
destination="$HOME/bin/dfadmin"
tmp_file=""

cleanup() {
    if [ -n "$tmp_file" ]; then
        rm -f -- "$tmp_file"
    fi
}

trap cleanup EXIT
trap 'printf "Failed to update dfadmin at line %s.\n" "$LINENO" >&2' ERR

mkdir -p "$HOME/.cache" "$HOME/bin"
exec 9>"$HOME/.cache/dfadmin-update.lock"
if ! flock -n 9; then
    printf 'Another dfadmin update is already running.\n' >&2
    exit 1
fi

cd "$repo"
printf 'Fetching origin/main...\n'
git fetch origin '+refs/heads/main:refs/remotes/origin/main'
revision=$(git rev-parse 'refs/remotes/origin/main^{commit}')
repo_common=$(git rev-parse --path-format=absolute --git-common-dir)

if [ ! -e "$build_tree" ]; then
    git worktree add --detach "$build_tree" "$revision"
fi
if [ ! -f "$build_tree/.git" ]; then
    printf 'Not a linked Git worktree: %s\n' "$build_tree" >&2
    exit 1
fi
build_common=$(git -C "$build_tree" rev-parse --path-format=absolute --git-common-dir)
if [ "$build_common" != "$repo_common" ]; then
    printf 'Worktree belongs to a different repository: %s\n' "$build_tree" >&2
    exit 1
fi

cd "$build_tree"
worktree_status=$(git status --porcelain --untracked-files=no)
if [ -n "$worktree_status" ]; then
    printf 'Worktree has tracked changes; refusing to switch: %s\n' "$build_tree" >&2
    exit 1
fi
git switch --detach "$revision"
printf 'Building dfadmin at %s...\n' "$revision"
make dfadmin

tmp_file=$(mktemp "$HOME/bin/.dfadmin.XXXXXX")
install -m 755 build/dfadmin "$tmp_file"
cmp -s build/dfadmin "$tmp_file"
"$tmp_file" --help >/dev/null
mv -f -- "$tmp_file" "$destination"
tmp_file=""

printf 'Success: updated %s to origin/main at %s.\n' "$destination" "$revision"
