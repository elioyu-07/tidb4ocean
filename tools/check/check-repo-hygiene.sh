#!/usr/bin/env bash

set -euo pipefail

ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"

failures=0

report() {
    echo "repo hygiene: $1" >&2
    failures=1
}

# Build products, logs, and local IDE state must never be committed. Keep this
# list focused on artifacts that are already ignored by the repository policy.
tracked_artifacts=$(git ls-files | grep -E '(^|/)(bin/|bazel-(bin|out|testlogs|tidb)/|\.idea/|\.vscode/|.*\.log$|coverage\.(out|txt|dat)$|oom_record(/|$)|\.DS_Store$|.*\.test\.bin$)' || true)
if [[ -n "$tracked_artifacts" ]]; then
    report "tracked build/test artifacts found:"
    printf '%s\n' "$tracked_artifacts" >&2
fi

# Reject host-specific paths copied from a developer checkout. Generic fixture
# paths used by URL/redaction tests are intentionally allow-listed here.
host_paths=$(git grep -n -I -E '/home/|/Users/|/mnt/data/' -- ':!docs/research/upstream-asset-inventory.md' ':!tools/check/check-repo-hygiene.sh' || true)
host_paths=$(printf '%s\n' "$host_paths" | grep -v -E '/home/(user/secrets|tidb/tidb\.sock)' || true)
if [[ -n "$host_paths" ]]; then
    report "developer-specific absolute paths found:"
    printf '%s\n' "$host_paths" >&2
fi

# Access tokens must never appear in tracked content. Test fixtures should use
# redacted placeholders rather than token-shaped strings.
credential_patterns=$(git grep -n -I -E 'github_pat_[A-Za-z0-9_]+|ghp_[A-Za-z0-9]+|x-access-token:[^[:space:]]+' -- ':!docs/research/upstream-asset-inventory.md' ':!tools/check/check-repo-hygiene.sh' || true)
if [[ -n "$credential_patterns" ]]; then
    report "credential-shaped strings found:"
    printf '%s\n' "$credential_patterns" >&2
fi

# Keep large generated outputs out of Git while permitting source fixtures and
# generated Go tables that are part of the product tree.
large_files=''
while IFS= read -r -d '' file; do
    [[ -f "$file" ]] || continue
    size=$(wc -c < "$file")
    if (( size > 10 * 1024 * 1024 )); then
        large_files+="$file ($size bytes)\n"
    fi
done < <(git ls-files -z)
if [[ -n "$large_files" ]]; then
    report "tracked files larger than 10 MiB found:"
    printf '%b' "$large_files" >&2
fi

if (( failures != 0 )); then
    exit 1
fi

echo "repo hygiene: clean"
