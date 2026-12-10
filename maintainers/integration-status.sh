#!/usr/bin/env bash
# Report how the topics merged into an integration build compare with
# their current tips. See INTEGRATION.md. No network access: fetch first to
# compare against the remotes' current state.
#
# Usage: maintainers/integration-status.sh [<integration commit>]   (default: HEAD)
#
# Reads the INTEGRATION.md and maintainers/integration-table.sh committed in
# <integration commit>, not the work tree's. The table must be exactly what
# that integration-table.sh makes of it for that commit: that script
# alone decides the table's history-derived columns, and any difference
# is printed as a diff. Exits 0 when there is none, and every merged
# topic's tips are at its merged sha; 1 otherwise. A topic's tips are
# those of its branch: the topic's name, or the branch a "Fork branch of"
# line names for it.
#
# When INTEGRATION.md names "Landing merge first parent: `<sha>`", the
# first-parent history must have a merge whose first parent is <sha> (the
# landing merge, not a topic). Its second parent must hold the upstream
# `main` named by "Landing merge upstream `main`: `<sha>`", which must be in
# origin/main, and every head of the "## Drafts" and "## Other heads"
# tables; each merge on its first-parent history above that upstream `main`
# must take only commits one of them holds; and each draft's branch must be
# at the head named. A topic whose branch is also a draft is checked as the
# draft.
#
# Scope: this checks only that what INTEGRATION.md names is held. It does
# not check that the "Drafts" table is complete or that the landing's
# upstream `main` is current. Both are checked at each landing, outside this
# script: the table against
#   gh pr list --repo Mic92/tribuchet --author ConnorBaker --state open
# and the named upstream `main` against origin/main after
#   git fetch origin main
# Limit: a head that another listed head holds can be left out of the
# tables without a refusal, since its commits are still held; only the
# check of the table at landing finds it.

set -euo pipefail

rev=${1:-HEAD}
head=$(git rev-parse --verify --quiet "$rev^{commit}") || {
    echo "integration-status: '$rev' is not a commit" >&2
    exit 2
}
manifest=$(git show "$head:INTEGRATION.md" 2>/dev/null) || {
    echo "integration-status: $rev has no INTEGRATION.md" >&2
    exit 2
}

problems=0

# The table as this commit's regenerator makes it from its history.
regenerator=$(git show "$head:maintainers/integration-table.sh" 2>/dev/null) || {
    echo "integration-status: $rev has no maintainers/integration-table.sh" >&2
    exit 2
}
regenerated=$(bash -c "$regenerator" integration-table.sh "$head" - <<<"$manifest") || {
    echo "MISMATCH: integration-table.sh refuses this commit or its INTEGRATION.md (above)"
    exit 1
}
if [[ $regenerated != "$manifest" ]]; then
    echo "MISMATCH: INTEGRATION.md differs from what integration-table.sh makes of it:"
    diff -u --label committed --label regenerated <(printf '%s\n' "$manifest") <(printf '%s\n' "$regenerated") || true
    problems=1
fi

# The merged topics and heads, from the regenerated table (the regenerator
# refuses any row-shaped line outside the table).
declare -a merged_topics=() merged_shas=()
rows=$(awk -F'|' '/^\| [0-9]+ \|/ { t = $3; h = $4; gsub(/[ `]/, "", t); gsub(/[ `]/, "", h); print t, h }' <<<"$regenerated")
while read -r topic sha; do
    merged_topics+=("$topic")
    merged_shas+=("$sha")
done <<<"$rows"

# A topic whose branch has another name: "Fork branch of `<topic>`: `<branch>`".
declare -A branch_of=()
# shellcheck disable=SC2016 # the backticks are literal
named=$(sed -n 's/^Fork branch of `\([^`]*\)`: `\([^`]*\)`$/\1 \2/p' <<<"$manifest")
while read -r topic branch; do
    [[ -n $topic ]] || continue
    if [[ -v branch_of[$topic] ]]; then
        echo "MISMATCH: two fork branches named for $topic"
        problems=1
    fi
    branch_of[$topic]=$branch
done <<<"$named"
for topic in "${!branch_of[@]}"; do
    merged=false
    for t in "${merged_topics[@]}"; do
        if [[ $t == "$topic" ]]; then
            merged=true
        fi
    done
    if ! $merged; then
        echo "MISMATCH: a fork branch is named for $topic, which no merge merges"
        problems=1
    fi
done

# status <merged sha> <tip>: UP-TO-DATE, BEHIND (the tip has newer commits)
# or REWRITTEN (the tip does not contain the merged sha).
status() {
    if [[ $2 == "$1" ]]; then
        echo "UP-TO-DATE"
    elif git merge-base --is-ancestor "$1" "$2"; then
        echo "BEHIND ($(git rev-list --count "$1..$2") commits)"
    else
        echo "REWRITTEN"
    fi
}

# The rows of the drafts table ("| #<n> | `branch` | `sha` |") and of the
# other heads table ("| `sha` | subject |").
declare -a draft_prs=() draft_branches=() draft_shas=() other_shas=()
declare -A draft_of=()
section=
while IFS= read -r line; do
    if [[ $line == '## '* ]]; then
        section=${line#'## '}
        continue
    fi
    [[ $line == '| '* ]] || continue
    IFS='|' read -r _ c1 c2 c3 _ <<<"$line"
    c1=${c1//[[:space:]\`]/}
    c2=${c2//[[:space:]\`]/}
    c3=${c3//[[:space:]\`]/}
    if [[ $section == Drafts && $c1 =~ ^#[0-9]+$ ]]; then
        draft_prs+=("$c1")
        draft_branches+=("$c2")
        draft_shas+=("$c3")
        draft_of[$c2]=$c1
    elif [[ $section == "Other heads" && $c1 =~ ^[0-9a-f]+$ ]]; then
        other_shas+=("$c1")
    fi
done <<<"$manifest"

# The landing merge: the merge on the first-parent history whose first
# parent is the one INTEGRATION.md names.
# shellcheck disable=SC2016 # the backticks are literal
last=$(sed -n 's/^Landing merge first parent: `\([0-9a-f]\{40\}\)`$/\1/p' <<<"$manifest")
# shellcheck disable=SC2016 # the backticks are literal
landing_main=$(sed -n 's/^Landing merge upstream `main`: `\([0-9a-f]\{40\}\)`$/\1/p' <<<"$manifest")
landing=
if [[ -n $last ]]; then
    chain=$(git rev-list --first-parent --parents "$head" "^$last") || {
        echo "MISMATCH: $last is not a commit here"
        chain=
        problems=1
    }
    while read -r commit parent1 parent2 rest; do
        if [[ -n $parent2 && $parent1 == "$last" ]]; then
            if [[ -n $rest ]]; then
                echo "MISMATCH: the landing merge $commit is an octopus merge"
                problems=1
            fi
            landing=$parent2
        fi
    done <<<"$chain"
    if [[ -z $landing ]]; then
        echo "MISMATCH: no merge on the first-parent history of $rev has first parent $last"
        problems=1
    fi
fi

# branch_tip <branch> <sha>: compare <branch> and fork/<branch> with <sha>.
branch_tip() {
    local found=false ref tip st
    for ref in "refs/heads/$1" "refs/remotes/fork/$1"; do
        tip=$(git rev-parse --verify --quiet "$ref^{commit}") || continue
        found=true
        st=$(status "$2" "$tip")
        [[ $st == UP-TO-DATE ]] || problems=1
        printf '    %-45s %s  %s\n' "${ref#refs/*/}" "$tip" "$st"
    done
    if ! $found; then
        echo "    MISSING (neither $1 nor fork/$1 exists)"
        problems=1
    fi
}

echo
echo "Integration $(git rev-parse --short "$head")"
echo
for i in "${!merged_topics[@]}"; do
    topic=${merged_topics[i]}
    sha=${merged_shas[i]}
    branch=${branch_of[$topic]-$topic}
    if [[ -n ${draft_of[$branch]-} ]]; then
        echo "$((i + 1)). $topic merged at $sha: now draft ${draft_of[$branch]}, checked below"
    else
        echo "$((i + 1)). $topic merged at $sha"
        branch_tip "$branch" "$sha"
    fi
done

if [[ -z $landing ]]; then
    if ((${#draft_prs[@]} + ${#other_shas[@]} > 0)); then
        echo "MISMATCH: INTEGRATION.md lists drafts or other heads, but no landing merge"
        problems=1
    fi
    exit "$problems"
fi

echo
echo "Landing merge: second parent $landing, upstream main $landing_main"
upstream=$(git rev-parse --verify --quiet "refs/remotes/origin/main^{commit}") || {
    echo "MISSING: origin/main does not exist"
    upstream=
    problems=1
}
if [[ -z $landing_main ]] || ! git merge-base --is-ancestor "$landing_main" "$landing" 2>/dev/null; then
    echo "MISMATCH: the second parent does not hold upstream main '$landing_main'"
    problems=1
    landing_main=
elif [[ -n $upstream ]] && ! git merge-base --is-ancestor "$landing_main" "$upstream"; then
    echo "MISMATCH: upstream main $landing_main is not in origin/main $upstream"
    problems=1
fi
declare -a held=()
for sha in "${draft_shas[@]}" "${other_shas[@]}"; do
    if git merge-base --is-ancestor "$sha" "$landing" 2>/dev/null; then
        held+=("$sha")
    else
        echo "MISMATCH: the second parent does not hold $sha"
        problems=1
    fi
done
# Commits of the second parent that no listed head nor upstream main holds;
# a merge on its first-parent line may take none of them.
declare -A unheld=()
if [[ -n $landing_main ]]; then
    commits=$(git rev-list "$landing" --not "${held[@]}" "$landing_main")
    for c in $commits; do
        unheld[$c]=1
    done
    while read -r commit _ merged; do
        for p in $merged; do
            if [[ -n ${unheld[$p]-} ]]; then
                echo "MISMATCH: merge $commit takes $p, which no listed head holds"
                problems=1
            fi
        done
    done < <(git rev-list --first-parent --parents "$landing" --not "$landing_main")
fi

echo
echo "Draft tips (a local branch or fork/)"
for i in "${!draft_prs[@]}"; do
    echo "${draft_prs[i]}. ${draft_branches[i]} at ${draft_shas[i]}"
    branch_tip "${draft_branches[i]}" "${draft_shas[i]}"
done

exit "$problems"
