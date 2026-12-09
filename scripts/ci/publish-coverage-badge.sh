#!/usr/bin/env bash
# Publish only the measured SVG to a separate Git ref. The main history stays owner-managed.
set -euo pipefail
source_branch=${1:?Specify the tested branch}
tested=${2:?Specify the tested commit}
overall=${3:?Specify the measured core coverage}
ref=refs/heads/coverage-badges
git check-ref-format "refs/heads/$source_branch"
if [[ ! $tested =~ ^[0-9a-f]{40}$ || ! $overall =~ ^(([0-9]|[1-9][0-9])\.[0-9]{2}|100\.00)%$ ]]; then
    echo 'Expected a commit SHA and a coverage percentage between 0.00% and 100.00%.' >&2
    exit 2
fi

# A manual rerun of an older commit can finish after the new HEAD has already published.
refs=$(git ls-remote --heads origin "refs/heads/$source_branch" "$ref")
current=$(awk -v ref="refs/heads/$source_branch" '$2 == ref {print $1}' <<< "$refs")
if [[ -z $current ]]; then
    echo "Missing source branch $source_branch" >&2
    exit 1
fi
if [[ $current != "$tested" ]]; then
    echo "Skipping superseded measurement for $tested."
    exit 0
fi

blob=$(git hash-object -w --stdin <<SVG
<svg xmlns="http://www.w3.org/2000/svg" width="169" height="20" role="img" aria-labelledby="title desc">
  <title id="title">Core line coverage: $overall</title>
  <desc id="desc">Core C/C++ basic and mock unit tests at commit $tested</desc>
  <rect width="169" height="20" rx="3" fill="#0969da"/>
  <path d="M3 0h110v20H3a3 3 0 0 1-3-3V3a3 3 0 0 1 3-3Z" fill="#424a53"/>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,DejaVu Sans,sans-serif" font-size="11">
    <text x="56" y="14">core line coverage</text>
    <text x="141" y="14">$overall</text>
  </g>
</svg>
SVG
)
tree=$(printf '100644 blob %s\tcore-line-coverage.svg\n' "$blob" | git mktree)
parents=()
if [[ -n $(awk -v ref="$ref" '$2 == ref {print $1}' <<< "$refs") ]]; then
    git fetch --no-tags origin "$ref"
    if [[ $(git rev-parse 'FETCH_HEAD^{tree}') == "$tree" ]]; then exit 0; fi
    parents=(-p FETCH_HEAD)
fi
commit=$(git -c user.name='github-actions[bot]' -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
    commit-tree "$tree" "${parents[@]}" -m "[ci] Publish core coverage for ${tested:0:12}")
git push origin "$commit:$ref"
