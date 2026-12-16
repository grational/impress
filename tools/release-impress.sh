#!/usr/bin/env bash
set -euo pipefail

fail() {
	echo "$1" >&2
	exit 1
}

dry_run=false
if [[ ${1:-} == --dry-run || ${1:-} == -n ]]; then
	dry_run=true
	shift
fi

version=${1:-}
version=${version#v}
[[ $# == 1 && $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "Usage: ${0##*/} [--dry-run] VERSION"
cd "$(dirname "$0")/.."
commit=$(git rev-parse HEAD)

# The public names and the variants a client expects to resolve.
variants=(
	"v$version g6"
	"v$version-g5 g5"
	"v$version-g4 g4"
	"v$version-g3 g3"
)
refs=()
for entry in "${variants[@]}"; do
	refs+=("refs/tags/${entry%% *}")
done

check_source() {
	[[ $(git branch --show-current) == main ]] || fail 'Release from main'
	[[ -z $(git status --porcelain) ]] || fail 'The worktree must be clean'
	[[ $(git rev-parse HEAD) == "$commit" ]] || fail 'The local commit changed'
	local remote
	remote=$(git ls-remote --exit-code origin refs/heads/main)
	[[ ${remote%%[[:space:]]*} == "$commit" ]] || fail 'Publish main before releasing'
}

if ! $dry_run; then
	check_source
	for ref in "${refs[@]}"; do
		if git show-ref --verify --quiet "$ref"; then
			fail "Tag already exists locally: $ref"
		fi
	done
	existing=$(git ls-remote --refs origin "${refs[@]}")
	[[ -z $existing ]] || fail "Tag already exists on origin: $existing"
fi

repository=$(mktemp -d)
trap 'rm -rf -- "$repository"' EXIT
push_specs=()
for entry in "${variants[@]}"; do
	read -r tag variant <<< "$entry"
	echo "Checking $tag ($variant)"
	./gradlew --project-cache-dir ".gradle/check-$variant" :lib:publishToMavenLocal \
		"-PjitpackVersion=$tag" "-Dmaven.repo.local=$repository"
	./gradlew -p tools/consumer run "-PreleaseTag=$tag" "-PstagingRepository=$repository" \
		"-PexpectedVariant=$variant"
	push_specs+=("$commit:refs/tags/$tag")
done

if $dry_run; then
	printf 'Verified locally, no tags created: %s\n' "${refs[*]}"
	exit 0
fi

check_source
git push --atomic --no-follow-tags origin "${push_specs[@]}"
fetch_specs=()
for ref in "${refs[@]}"; do
	fetch_specs+=("$ref:$ref")
done
git fetch --atomic --no-tags origin "${fetch_specs[@]}"
