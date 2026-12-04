#!/bin/sh
# CI (.github/workflows/ci.yml) の ubuntu-26.04 のジョブと同じ検査を, 同じ順で手元で回す (#74).
# 最初に失敗したところで止まり, そのステップの名前を出す. リポジトリのどのディレクトリから呼んでもよい.
# 全部のコミットで回すには: git rebase --exec scripts/check.sh origin/main
set -eu

# 関数の中の失敗も, 1 つのコマンドの失敗と同じくステップの名前付きで知らせる.
step='locate repository'
trap 'status=$?; if [ "$status" -ne 0 ]; then printf "Failed: %s\n" "$step" >&2; fi' 0
unset CDPATH
cd "$(dirname "$0")/.."

run() {
	step=$1
	shift
	printf '==> %s\n' "$step"
	"$@"
}

check_gofmt() {
	unformatted=$(gofmt -l .)
	if [ -n "$unformatted" ]; then
		printf 'gofmt が必要なファイル:\n%s\n' "$unformatted" >&2
		return 1
	fi
}

buf() {
	go tool -modfile=tools/go.mod buf "$@"
}

check_breaking() {
	if ! git rev-parse --verify --quiet origin/main >/dev/null; then
		printf 'origin/main がありません. 先に git fetch origin main を実行してください.\n' >&2
		return 1
	fi
	proto=$(git ls-tree -d --name-only origin/main proto)
	if [ -n "$proto" ]; then
		git_dir=$(git rev-parse --git-common-dir)
		buf breaking --against "$git_dir#ref=refs/remotes/origin/main"
	else
		printf 'main に proto/ がないのでスキップします.\n'
	fi
}

check_generation() (
	# 作業ツリーの外に生成して比べる. rebase --exec の途中でも作業ツリーを汚さないため.
	generated=$(mktemp -d "${TMPDIR:-/tmp}/lyell-check.XXXXXXXX")
	trap 'rm -rf "$generated"' 0
	trap 'exit 1' HUP INT TERM
	mkdir "$generated/gen"
	buf generate --output "$generated"
	git diff --no-index --no-ext-diff -- gen "$generated/gen"
)

lint() {
	# 実行ファイルはホスト向けにビルドして, 解析時だけ GOOS を変える. OS ごとのファイルも検査するため, Linux と Windows の両方を回す.
	linter=$(go tool -modfile=tools/golangci-lint/go.mod -n golangci-lint)
	GOOS="$1" "$linter" run
}

run gofmt check_gofmt
run 'buf lint' buf lint
run 'buf format' buf format -d --exit-code
run 'buf breaking' check_breaking
run 'buf generate' check_generation
run 'go vet' go vet ./...
run 'go vet (android/arm64)' env GOOS=android GOARCH=arm64 go vet ./...
run 'golangci-lint (linux)' lint linux
run 'golangci-lint (windows)' lint windows
run 'go test -race' go test -race ./...
# GOMAXPROCS が 1 の環境でのハングを見つける (#59). スキップするテストは main でもこの設定でハングする.
run 'go test (GOMAXPROCS=1)' env GOMAXPROCS=1 go test -count=1 -skip TestOpen_EveryReadConnectionHasPragmas ./...
