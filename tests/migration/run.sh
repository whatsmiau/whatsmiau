#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
legacy="$(cd "${1:?Pass the directory of the legacy core checkout}" && pwd)"
cd "$root"
export GOWORK=off
export MIGRATION_LAB_DIR
MIGRATION_LAB_DIR="$(mktemp -d "${TMPDIR:-/tmp}/whatsmiau-migration.XXXXXXXX")"
id="whatsmiau-migration-${MIGRATION_LAB_DIR##*.}"
export MIGRATION_REDIS_CONTAINER="$id-redis"
export MIGRATION_POSTGRES_CONTAINER="$id-pg"
export MIGRATION_CONTAINER_ENGINE="${MIGRATION_CONTAINER_ENGINE:-docker}"

container() {
    "$MIGRATION_CONTAINER_ENGINE" "$@"
}

cleanup() {
    container rm --force "$MIGRATION_REDIS_CONTAINER" "$MIGRATION_POSTGRES_CONTAINER" >/dev/null 2>&1 || true
    python3 -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$MIGRATION_LAB_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

container run --detach --name "$MIGRATION_REDIS_CONTAINER" --publish '127.0.0.1::6379' \
    docker.io/library/redis:7-alpine >/dev/null
container run --detach --name "$MIGRATION_POSTGRES_CONTAINER" --publish '127.0.0.1::5432' \
    --env POSTGRES_PASSWORD=whatsmiau-local-fixture docker.io/library/postgres:17-alpine >/dev/null
redis_addr="$(container port "$MIGRATION_REDIS_CONTAINER" 6379/tcp | head -n 1)"
pg_addr="$(container port "$MIGRATION_POSTGRES_CONTAINER" 5432/tcp | head -n 1)"
export MIGRATION_REDIS_ADDR="127.0.0.1:${redis_addr##*:}"
export MIGRATION_POSTGRES_DSN="postgres://postgres:whatsmiau-local-fixture@127.0.0.1:${pg_addr##*:}/migration?sslmode=disable"

go build -o "$MIGRATION_LAB_DIR/core" .
go build -o "$MIGRATION_LAB_DIR/new-store" tests/migration/testdata/session_fixture.go
(cd "$legacy" && go build -o "$MIGRATION_LAB_DIR/legacy-core" .)
mkdir "$MIGRATION_LAB_DIR/old-build"
sed -e 's|github.com/polymorfa/hypermeow|go.mau.fi/whatsmeow|g' \
    -e 's|github.com/polymorfa/libsignal-protocol-go|go.mau.fi/libsignal|g' \
    tests/migration/testdata/session_fixture.go > "$MIGRATION_LAB_DIR/old-build/main.go"
cp "$legacy/go.mod" "$legacy/go.sum" "$MIGRATION_LAB_DIR/old-build/"
(cd "$MIGRATION_LAB_DIR/old-build" && go build -mod=readonly -o ../old-store .)

for attempt in {1..30}; do
    if container exec "$MIGRATION_REDIS_CONTAINER" redis-cli ping >/dev/null &&
       container exec "$MIGRATION_POSTGRES_CONTAINER" pg_isready --quiet --host 127.0.0.1; then
        break
    fi
    if [[ "$attempt" == 30 ]]; then
        echo "Local PostgreSQL or Redis fixture failed to start" >&2
        exit 1
    fi
    sleep 1
done
container exec "$MIGRATION_POSTGRES_CONTAINER" createdb -U postgres migration
python3 tests/migration/check.py
