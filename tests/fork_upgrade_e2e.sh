#!/usr/bin/env bash
# End-to-end check of the upgrade from the fork as it was before upstream's v2
# to this code, on one PostgreSQL database:
#
#   1. build the old fork (commit OLD_COMMIT) and this code
#   2. start the old one on an empty database and fill it through its own
#      pages and API: rows, columns, cards with dates, an account with a key
#   3. stop it, start this code on the same database
#   4. the JSON API must answer what the old one answered, with the same key,
#      and the old password must still sign in
#
# Needs: go, git (full history), curl, jq, psql, and a PostgreSQL that
# DB_HOST/DB_PORT/DB_USER/DB_PASS/DB_NAME point at. The database must be empty.
set -euo pipefail

OLD_COMMIT=b5343f9abeeeadccfac9afc89b1c94c0daafcf30 # the fork's main before the merge of upstream v2
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
OLD_PORT=18081
NEW_PORT=18082
export DB_HOST=${DB_HOST:-localhost} DB_PORT=${DB_PORT:-5432} DB_USER=${DB_USER:-kanban} DB_PASS=${DB_PASS:-kanban} DB_NAME=${DB_NAME:-kanban}
export ADMIN_USER=upgrade ADMIN_PASS=upgrade-password SESSION_SECRET=upgrade-secret
PID=

stop() {
  if [ -n "$PID" ]; then kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; PID=; fi
}
cleanup() {
  code=$?
  stop
  if [ "$code" != 0 ]; then
    for log in old new; do
      if [ -f "$WORK/$log.log" ]; then echo "--- $log.log"; cat "$WORK/$log.log"; fi
    done
  fi
  git -C "$ROOT" worktree remove --force "$WORK/old" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

wait_for() { # url
  for _ in $(seq 1 60); do
    if curl -fsS -o /dev/null "$1"; then return 0; fi
    sleep 1
  done
  fail "nothing answers at $1"
}

echo "== building the old fork ($OLD_COMMIT) and this code"
git -C "$ROOT" worktree add --detach "$WORK/old" "$OLD_COMMIT" >/dev/null
(cd "$WORK/old" && go mod tidy >/dev/null 2>&1 && go build -o "$WORK/kanban-old" .)
(cd "$ROOT" && go build -o "$WORK/kanban-new" .)

echo "== old fork: empty database, its init.sql, then its own start-up"
PGPASSWORD=$DB_PASS psql -v ON_ERROR_STOP=1 -q -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -f "$WORK/old/db/init.sql"
(cd "$WORK/old" && SERVER_PORT=$OLD_PORT exec "$WORK/kanban-old") >"$WORK/old.log" 2>&1 &
PID=$!
OLD=http://localhost:$OLD_PORT
wait_for "$OLD/login"

JAR=$WORK/cookies
curl -fsS -o /dev/null -c "$JAR" --data-urlencode "username=$ADMIN_USER" --data-urlencode "password=$ADMIN_PASS" "$OLD/login"
KEY=$(curl -fsS -b "$JAR" -X POST "$OLD/api/rotate-key" | jq -r .key)
[ -n "$KEY" ] && [ "$KEY" != null ] || fail "the old fork gave no API key"

# A row and a column of its own, through the old settings forms.
curl -fsS -o /dev/null -b "$JAR" --data-urlencode "name=Side Projects" "$OLD/category"
curl -fsS -o /dev/null -b "$JAR" --data-urlencode "name=Waiting On" "$OLD/status"

old_api() { curl -fsS -H "X-API-Key: $KEY" "$@"; }
card() { old_api -o /dev/null -H 'Content-Type: application/json' -d "$1" "$OLD/api/cards"; }
card '{"title":"Write report","description":"Quarterly numbers\nsecond line","subtasks":"1|outline\n0|draft","status":"todo","category":"work","due_on":"2026-12-24"}'
card '{"title":"Call plumber","status":"tomorrow","category":"personal"}'
card '{"title":"Review PR","status":"needsfeedback","category":"work"}'
card '{"title":"Deploy","description":"long overdue","status":"inprogress","category":"work","due_on":"2020-01-01"}'
card '{"title":"Shipped","status":"done","category":"other"}'
card '{"title":"Prototype","status":"waiting-on","category":"side-projects"}'
card '{"title":"Second in To Do","status":"todo","category":"work"}'
card '{"title":"Third in To Do","subtasks":"true|old spelling","status":"todo","category":"work"}'
# Put the third card at the top of its cell.
THIRD=$(old_api "$OLD/api/cards" | jq '.[] | select(.Title == "Third in To Do") | .ID')
old_api -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"card_order":0}' "$OLD/api/cards/$THIRD"
curl -fsS -o /dev/null -b "$JAR" --data-urlencode "helpdesk_refresh_interval=45" "$OLD/api/settings"

old_api "$OLD/api/cards" >"$WORK/cards.old.json"
old_api "$OLD/api/categories" >"$WORK/categories.old.json"
old_api "$OLD/api/statuses" >"$WORK/statuses.old.json"
[ "$(jq length "$WORK/cards.old.json")" = 8 ] || fail "the old fork has $(jq length "$WORK/cards.old.json") cards, expected 8"
stop

echo "== this code, on the same database"
start_new() {
  (cd "$WORK" && SERVER_PORT=$NEW_PORT exec "$WORK/kanban-new") >>"$WORK/new.log" 2>&1 &
  PID=$!
  wait_for "$NEW/readyz"
}
NEW=http://localhost:$NEW_PORT
start_new
new_api() { curl -fsS -H "X-API-Key: $KEY" "$@"; }

# Cards: everything a client reads, in what order they sit in their cell.
# Times are compared to the second; the order of the whole list is the API's.
CARDS='[.[] | {ID, Title, Description, Subtasks, Status, Category, Due: (if .DueOn.Valid then .DueOn.Time[:10] else null end), Created: .CreatedAt[:19], Updated: .UpdatedAt[:19]}]'
CELLS='[group_by(.Category + "/" + .Status)[] | sort_by(.CardOrder, .ID) | map(.Title)]'
compare() { # name filter
  jq -S "$2" "$WORK/$1.old.json" >"$WORK/$1.old.txt"
  jq -S "$2" "$WORK/$1.new.json" >"$WORK/$1.new.txt"
  diff -u "$WORK/$1.old.txt" "$WORK/$1.new.txt" || fail "$1 differ after the upgrade ($2)"
}
check_api() {
  new_api "$NEW/api/cards" >"$WORK/cards.new.json"
  new_api "$NEW/api/categories" >"$WORK/categories.new.json"
  new_api "$NEW/api/statuses" >"$WORK/statuses.new.json"
  compare cards "$CARDS"
  compare cards "$CELLS"
  compare categories '[.[] | {ID, Name, Slug, Locked}]'
  compare statuses '[.[] | {Name, Slug, Locked}]'
}
check_api
echo "   cards, rows and columns are what they were"

[ "$(curl -s -o /dev/null -w '%{http_code}' "$NEW/api/cards")" = 401 ] || fail "the API answers without a key"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$NEW/b/main")" = 303 ] || fail "the board is shown without signing in"
NEWJAR=$WORK/cookies.new
CODE=$(curl -s -o /dev/null -w '%{http_code}' -c "$NEWJAR" --data-urlencode "username=$ADMIN_USER" --data-urlencode "password=$ADMIN_PASS" "$NEW/login")
[ "$CODE" = 303 ] && grep -q kanban_session "$NEWJAR" || fail "the old password does not sign in (HTTP $CODE)"
PAGE=$(curl -fsS -b "$NEWJAR" "$NEW/b/main")
for want in 'Write report' 'Side Projects' 'Waiting On' 'Needs Feedback' 'class="card collapsible overdue"'; do
  grep -qF "$want" <<<"$PAGE" || fail "the board page has no: $want"
done
curl -fsS -b "$NEWJAR" "$NEW/?view=kiosk" | grep -qF 'id="kiosk-section-side-projects"' || fail "the kiosk has no section for the row Side Projects"
curl -fsS -b "$NEWJAR" "$NEW/settings" | grep -qF "$KEY" || fail "the settings page does not show the API key"
curl -fsS -b "$NEWJAR" "$NEW/b/main/columns" | grep -qF 'Locked: cannot be renamed or deleted' || fail "To Do and Done are no longer locked"

# The API still writes: create, move, delete.
ID=$(new_api -H 'Content-Type: application/json' -d '{"title":"After the upgrade","category":"side-projects"}' "$NEW/api/cards" | jq .ID)
MOVED=$(new_api -X PATCH -H 'Content-Type: application/json' -d '{"status":"waiting-on","card_order":1}' "$NEW/api/cards/$ID" | jq -r '.Status + "/" + .Category + "/" + (.CardOrder | tostring)')
[ "$MOVED" = "waiting-on/side-projects/1" ] || fail "moving a card through the API gave $MOVED"
[ "$(new_api -X DELETE "$NEW/api/cards/$ID" | jq -r .status)" = deleted ] || fail "deleting a card through the API"

echo "== this code again: a second start changes nothing"
stop
start_new
check_api
if grep -q 'level=ERROR' "$WORK/new.log"; then fail "this code logged errors"; fi
stop
echo "PASS: a database of the old fork opens under this code with its data in place"
