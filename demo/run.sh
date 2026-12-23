#!/usr/bin/env bash
# Finds a real regression between MySQL 8.0.41 and 8.4.5 on three throwaway servers.
# Needs Docker and uv. Removes the servers at the end. The report stays in $OUT.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:-$(mktemp -d)}; mkdir -p "$OUT"
export PW REPLAYSQL_PASSWORD
PW=$(openssl rand -hex 12); REPLAYSQL_PASSWORD=$PW
clean() { docker rm -fv replaysql-demo-{src,old,new} >/dev/null 2>&1 || true; }
trap clean EXIT; clean

sql() { docker exec -i "replaysql-demo-$1" mysql -h127.0.0.1 -uroot -p"$PW" -N "${@:2}" 2>/dev/null; }
up() {
  local name=$1 version=$2 port=$3 auth=--mysql-native-password=ON ready=
  [ "${version%.*}" = 8.0 ] && auth=--default-authentication-plugin=mysql_native_password
  docker run -d --name "replaysql-demo-$name" --tmpfs /var/lib/mysql -p "127.0.0.1:$port:3306" \
    -e MYSQL_ROOT_PASSWORD="$PW" "mysql:$version" --skip-log-bin "$auth" >/dev/null
  for _ in $(seq 120); do sql "$name" -e 'select 1' >/dev/null && ready=1 && break; sleep 1; done
  [ -n "$ready" ] || { echo "MySQL $version did not start" >&2; return 1; }
  sql "$name" < scripts/seed.sql >/dev/null
  sql "$name" -e "create user app@'%' identified with mysql_native_password by '$PW'; grant all on t.* to app@'%'"
}
run() { echo; echo "\$ replaysql $*"; uv run --quiet replaysql "$@"; }

echo "Starting three MySQL servers with the same 100,000 rows: source and old (8.0.41), new (8.4.5)"
up src 8.0.41 33130 & src=$!
up old 8.0.41 33131 & old=$!
up new 8.4.5 33132 & new=$!
wait $src; wait $old; wait $new

echo "Running an application on the source, with the slow log on"
sql src -e "set global slow_query_log_file='/tmp/slow.log'; set global log_slow_extra=on;
  set global long_query_time=0; set global slow_query_log=on"
uv run --quiet python demo/app.py 33130
sql src -e "set global slow_query_log=off"
docker cp -q replaysql-demo-src:/tmp/slow.log "$OUT/slow.log"

for side in old:33131 new:33132; do
  run replay "$OUT/slow.log" --only-user app --source 127.0.0.1:33130 --host 127.0.0.1 \
    --port "${side#*:}" --user app --allow-writes --label "${side%:*}" -o "$OUT/${side%:*}.json"
done

# Without a second base server there is no noise level, so only large changes are listed.
got=0; run compare "$OUT/old.json" "$OUT/new.json" --min-ms 20 > "$OUT/report.md" || got=$?
cat "$OUT/report.md"
echo; echo "compare exited with $got (1 means that it found a regression). Report: $OUT/report.md"
[ "$got" = 1 ]
