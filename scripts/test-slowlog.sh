#!/usr/bin/env bash
# Slow log of a source server, replayed on fresh copies. Removes everything it creates.
set -u
cd "$(dirname "$0")/.."
OUT=${OUT:-$(mktemp -d)}; mkdir -p "$OUT"
export PW REPLAYSQL_PASSWORD
PW=$(openssl rand -hex 12); REPLAYSQL_PASSWORD=$PW
SERVERS="src:8.0.41:33120 a1:8.0.41:33121 a2:8.0.41:33122 b:8.4.5:33123 c:8.4.13:33124"
clean() { docker rm -fv mus-src mus-a1 mus-a2 mus-b mus-c >/dev/null 2>&1; }
trap clean EXIT; clean
sql() { docker exec -i "mus-$1" mysql -h127.0.0.1 -uroot -p"$PW" -N "${@:2}" 2>/dev/null; }
fail() { echo "FAIL: $*"; FAILED=1; }
FAILED=0
up() {
  local name=$1 version=$2 port=$3 extra=--mysql-native-password=ON
  [ "${version%.*}" = 8.0 ] && extra=--default-authentication-plugin=mysql_native_password
  docker run -d --name "mus-$name" --tmpfs /var/lib/mysql -p "127.0.0.1:$port:3306" \
    -e MYSQL_ROOT_PASSWORD="$PW" "mysql:$version" --skip-log-bin $extra >/dev/null
  for _ in $(seq 90); do sql "$name" -e 'select 1' >/dev/null && break; sleep 1; done
  sql "$name" < scripts/seed.sql >/dev/null
  sql "$name" -e "create user app@'%' identified with mysql_native_password by '$PW'; grant all on t.* to app@'%'"
  [ "$(sql "$name" -e 'select count(*) from t.a')" = 100000 ] || echo "FAIL: seed $name"
}
for s in $SERVERS; do IFS=: read -r n v p <<<"$s"; up "$n" "$v" "$p" & done; wait

sql src -e "set global slow_query_log_file='/tmp/slow.log'; set global log_slow_extra=on;
  set global log_slow_admin_statements=on; set global long_query_time=0; set global slow_query_log=on"
uv run python scripts/workload.py 33120 || fail workload
sql src -e "set global slow_query_log=off"
docker cp -q mus-src:/tmp/slow.log "$OUT/slow.log"

R="uv run replaysql"
$R inspect "$OUT/slow.log" --only-user app
echo "--- every statement of the workload is in the capture"
uv run python - "$OUT/slow.log" <<'PY' || fail "statement counts"
import sys
from collections import Counter
from pathlib import Path
from replaysql.slowlog import load_slow_log
seen = Counter(e.digest for e in load_slow_log([Path(sys.argv[1])], "app").events)
want = {"update balance set v=v-? where id=?": 320, "select v from balance where id=?": 320,
        "select id,st from a where code=?": 320, "update a set pad=? where code in (?, ...)": 160,
        "select id,st from a where code in (?, ...) order by id": 320, "begin": 480}
print({sql: (seen[sql], count) for sql, count in want.items() if seen[sql] != count} or "ok")
sys.exit(any(seen[sql] != count for sql, count in want.items()))
PY
echo "--- the source itself is refused"
$R replay "$OUT/slow.log" --source localhost:33120 --host 127.0.0.1 --port 33120 --user app \
  --allow-writes -o "$OUT/no.json"; [ $? = 2 ] || fail "source accepted"
for s in $SERVERS; do
  IFS=: read -r n v p <<<"$s"; [ "$n" = src ] && continue
  $R replay "$OUT/slow.log" --only-user app --source 127.0.0.1:33120 --host 127.0.0.1 \
    --port "$p" --user app --allow-writes --label "$n" -o "$OUT/$n.json" || fail "replay $n"
  for t in x balance; do
    q="select * from t.$t order by id"
    [ -n "$(sql src -e "$q")" ] || fail "$t is empty"
    [ "$(sql src -e "$q")" = "$(sql "$n" -e "$q")" ] || { fail "$t differs on $n"; sql "$n" -e "$q" | head -5; }
  done
done
echo "--- the captured time is the time of every replay"
at="select unix_timestamp(at) from t.stamp"
for n in a1 a2 b c; do
  [ "$(sql a1 -e "$at")" = "$(sql "$n" -e "$at")" ] || fail "stored time differs on $n"
done
echo "$(sql src -e "$at") $(sql a1 -e "$at")" |
  awk '{d=$1-$2; print "source and replay differ by", d, "s"; exit !(NF==2 && d<1 && d>-1)}' || fail "stored time"
uv run python - "$OUT"/{a1,a2,b,c}.json <<'PY' || fail "NOW() was not compared"
import json, sys
seen = [{e[3] for g in json.load(open(p))["digests"].values() if "now(" in g["sql"]
         for e in g["events"].values()} for p in sys.argv[1:]]
print(seen)
sys.exit(seen[0] in (set(), {""}) or any(one != seen[0] for one in seen))
PY
for pair in "b 1" "c 0"; do
  read -r n want <<<"$pair"
  $R compare "$OUT/a1.json" "$OUT/$n.json" --repeat "$OUT/a2.json" > "$OUT/a1-$n.md"; got=$?
  echo "=== a1 vs $n: exit $got (want $want)"; [ $got = "$want" ] || fail "compare $n"
done
grep -q 'PLAN CHANGED' "$OUT/a1-b.md" || fail "plan change not reported"
echo "reports in $OUT"; [ $FAILED = 0 ] && echo "ALL OK"
exit $FAILED
