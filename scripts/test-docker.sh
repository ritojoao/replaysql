#!/usr/bin/env bash
# Capture on a source server, replay on fresh copies, compare. Removes everything it creates.
set -u
cd "$(dirname "$0")/.."
OUT=${OUT:-$(mktemp -d)}; mkdir -p "$OUT"
export PW REPLAYSQL_PASSWORD
PW=$(openssl rand -hex 12); REPLAYSQL_PASSWORD=$PW
SERVERS="src:8.0.41:33100 a1:8.0.41:33101 a2:8.0.41:33102 a3:8.0.41:33105 b:8.4.5:33103 c:8.4.13:33104"
PROXY=33110
TMPFS="--tmpfs /var/lib/mysql"; [ "${DISK:-0}" = 1 ] && TMPFS=
clean() {
  docker rm -fv mur-src mur-a1 mur-a2 mur-a3 mur-b mur-c mur-px >/dev/null 2>&1
  docker network rm mur-net >/dev/null 2>&1
}
trap clean EXIT; clean
sql() { docker exec -i "mur-$1" mysql -h127.0.0.1 -uroot -p"$PW" -N "${@:2}" 2>/dev/null; }
fail() { echo "FAIL: $*"; FAILED=1; }
FAILED=0

docker network create mur-net >/dev/null
cat > "$OUT/px.cnf" <<CNF
datadir="/var/lib/proxysql"
mysql_variables={ threads=2 interfaces="0.0.0.0:6033" server_version="8.0.41" monitor_enabled=false eventslog_filename="/log/ev" eventslog_default_log=1 eventslog_format=2 eventslog_stmt_parameters=1 }
mysql_servers=({address="mur-src",port=3306,hostgroup=0})
mysql_users=({username="app",password="${PW}",default_hostgroup=0})
CNF
up() {
  local name=$1 version=$2 port=$3 extra=--mysql-native-password=ON
  [ "${version%.*}" = 8.0 ] && extra=--default-authentication-plugin=mysql_native_password
  # In memory by default: faster, and less disk noise. DISK=1 uses the real disk.
  docker run -d --name "mur-$name" ${TMPFS:-} --network mur-net -p "127.0.0.1:$port:3306" \
    -e MYSQL_ROOT_PASSWORD="$PW" "mysql:$version" --skip-log-bin $extra >/dev/null
  for _ in $(seq 90); do sql "$name" -e 'select 1' >/dev/null && break; sleep 1; done
  sql "$name" < scripts/seed.sql >/dev/null
  sql "$name" -e "create user app@'%' identified with mysql_native_password by '$PW'; grant all on t.* to app@'%'"
  [ "$(sql "$name" -e 'select count(*) from t.a')" = 100000 ] || echo "FAIL: seed $name"
}
for s in $SERVERS; do IFS=: read -r n v p <<<"$s"; up "$n" "$v" "$p" & done; wait
docker create --name mur-px --network mur-net -p "127.0.0.1:$PROXY:6033" --entrypoint sh \
  proxysql/proxysql:3.0.14 -c 'mkdir -p /log && exec proxysql -f -D /var/lib/proxysql' >/dev/null
docker cp -q "$OUT/px.cnf" mur-px:/etc/proxysql.cnf; docker start mur-px >/dev/null
for _ in $(seq 60); do
  docker exec -e MYSQL_PWD="$PW" mur-src mysql -uapp -hmur-px -P6033 -e 'select 1' >/dev/null 2>&1 && break
  sleep 1
done
uv run python scripts/workload.py $PROXY || fail workload
sleep 2; rm -rf "$OUT/log"; mkdir "$OUT/log"; docker cp -q mur-px:/log/. "$OUT/log/"
rm -f "$OUT/px.cnf"

R="uv run replaysql"
$R inspect "$OUT"/log/*
echo "--- read-only replay must not change data"
before=$(sql src -e 'checksum table t.a, t.balance, t.x')
$R replay "$OUT"/log/* --host 127.0.0.1 --port 33100 --user app -o "$OUT/ro.json" || fail ro
[ "$before" = "$(sql src -e 'checksum table t.a, t.balance, t.x')" ] || fail "read-only replay wrote"
for s in $SERVERS; do
  IFS=: read -r n v p <<<"$s"; [ "$n" = src ] && continue
  $R replay "$OUT"/log/* --host 127.0.0.1 --port "$p" --user app --allow-writes \
    --label "$n" -o "$OUT/$n.json" || fail "replay $n"
  for t in x balance; do
    q="select * from t.$t order by id"
    [ "$(sql src -e "$q")" = "$(sql "$n" -e "$q")" ] || { fail "$t differs on $n"; sql "$n" -e "$q" | head -5; }
  done
done
sql src -e 'select * from t.x'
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
for pair in "a3 0" "b 1" "c 0"; do
  read -r n want <<<"$pair"
  $R compare "$OUT/a1.json" "$OUT/$n.json" --repeat "$OUT/a2.json" > "$OUT/a1-$n.md"; got=$?
  echo "=== a1 vs $n: exit $got (want $want)"; [ $got = "$want" ] || fail "compare $n"
done
echo "--- read-only on data that is now equal: results must match"
for s in a3:33105 c:33104; do
  $R replay "$OUT"/log/* --host 127.0.0.1 --port "${s#*:}" --user app --label "ro-${s%:*}" \
    -o "$OUT/ro-${s%:*}.json" || fail "read-only replay ${s%:*}"
done
$R compare "$OUT/ro-a3.json" "$OUT/ro-c.json" > "$OUT/ro.md" || fail "read-only compare"
echo "--- a server without enough connections must not look clean"
sql c -e 'set global max_connections=4'
$R replay "$OUT"/log/* --host 127.0.0.1 --port 33104 --user app -o "$OUT/short.json"; got=$?
[ $got = 2 ] || fail "short replay: exit $got"
$R compare "$OUT/ro-a3.json" "$OUT/short.json" > "$OUT/short.md"; got=$?
[ $got = 2 ] || fail "short compare: exit $got"
echo "reports in $OUT"; [ $FAILED = 0 ] && echo "ALL OK"
exit $FAILED
