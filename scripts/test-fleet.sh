#!/usr/bin/env bash
# TLS, --statement-timeout, check and --from/--to on real servers. Removes everything it creates.
set -u
cd "$(dirname "$0")/.."
OUT=${OUT:-$(mktemp -d)}; mkdir -p "$OUT/tls"
export PW REPLAYSQL_PASSWORD
PW=$(openssl rand -hex 12); REPLAYSQL_PASSWORD=$PW
# own: a certificate for 127.0.0.1 from our CA. auto: the one MySQL makes. plain: no TLS.
# Set NAME and PORT to run two copies at the same time.
NAME=${NAME:-muf}; PORT=${PORT:-33130}
OWN=$PORT; AUTO=$((PORT + 1)); PLAIN=$((PORT + 2))
SERVERS="own:$OWN auto:$AUTO plain:$PLAIN"
clean() { docker rm -fv "$NAME-own" "$NAME-auto" "$NAME-plain" >/dev/null 2>&1; }
trap clean EXIT; clean
sql() { docker exec -i "$NAME-$1" mysql -h127.0.0.1 -uroot -p"$PW" -N "${@:2}" 2>/dev/null; }
fail() { echo "FAIL: $*"; FAILED=1; }
FAILED=0

(
  cd "$OUT/tls" || exit 1
  for ca in ca other; do
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=replaysql test $ca" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout $ca.key -out $ca.pem
  done
  openssl req -newkey rsa:2048 -nodes -subj "/CN=server" -keyout server.key -out server.csr
  printf 'subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\nauthorityKeyIdentifier=keyid\n' >ext
  openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 \
    -extfile ext -out server.pem
  chmod 644 server.key
) 2>"$OUT/openssl.log" || fail "certificates, see $OUT/openssl.log"

up() {
  local name=$1 port=$2 version=8.4.13 options=
  [ "$name" = own ] && options="--ssl-ca=/tls/ca.pem --ssl-cert=/tls/server.pem --ssl-key=/tls/server.key"
  [ "$name" = plain ] && version=8.0.41 && options="--tls-version= --default-authentication-plugin=mysql_native_password"
  docker create --name "$NAME-$name" --tmpfs /var/lib/mysql -p "127.0.0.1:$port:3306" \
    -e MYSQL_ROOT_PASSWORD="$PW" "mysql:$version" --skip-log-bin $options >/dev/null
  docker cp -q "$OUT/tls" "$NAME-$name:/tls"
  docker start "$NAME-$name" >/dev/null
  for _ in $(seq 90); do sql "$name" -e 'select 1' >/dev/null && break; sleep 1; done
  sql "$name" <<SQL
create database t; use t;
create table seq(id int primary key auto_increment, who varchar(20));
create table busy(id int primary key, v int); insert into busy values (1, 0), (2, 0);
create table big(id int primary key auto_increment, pad varchar(100));
set session cte_max_recursion_depth=20000;
insert into big(pad) with recursive s(n) as (select 1 union all select n+1 from s where n<20000)
  select repeat(md5(n), 3) from s;
create user app@'%' identified by '$PW'; grant all on t.* to app@'%';
create user few@'%' identified by '$PW' with max_user_connections 1; grant select on t.big to few@'%';
SQL
  [ "$(sql "$name" -e 'select count(*) from t.big')" = 20000 ] || fail "seed $name"
}
for s in $SERVERS; do up "${s%:*}" "${s#*:}" & done; wait

uv run python - "$OUT" <<'PY'
"""Captures in the ProxySQL format, one statement per line: second, session, text."""
import json, sys
from pathlib import Path
START = 1_790_000_000  # 2026-09-21T14:13:20Z
def write(name, lines):
    out = []
    for second, session, sql in lines:
        at = int((START + second) * 1e6)
        out.append(json.dumps({"event": "COM_QUERY", "client": "c", "thread_id": session,
            "username": "app", "schemaname": "t", "server": "192.0.2.1:3306", "query": sql, "errno": 0,
            "starttime_timestamp_us": at, "endtime_timestamp_us": at + 1000, "duration_us": 1000}))
    (Path(sys.argv[1]) / name).write_text("\n".join(out) + "\n")
def add(who):
    return f"insert into seq(who) values ('{who}')"
write("simple.json", [(0, 1, "select count(*) from big"), (0.1, 1, "select 1 from busy")])
write("function.json", [(0, 1, "select * from busy where id = (select noted() from busy limit 1)")])
write("denied.json", [(0, 1, "select count(*) from big"), (0.1, 2, "select 1 from busy"),
                      (0.1, 2, "select 1 from gone")])
heavy = "select count(*) from big a join big b on a.pad < b.pad join big c on b.pad < c.pad"
write("timeout.json", [
    (0.0, 1, "begin"), (0.1, 1, "update busy set v = v + 1 where id = 1"),
    (0.2, 2, "begin"), (0.3, 2, "update busy set v = v + 10 where id = 2"),
    (0.4, 2, "update busy set v = v + 100 where id = 1"), (0.5, 2, "commit"),  # waits for session 1
    (0.0, 3, "select sleep(30)"), (0.1, 3, "select 3"),
    (0.0, 4, heavy), (0.1, 4, "select 4"),
    (4.0, 1, "commit")])
write("window.json", [
    (0, 1, "set @who = 'kept'"), (0, 1, "begin"), (1, 1, add("early")), (3, 1, add("early")),
    (3.1, 1, "commit"), (3.2, 1, "insert into seq(who) values (@who)"),
    (3.9, 1, "begin"), (4.0, 1, add("whole")), (6, 1, add("whole")), (6.1, 1, "commit"),
    (7, 1, add("late")),
    (0, 2, "set autocommit=0"), (2.5, 2, add("implicit")), (6, 2, "create table made(i int)"),
    (8, 2, add("late")), (8.1, 2, "commit")])
PY

R=${REPLAYSQL:-uv run replaysql}  # another Python or driver, as one command
run() { HOST=127.0.0.1 replay_to "$@"; }
replay_to() { # name, server port, capture, options
  local name=$1 port=$2 log=$3; shift 3
  $R replay "$OUT/$log.json" --host "$HOST" --port "$port" --user app -o "$OUT/$name.json" "$@" \
    >"$OUT/$name.txt" 2>&1
}
echo "--- TLS"
docker cp -q "$NAME-auto:/var/lib/mysql/ca.pem" "$OUT/auto-ca.pem" 2>/dev/null ||
  docker exec "$NAME-auto" cat /var/lib/mysql/ca.pem >"$OUT/auto-ca.pem"
run tls $OWN simple --ssl-ca "$OUT/tls/ca.pem" || { fail "valid certificate"; cat "$OUT/tls.txt"; }
refused() { # name, reason, then as in run
  local name=$1 why=$2; shift 2
  replay_to "$name" "$@"; [ $? = 2 ] || fail "$name was accepted"
  grep -iq -- "$why" "$OUT/$name.txt" || { fail "$name failed for another reason"; }
  sed "s/^/  $name: /" "$OUT/$name.txt"
}
HOST=127.0.0.1
refused wrong-ca "certificate verify failed" $OWN simple --ssl-ca "$OUT/tls/other.pem"
refused made-by-mysql "certificate verify failed" $AUTO simple --ssl-ca "$OUT/auto-ca.pem"
HOST=localhost refused wrong-name "hostname mismatch" $OWN simple --ssl-ca "$OUT/tls/ca.pem"
refused no-tls "ssl" $PLAIN simple --ssl-ca "$OUT/tls/ca.pem"

echo "--- check"
checked() { # wanted exit, text, options
  local want=$1 text=$2; shift 2
  $R check "$@" >"$OUT/check.txt" 2>&1; local got=$?
  sed 's/^/  /' "$OUT/check.txt"
  [ $got = "$want" ] || fail "check gave $got, not $want"
  grep -q -- "$text" "$OUT/check.txt" || fail "check did not say: $text"
}
A="--host 127.0.0.1 --port $OWN"
checked 0 "certificate is valid" "$OUT/simple.json" $A --user app --ssl-ca "$OUT/tls/ca.pem"
checked 0 "not encrypted" "$OUT/simple.json" --host 127.0.0.1 --port $PLAIN --user app
checked 2 "error 1146" "$OUT/denied.json" $A --user app
checked 2 "error 1142" "$OUT/denied.json" $A --user few
checked 2 "limited to 1 connections" "$OUT/denied.json" $A --user few
checked 2 "same server as\|refus\|captured" "$OUT/simple.json" $A --user app --source 127.0.0.1:$OWN
# EXPLAIN runs the function in this subquery. The check must leave no row behind.
sql own t <<'SQL'
create table log(i int);
delimiter //
create function noted() returns int modifies sql data
begin insert into log values (1); return 1; end//
SQL
checked 0 "1 of 1 statements" "$OUT/function.json" $A --user app --allow-writes
[ "$(sql own -e 'select count(*) from t.log')" = 0 ] || fail "check changed data"
run function $OWN function --allow-writes || fail "function replay"
[ "$(sql own -e 'select count(*) from t.log')" = 1 ] || fail "the EXPLAIN of the replay changed data"
sql own t -e "explain select * from busy where id = (select noted() from busy limit 1)" >/dev/null
[ "$(sql own -e 'select count(*) from t.log')" = 2 ] || fail "a plain EXPLAIN no longer writes"
sql own -e "set global super_read_only=on"
checked 2 "read-only, writes would fail" "$OUT/simple.json" $A --user app --allow-writes
sql own -e "set global super_read_only=off; set global read_only=off"

echo "--- --statement-timeout"
SECONDS=0
run timeout $OWN timeout --allow-writes --statement-timeout 1 || { fail "timeout replay"; cat "$OUT/timeout.txt"; }
echo "  took $SECONDS s"; [ $SECONDS -lt 20 ] || fail "statements were not stopped"
uv run python - "$OUT/timeout.json" <<'PY' || fail "other statements were stopped"
import json, sys
found = {}
for group in json.load(open(sys.argv[1]))["digests"].values():
    for us, errno, *_ in group["events"].values():
        found.setdefault(errno, []).append((group["sql"], round(us / 1e6, 2)))
print("  stopped:", found.get(-2))
others = {e: v for e, v in found.items() if e not in (0, -2)}
print("  other errors:", others)
stopped = sorted(sql.split()[0] + sql.split()[1][:5] for sql, _ in found.get(-2, []))
sys.exit(stopped != ["selectcount", "selectsleep", "updatebusy"] or bool(others))
PY
# The lock wait of session 2 was stopped, but the rest of its transaction was committed.
[ "$(sql own -e 'select group_concat(v order by id) from t.busy')" = 1,10 ] || fail "wrong rows: $(sql own -e 'select * from t.busy')"
[ "$(sql own -e "select count(*) from information_schema.processlist where user='app'")" = 0 ] || fail "a connection was left open"

echo "--- --from and --to"
run window $OWN window --allow-writes --from 2026-09-21T14:13:22Z --to 2026-09-21T14:13:25+00:00 ||
  { fail "window replay"; }
sed 's/^/  /' "$OUT/window.txt"
rows=$(sql own -e 'select group_concat(who order by who) from t.seq')
[ "$rows" = implicit,kept,whole,whole ] || fail "wrong rows in the window: $rows"

echo "--- compare --json"
run again $OWN simple; run other $AUTO simple
$R compare "$OUT/again.json" "$OUT/other.json" --json >"$OUT/report.json"; got=$?
uv run python - "$OUT/report.json" $got <<'PY' || fail "JSON report"
import json, sys
data = json.load(open(sys.argv[1]))
print("  verdict:", data["verdict"], "findings:", len(data["findings"]))
sys.exit(data["exit_code"] != int(sys.argv[2]) or len(data["findings"]) != 2)
PY
echo "files in $OUT"; [ $FAILED = 0 ] && echo "ALL OK"
exit $FAILED
