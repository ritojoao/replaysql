"""Traffic for the integration test: eight clients through ProxySQL."""

import datetime as dt
import hashlib
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

from mysql.connector.connection import MySQLConnection


def connect():
    return MySQLConnection(
        host="127.0.0.1", port=int(sys.argv[1]), user="app", password=os.environ["PW"],
        database="t", ssl_disabled=True, autocommit=True,
    )  # fmt: skip


def md5(n):
    return hashlib.md5(str(n).encode()).hexdigest()


def code(n):
    return md5(n) + md5(n + 1)


def client(k):
    rnd = random.Random(k)
    conn = connect()
    pair, plain = conn.cursor(prepared=True), conn.cursor()
    change = conn.cursor(prepared=True)
    for i in range(40):
        a, b = rnd.randint(1, 99000), rnd.randint(1, 99000)
        pair.execute("select id,st from a where code in (%s,%s) order by id", (code(a), code(b)))
        pair.fetchall()
        plain.execute(f"select id,st from a where code='{code(a)}'")
        plain.fetchall()
        plain.execute(f"select count(*) from a where st={a % 5} and dt<'2026-01-02'")
        plain.fetchall()
        plain.execute(f"select v from balance where id={a % 10 + 1}")
        plain.fetchall()
        plain.execute("begin")
        plain.execute(f"update balance set v=v-1 where id={a % 10 + 1}")
        plain.execute("commit")
        if i % 2 == 0:
            n = k * 12000 + rnd.randint(1, 11000)
            plain.execute("begin")
            change.execute(
                "update a set pad=%s where code in (%s,%s)", (f"s{k}", code(n), code(n + 500))
            )
            time.sleep(0.005)
            plain.execute("commit")
    conn.close()


def types():
    conn = connect()
    plain, insert = conn.cursor(), conn.cursor(prepared=True)
    plain.execute("set sql_mode=''")
    sql = "insert into x(i,n,f,s,b,dt,da,ti,de) values(%s,%s,%s,%s,%s,%s,%s,%s,%s)"
    moment = dt.datetime(2026, 1, 2, 3, 4, 5, 678901)
    negative = dt.timedelta(hours=-30, microseconds=5)
    rows = [
        (5, -5, 1.5, "a'b\\c?%s é", b"\x00\xff\x01", moment, moment.date(), negative,
         Decimal("12.34500")),
        (2**63 - 1, -(2**63), None, "0x41", b"", "0000-00-00", "0000-00-00", dt.timedelta(0), None),
        (None, None, -1e300, "", None, None, None, None, Decimal("-0.00001")),
    ]  # fmt: skip
    for row in rows:
        insert.execute(sql, row)
    plain.execute("insert into x(s) values('100%s ? \\\\ '' done')")
    plain.execute("select count(*) from x where s like '%s%'")
    plain.fetchall()
    plain.execute("insert into stamp() values()")
    plain.execute("select now(6), curdate()")
    plain.fetchall()
    try:
        plain.execute("select nope from x")
    except Exception:
        pass
    conn.close()


types()
with ThreadPoolExecutor(max_workers=8) as pool:
    list(pool.map(client, range(8)))  # raises what a client raised, so the exit code shows it
