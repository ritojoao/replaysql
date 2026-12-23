"""A small application: two clients that read and update rows by an indexed code."""

import hashlib
import os
import sys
import threading

from mysql.connector.connection import MySQLConnection


def code(n):
    return hashlib.md5(str(n).encode()).hexdigest() + hashlib.md5(str(n + 1).encode()).hexdigest()


def client(k):
    conn = MySQLConnection(
        host="127.0.0.1", port=int(sys.argv[1]), user="app", password=os.environ["PW"],
        database="t", ssl_disabled=True, autocommit=True,
    )  # fmt: skip
    cursor = conn.cursor()
    for i in range(12):
        n = k * 50000 + i * 1000 + 1
        cursor.execute(f"select id,st from a where code='{code(n)}'")
        cursor.fetchall()
        codes = f"'{code(n)}','{code(n + 500)}'"
        cursor.execute(f"select id,st from a where code in ({codes}) order by id")
        cursor.fetchall()
        cursor.execute(f"update a set pad='client {k}' where code in ({codes})")
    conn.close()


threads = [threading.Thread(target=client, args=(k,)) for k in range(2)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
