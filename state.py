# state.py
import sqlite3, os

class StateStore:
    def __init__(self, path="state.sqlite"):
        init = not os.path.exists(path)
        self.conn = sqlite3.connect(path)
        if init:
            self.conn.execute("""
              CREATE TABLE state(
                job TEXT PRIMARY KEY,
                last_id INTEGER,
                last_ts TEXT
              )
            """)
            self.conn.commit()

    def get(self, job):
        row = self.conn.execute(
            "SELECT last_id, last_ts FROM state WHERE job=?", (job,)
        ).fetchone()
        return {"last_id": row[0], "last_ts": row[1]} if row else {}

    def set_last_id(self, job, value):
        self.conn.execute("""
          INSERT INTO state(job,last_id) VALUES(?,?)
          ON CONFLICT(job) DO UPDATE SET last_id=excluded.last_id
        """, (job, value))
        self.conn.commit()

    def set_last_ts(self, job, value_iso):
        self.conn.execute("""
          INSERT INTO state(job,last_ts) VALUES(?,?)
          ON CONFLICT(job) DO UPDATE SET last_ts=excluded.last_ts
        """, (job, value_iso))
        self.conn.commit()
