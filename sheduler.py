# scheduler.py
import pandas as pd
from loguru import logger
from apscheduler.schedulers.background import BackgroundScheduler
from datetime import datetime
import fdb
import threading
import time

class JobManager:
    def __init__(self, cfg, firebird_client, pg_client, state_store, etl_fn):
        self.cfg = cfg
        self.fb = firebird_client
        self.pg = pg_client
        self.state = state_store
        self.etl = etl_fn
        self.scheduler = BackgroundScheduler(timezone="UTC")
        self.event_threads = []
        self.poll_threads = []
        self._stop = False

    def start(self):
        for job in self.cfg["jobs"]:
            mode = job["mode"]
            if mode == "interval":
                self._add_interval_job(job)
            elif mode == "event":
                self._add_event_listener(job)
            elif mode == "poll":
                self._add_poll_loop(job)
        self.scheduler.start()

    def stop(self):
        self._stop = True
        self.scheduler.shutdown(wait=False)
        # остановим все слушатели
        for t in self.event_threads + self.poll_threads:
            t.join(timeout=2)

    # ---------- interval ----------
    def _add_interval_job(self, job):
        # поддержка "cron: ..." или секунд
        schedule = job.get("schedule", "cron: 0 * * * *")
        if schedule.startswith("cron:"):
            # "cron: M H DoM Mth DoW"
            _, expr = schedule.split(":", 1)
            fields = expr.strip().split()
            minute, hour, day, month, dow = fields
            self.scheduler.add_job(self._run_incremental, "cron",
                minute=minute, hour=hour, day=day, month=month, day_of_week=dow,
                args=[job], id=f"job_{job['name']}")
        else:
            seconds = int(job.get("every_seconds", 3600))
            self.scheduler.add_job(self._run_incremental, "interval",
                seconds=seconds, args=[job], id=f"job_{job['name']}")
        logger.info(f"Scheduled interval job: {job['name']} ({schedule})")

    # ---------- event (true FB events) ----------
    def _add_event_listener(self, job):
        ev_name = job["event_name"]
        t = threading.Thread(target=self._event_loop, args=(job, ev_name), daemon=True)
        t.start()
        self.event_threads.append(t)
        logger.info(f"Started FB event listener for {job['name']} on '{ev_name}'")

    def _event_loop(self, job, ev_name):
        while not self._stop:
            try:
                self.fb.connect()
                conduit = fdb.EventConduit(self.fb.conn, [ev_name])
                while not self._stop:
                    counts = conduit.wait()   # блокирующий вызов
                    if counts.get(ev_name, 0) > 0:
                        logger.info(f"Event '{ev_name}' received: {counts[ev_name]}")
                        self._run_incremental(job)
            except Exception as e:
                logger.exception(e)
                time.sleep(3)  # бэк-офф и переподключение

    # ---------- poll (pseudo-event on MAX(id)) ----------
    def _add_poll_loop(self, job):
        t = threading.Thread(target=self._poll_loop, args=(job,), daemon=True)
        t.start()
        self.poll_threads.append(t)
        logger.info(f"Started poll loop for {job['name']}")

    def _poll_loop(self, job):
        every = int(job.get("poll_every_seconds", 15))
        src = job["source_table"]
        inc = job["incremental"]
        col = inc["column"]

        while not self._stop:
            try:
                self.fb.connect()
                cur = self.fb.conn.cursor()
                cur.execute(f"SELECT MAX({col}) FROM {src}")
                max_id = cur.fetchone()[0] or 0
                last = self.state.get(job["name"]).get("last_id") or 0
                if max_id > last:
                    logger.info(f"{job['name']}: new {col} detected: {max_id} > {last}")
                    self._run_incremental(job)
                time.sleep(every)
            except Exception as e:
                logger.exception(e)
                time.sleep(3)

    # ---------- общая инкрементальная загрузка ----------
    def _run_incremental(self, job):
        try:
            mode = job["mode"]
            target = job["target_table"]
            upsert_key = job["upsert_key"]
            inc = job["incremental"]
            inc_col = inc["column"]
            inc_type = inc["type"]

            # вычисляем границу
            st = self.state.get(job["name"])
            where_clause = "1=1"
            if inc_type == "id":
                last_id = st.get("last_id") or 0
                where_clause = f"{inc_col} > {last_id}"
                query = job.get("source_query") or f"SELECT * FROM {job['source_table']} WHERE {where_clause}"
            else:
                last_ts = st.get("last_ts")
                if last_ts:
                    where_clause = f"{inc_col} >= '{last_ts}'"
                query = job.get("source_query") or f"SELECT * FROM {job['source_table']} WHERE {where_clause}"

            total = 0
            columns = None
            for rows in self.fb.fetch_iter(query, batch_size=1000):
                if not rows:
                    continue
                if columns is None:
                    # Получим имена колонок через повторный курсор (упрощённо)
                    cur = self.fb.conn.cursor()
                    cur.execute(query + " ROWS 1")
                    columns = [d[0] for d in cur.description]

                df = self.etl(rows, columns)  # ваш transform()
                if df.empty:
                    continue
                total += len(df)
                self.pg.upsert_dataframe(df, target, upsert_key)

                # Обновим маркер инкремента по ходу
                if inc_type == "id" and inc_col in df.columns:
                    max_seen = int(df[inc_col].max())
                    self.state.set_last_id(job["name"], max_seen)
                elif inc_type == "timestamp" and inc_col in df.columns:
                    max_seen = df[inc_col].max()
                    if not pd.isna(max_seen):
                        self.state.set_last_ts(job["name"], pd.to_datetime(max_seen, utc=True).isoformat())

                        logger.info(f"{job['name']}: upserted {total} rows into {target}")
        except Exception as e:
            logger.exception(e)
            raise
