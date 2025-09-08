from typing import List, Dict, Any, Iterable
from loguru import logger
import pandas as pd
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
import fdb  # драйвер для старых FB (включая 1.5)

class FirebirdClient:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.conn = None

    def connect(self):
        if self.conn:
            return
        self.conn = fdb.connect(
            host=self.cfg.get("host", "localhost"),
            port=int(self.cfg.get("port", 3050)),
            database=self.cfg["database"],
            user=self.cfg.get("user", "SYSDBA"),
            password=self.cfg.get("password", "masterkey"),
            charset=self.cfg.get("charset", "WIN1251"),
            sql_dialect=int(self.cfg.get("dialect", 3)),
            timeout=int(self.cfg.get("timeout", 20)),
        )
        logger.info("Connected to Firebird")

    def fetch_iter(self, query: str, batch_size: int = 1000) -> Iterable[List[tuple]]:
        self.connect()
        cur = self.conn.cursor()
        cur.execute(query)
        while True:
            rows = cur.fetchmany(batch_size)
            if not rows:
                break
            yield rows

    def close(self):
        try:
            if self.conn:
                self.conn.close()
                logger.info("Firebird connection closed")
        finally:
            self.conn = None


class PostgresClient:
    def __init__(self, dsn: str):
        self.engine = sa.create_engine(dsn, pool_pre_ping=True)

    def upsert_dataframe(self, df: pd.DataFrame, table: str, key: str):
        if df.empty:
            return 0
        with self.engine.begin() as conn:
            # генерируем upsert (ON CONFLICT DO UPDATE)
            cols = list(df.columns)
            stmt = pg_insert(sa.table(table, *[sa.column(c) for c in cols])) \
                .values(df.to_dict(orient="records"))
            update_dict = {c: getattr(stmt.excluded, c) for c in cols if c != key}
            stmt = stmt.on_conflict_do_update(index_elements=[key], set_=update_dict)
            res = conn.execute(stmt)
            return res.rowcount

    def truncate(self, table: str):
        with self.engine.begin() as conn:
            conn.execute(sa.text(f'TRUNCATE TABLE {table}'))


def transform(rows: List[tuple], columns: List[str]) -> pd.DataFrame:
    """Место для ‘вжух’ — здесь нормализуем/очищаем данные."""
    df = pd.DataFrame.from_records(rows, columns=columns)
    # Пример: зачистка строк
    if "NAME" in df.columns:
        df["NAME"] = df["NAME"].astype(str).str.strip()
    # Пример: переименование колонок под целевую схему
    rename_map = {"ID": "id", "NAME": "name", "UPDATED_AT": "updated_at"}
    df = df.rename(columns=rename_map)
    # Пример: типы
    if "updated_at" in df.columns:
        df["updated_at"] = pd.to_datetime(df["updated_at"], errors="coerce", utc=True)
    return df
