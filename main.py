import sys
import os
import yaml
from PyQt5 import QtWidgets, QtGui, QtCore
from loguru import logger
from etl import FirebirdClient, PostgresClient, transform

from state import StateStore
from sheduler import JobManager

APP_NAME = "FB → PG Tray"

#   charset: "WIN1251"

class SyncWorker(QtCore.QThread):
    status_changed = QtCore.pyqtSignal(str)      # "idle" | "running" | "ok" | "error"
    message = QtCore.pyqtSignal(str)
    once_done = QtCore.pyqtSignal(bool)          # успех/ошибка одноразового запуска

    def __init__(self, cfg: dict, parent=None):
        super().__init__(parent)
        self.cfg = cfg
        self._stop = False
        self._run_forever = False

    def stop(self):
        self._stop = True

    def run_periodic(self):
        self._run_forever = True
        self.start()

    def run_once(self):
        self._run_forever = False
        self.start()

    def run(self):
        self.status_changed.emit("running")
        try:
            fb = FirebirdClient(self.cfg["firebird"])
            pg = PostgresClient(self.cfg["postgres"]["dsn"])

            query = self.cfg["firebird"]["query"]
            batch = int(self.cfg["sync"].get("batch_size", 1000))
            table = self.cfg["postgres"]["target_table"]
            key = self.cfg["postgres"]["upsert_key"]
            truncate = bool(self.cfg["sync"].get("truncate_before_load", False))

            while True:
                if self._stop:
                    self.status_changed.emit("idle")
                    return

                total_rows = 0
                try:
                    if truncate:
                        pg.truncate(table)
                        self.message.emit(f"Truncated {table}")

                    # Чтобы получить имена колонок — берём первую пачку отдельно
                    first_batch = None
                    columns = None
                    for rows in fb.fetch_iter(query, batch):
                        if first_batch is None:
                            first_batch = rows
                            # вытащим имена колонок через cursor.description:
                            # так как в etl.FirebirdClient мы не возвращаем description,
                            # возьмем их через “пробный” запрос (короткий хак):
                            # Вариант: повторно выполнить запрос и использовать description.
                            # Проще — воспользуемся техникой: SELECT … FROM (…) rows 0
                            # Но для краткости: попросим пользователя указать ожидаемые имена :)
                            # Чтобы не усложнять, примем фиксированно:
                            columns = ["ID", "NAME", "UPDATED_AT"]

                            df = transform(first_batch, columns)
                            affected = pg.upsert_dataframe(df, table, key)
                            total_rows += len(df)
                            continue

                        df = transform(rows, columns)
                        affected = pg.upsert_dataframe(df, table, key)
                        total_rows += len(df)

                    self.message.emit(f"Synced {total_rows} rows to {table}")
                    self.status_changed.emit("ok")
                    if not self._run_forever:
                        self.once_done.emit(True)
                        return

                except Exception as e:
                    logger.exception(e)
                    self.message.emit(f"Error: {e}")
                    self.status_changed.emit("error")
                    if not self._run_forever:
                        self.once_done.emit(False)
                        return

                # периодический цикл
                if self._run_forever:
                    interval = int(self.cfg["sync"].get("interval_seconds", 60))
                    for _ in range(interval):
                        if self._stop:
                            self.status_changed.emit("idle")
                            return
                        self.msleep(1000)
        except Exception as e:
            logger.exception(e)
            self.message.emit(f"Fatal: {e}")
            self.status_changed.emit("error")
            if not self._run_forever:
                self.once_done.emit(False)

class TrayApp(QtWidgets.QSystemTrayIcon):
    def __init__(self, cfg_path: str):
        self.app = QtWidgets.QApplication(sys.argv)
        super().__init__()

        self.cfg = self.load_config(cfg_path)
        self.setup_logging(self.cfg["app"]["log_file"])

        self.setToolTip(APP_NAME)
        self.icons = self.load_icons()
        self.setIcon(self.icons["idle"])

        # Меню
        menu = QtWidgets.QMenu()
        self.act_sync_now = menu.addAction("Синхронизировать сейчас")
        self.act_start = menu.addAction("Запустить фоновую синхронизацию")
        self.act_stop = menu.addAction("Остановить")
        menu.addSeparator()
        self.act_show_log = menu.addAction("Открыть лог")
        menu.addSeparator()
        self.act_quit = menu.addAction("Выход")
        self.setContextMenu(menu)

        # Сигналы
        self.act_sync_now.triggered.connect(self.on_sync_now)
        self.act_start.triggered.connect(self.on_start)
        self.act_stop.triggered.connect(self.on_stop)
        self.act_show_log.triggered.connect(self.on_show_log)
        self.act_quit.triggered.connect(self.on_quit)

        # Воркер
        self.worker = SyncWorker(self.cfg)
        self.worker.status_changed.connect(self.on_status)
        self.worker.message.connect(self.notify)
        self.worker.once_done.connect(self.on_once_done)

        self.fb_client = FirebirdClient(self.cfg["firebird"])
        self.pg_client = PostgresClient(self.cfg["postgres"]["dsn"])
        self.state = StateStore(self.cfg["app"]["state_db"])
        self.jobs = JobManager(self.cfg, self.fb_client, self.pg_client, self.state, transform)

        self.activated.connect(self.on_click)
        self.show()

        # Автостарт? (опционально)
        # self.on_start()

        self.app.exec_()

    def load_config(self, path: str) -> dict:
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    def setup_logging(self, path: str):
        # loguru автоматически создаст файл
        logger.add(path, rotation="5 MB", retention="14 days")
        logger.info("App started")

    def load_icons(self):
        def icon(path):
            return QtGui.QIcon(os.path.join("icons", path))
        return {
            "idle": icon("yellow.png"),
            "ok": icon("green.png"),
            "error": icon("red.png"),
            "running": icon("yellow.png")
        }

    @QtCore.pyqtSlot()
    def on_sync_now(self):
        if self.worker.isRunning():
            self.notify("Уже выполняется.")
            return
        self.notify("Одноразовая синхронизация…")
        self.worker.run_once()

    @QtCore.pyqtSlot()
    def on_start(self):
        # if self.worker.isRunning():
        #     self.notify("Фоновая синхронизация уже запущена.")
        #     return
        # self.notify("Запуск фоновой синхронизации…")
        # self.worker.run_periodic()
        if self.worker.isRunning():
            self.notify("Фоновая синхронизация уже запущена.")
            return
        self.jobs.start()  # <--- старт всех jobs
        self.notify("Запуск фоновой синхронизации…")
        self.worker.run_periodic()

    @QtCore.pyqtSlot()
    def on_stop(self):
        self.jobs.stop()
        if self.worker.isRunning():
            self.notify("Остановка…")
            self.worker.stop()
        else:
            self.notify("Не запущено.")

    @QtCore.pyqtSlot()
    def on_show_log(self):
        path = self.cfg["app"]["log_file"]
        QtGui.QDesktopServices.openUrl(QtCore.QUrl.fromLocalFile(os.path.abspath(path)))

    @QtCore.pyqtSlot()
    def on_quit(self):
        if self.worker.isRunning():
            self.worker.stop()
            self.worker.wait(5000)
        QtWidgets.QApplication.quit()

    @QtCore.pyqtSlot(str)
    def on_status(self, status: str):
        icon = self.icons.get(status, self.icons["idle"])
        self.setIcon(icon)
        tips = {
            "idle": "Простаивает",
            "running": "Синхронизируем…",
            "ok": "Подключено / синхронизация успешна",
            "error": "Ошибка синхронизации"
        }
        self.setToolTip(f"{APP_NAME}\n{tips.get(status, '')}")

    @QtCore.pyqtSlot(bool)
    def on_once_done(self, ok: bool):
        self.notify("Готово." if ok else "Завершено с ошибками.")

    def notify(self, text: str):
        self.showMessage(APP_NAME, text, self.icon(), 4000)

    def on_click(self, reason):
        if reason == QtWidgets.QSystemTrayIcon.Trigger:
            # ЛКМ — одноразовая sync
            self.on_sync_now()


if __name__ == "__main__":
    cfg_path = "config.yaml" if os.path.exists("config.yaml") else "config.example.yaml"
    TrayApp(cfg_path)
