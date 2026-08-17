# storage_sqlite.py
from __future__ import annotations
import sqlite3, time, threading
from typing import Iterable, Optional, Tuple, Dict, Any

Row = Dict[str, Any]

class Storage:
    def __init__(self, path: str = "baseDatos.db") -> None:
        self.path = path
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._migrate()

    def _migrate(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS cps (
          id TEXT PRIMARY KEY,
          location TEXT NOT NULL,
          price REAL NOT NULL DEFAULT 0.0,
          status TEXT NOT NULL CHECK (status IN ('ACTIVADO','PARADO','SUMINISTRANDO','AVERIADO','DESCONECTADO')),
          driver_id TEXT,
          kw REAL NOT NULL DEFAULT 0.0,
          temp REAL NOT NULL DEFAULT 0.1,
          euros REAL NOT NULL DEFAULT 0.0,
          last_seen INTEGER,
          security_token TEXT
        );
        CREATE TABLE IF NOT EXISTS drivers (
          id TEXT PRIMARY KEY,
          name TEXT
        );
        CREATE TABLE IF NOT EXISTS sessions (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          cp_id TEXT NOT NULL,
          driver_id TEXT NOT NULL,
          start_ts INTEGER NOT NULL,
          end_ts INTEGER,
          kwh REAL,
          euros REAL,
          end_reason TEXT
        );
        CREATE TABLE IF NOT EXISTS events (
          ts INTEGER NOT NULL,
          type TEXT NOT NULL,
          cp_id TEXT,
          driver_id TEXT,
          payload TEXT
        );
        """
        with self._lock:
            self.conn.executescript(ddl)
            self.conn.commit()

    # ---------- CPs ----------
    def upsert_cp(self, cp_id: str, location: str, price: float = 0.0,
                  status: str = "DESCONECTADO", token: Optional[str] = None) -> None:
        """
        Inserta o actualiza un CP.
        Nota: Si se pasa 'token', se actualiza. Si token es None, se mantiene el valor existente en BD (si lo hubiera).
        """
        now = int(time.time())
        with self._lock:
            self.conn.execute(
                """INSERT INTO cps(id, location, price, status, last_seen, security_token)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    location=excluded.location,
                    price=excluded.price,
                    status=excluded.status,
                    last_seen=excluded.last_seen,
                    security_token=COALESCE(?, cps.security_token)""",
                (cp_id, location, price, status, now, token, token),
            )
            self.conn.commit()

    def get_cp_security_token(self, cp_id: str) -> Optional[str]:
        """Recupera el token de seguridad de un CP para el cifrado."""
        with self._lock:
            row = self.conn.execute(
                "SELECT security_token FROM cps WHERE id=?", (cp_id,)
            ).fetchone()
            if row and row["security_token"]:
                return row["security_token"]
            return None

    def set_cp_status(self, cp_id: str, status: str,
                      driver_id: Optional[str] = None) -> None:
        now = int(time.time())
        with self._lock:
            self.conn.execute(
                "UPDATE cps SET status=?, driver_id=?, last_seen=? WHERE id=?",
                (status, driver_id, now, cp_id),
            )
            self.conn.commit()

    def update_cp_metrics(self, cp_id: str, kw: float, euros: float,
                          driver_id: Optional[str], status: Optional[str]) -> None:
        now = int(time.time())
        with self._lock:
            if status:
                self.conn.execute(
                """UPDATE cps SET kw=?, euros=?, driver_id=?, status=?, last_seen=? WHERE id=?""",
                (kw, euros, driver_id, status, now, cp_id),
                )
            else:
                self.conn.execute(
                """UPDATE cps SET kw=?, euros=?, driver_id=?, last_seen=? WHERE id=?""",
                (kw, euros, driver_id, now, cp_id),
                )
            self.conn.commit()

    def list_cps_for_panel(self) -> Iterable[Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT id, location, price, status, driver_id, kw, euros FROM cps ORDER BY id"
            ).fetchall()

    def mark_cp_disconnected(self, cp_id: str) -> None:
        now = int(time.time())
        with self._lock:
            self.conn.execute(
                "UPDATE cps SET status='DESCONECTADO', driver_id=NULL, last_seen=? WHERE id=?",
                (now, cp_id),
            )
            self.conn.commit()

    # ---------- Listados y getters de CPs (NUEVO) ----------
    def list_cps_ids_and_status(self) -> list[tuple[str, str]]:
        with self._lock:
            cur = self.conn.execute("SELECT id, UPPER(status) AS st FROM cps ORDER BY id")
            return [(row["id"], row["st"]) for row in cur.fetchall()]

    def list_cps_by_status(self, statuses: Iterable[str]) -> list[str]:
        sts = [s.upper() for s in statuses]
        qmarks = ",".join(["?"] * len(sts))
        with self._lock:
            cur = self.conn.execute(
                f"SELECT id FROM cps WHERE UPPER(status) IN ({qmarks}) ORDER BY id",
                sts,
            )
            return [row["id"] for row in cur.fetchall()]

    def get_cp_status(self, cp_id: str) -> str | None:
        with self._lock:
            cur = self.conn.execute("SELECT UPPER(status) AS st FROM cps WHERE id=?", (cp_id,))
            row = cur.fetchone()
            return (row["st"] if row else None)

    # Wrapper para mantener compatibilidad con el código de la Central
    def update_cp_status(self, cp_id: str, status: str) -> None:
        self.set_cp_status(cp_id, status, None)


    # ---------- Sesiones ----------
    def begin_session(self, cp_id: str, driver_id: str) -> int:
        now = int(time.time())
        with self._lock:
            cur = self.conn.execute(
                "INSERT INTO sessions(cp_id, driver_id, start_ts) VALUES (?, ?, ?)",
                (cp_id, driver_id, now),
            )
            last = cur.lastrowid
            self.conn.commit()
            return last

    def end_session(self, cp_id: str, driver_id: str, reason: str,
                    kwh: float | None, euros: float | None) -> None:
        now = int(time.time())
        with self._lock:
            self.conn.execute(
            """UPDATE sessions
                SET end_ts=?, kwh=COALESCE(?, kwh), euros=COALESCE(?, euros), end_reason=?
                WHERE id = (SELECT id FROM sessions
                            WHERE cp_id=? AND driver_id=? AND end_ts IS NULL
                            ORDER BY id DESC LIMIT 1)""",
            (now, kwh, euros, reason, cp_id, driver_id),
            )
            self.conn.commit()

    # ---------- Utilidad ----------
    def add_event(self, typ: str, cp_id: str | None, driver_id: str | None, payload: str) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO events(ts, type, cp_id, driver_id, payload) VALUES (?, ?, ?, ?, ?)",
                (int(time.time()), typ, cp_id, driver_id, payload),
            )
            self.conn.commit()
