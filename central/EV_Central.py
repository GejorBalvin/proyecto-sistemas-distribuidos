"""
EV_Central
==========

Esqueleto del módulo CENTRAL para la práctica de EVCharging. Este programa
representa la central que gobierna toda la red de puntos de recarga.

[RELEASE 2] Actualizaciones:
- Auditoría de eventos.
- Soporte para cifrado AES con los CPs.
- Integración con Security Token (Consulta a API Registry).
"""

from __future__ import annotations

import argparse
import os
import socket
import sqlite3
import threading
import logging
import time
import sys
from flask import Flask, request, jsonify
from flask_cors import CORS # <--- 1. Import it
import requests
import urllib3

from typing import Dict, Tuple, List, Optional
from kafka import KafkaProducer, KafkaConsumer, errors as kerrors

from central.storage_sqlite import Storage
from common.protocol import Operation, build_message, parse_message
# Importamos la clase de seguridad
from common.security import AESCipher

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logging.basicConfig(level=logging.INFO, format="[Central] %(asctime)s - %(levelname)s - %(message)s")
logging.getLogger("kafka").setLevel(logging.ERROR)


class CentralServer:
    """Servidor principal de la Central.

    Acepta conexiones TCP de CPs (Engine y Monitor) y Drivers. Mantiene un
    registro de los puntos de recarga y gestiona los eventos del sistema.
    """

    # --- CAMBIO: Añadido registry_url al constructor ---
    def __init__(self, host: str, port: int, kafka_bootstrap: str, registry_url: str, db_path: str = "baseDatos.db") -> None:
        if not kafka_bootstrap:
            raise ValueError("Debes indicar --kafka-bootstrap (host:puerto)")
        self.host = host
        self.port = port
        self.kafka_bootstrap = kafka_bootstrap
        self.registry_url = registry_url # Guardamos la URL del Registry

        # Socket de escucha
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # Estructuras EN MEMORIA solo para conexiones vivas
        self.cp_conn_by_id: Dict[str, socket.socket] = {}   # id_cp -> socket CP
        self.conn_to_cp: Dict[socket.socket, str] = {}      # socket -> id_cp
        self.clients: Dict[str, socket.socket] = {}         # driver_id -> socket
        self.active_session: Dict[str, str] = {}            # cp_id -> driver_id

        # Diccionario para guardar los objetos de cifrado de cada CP
        self.cp_ciphers: Dict[str, AESCipher] = {}

        self.lock = threading.Lock()

        # BD como fuente de verdad (Local para estadísticas)
        self.storage = Storage(db_path)

        # Kafka
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                acks="all",
                linger_ms=5,
                retries=3,
                value_serializer=lambda v: v if isinstance(v, (bytes, bytearray)) else str(v).encode("utf-8"),
            )
        except kerrors.KafkaError as e:
            raise SystemExit(f"No se pudo crear KafkaProducer contra {self.kafka_bootstrap}: {e}")

        # Validación rápida del cluster
        try:
            if not self.producer.bootstrap_connected():
                raise SystemExit(f"No hay conexión con el broker Kafka en {self.kafka_bootstrap}")
        except Exception as e:
            raise SystemExit(f"Error validando conexión con Kafka: {e}")

        # Topics
        self.topic_telemetria = "ev.telemetria"
        self.topic_eventos    = "ev.eventos"
        self.topic_status = "ev.status"
        self.topic_audit = "ev.auditorias"
        self._hb_stop = threading.Event()

    def audit(self, event_type: str, details: str, source: str):
        """Registra un evento de auditoría (Log + BD)."""
        if event_type != 'STATE_UPDATE':
            logging.info(f"[AUDIT] {event_type} | Src: {source} | {details}")
            self._kafka_send(self.topic_audit, f"[AUDIT] {event_type} | Src: {source} | {details}")

        try:
            self.storage.add_event(str(event_type), None, None, f"{source}: {details}")
        except Exception as e:
            logging.error(f"Error escribiendo auditoría en BD: {e}")

    def _kafka_send(self, topic: str, value: str) -> None:
        if not self.producer:
            logging.error("KafkaProducer no inicializado, no se puede publicar.")
            return
        try:
            fut = self.producer.send(topic, value=value)
            fut.get(timeout=3)
        except Exception as e:
            logging.error(f"[Kafka] Error enviando a {topic}: {e}")

    def start(self) -> None:
        """Arranca el servidor central y acepta conexiones TCP."""
        with self.storage._lock:
            #self.storage.conn.execute("UPDATE cps SET status='DESCONECTADO'")
            self.storage.conn.commit()

        try:
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen(64)
            threading.Thread(target=self._admin_loop, name="admin-loop", daemon=True).start()
            # threading.Thread(target=self._rest_api, name="rest-api").start()

        except OSError as e:
            logging.error(f"No se pudo abrir el puerto {self.host}:{self.port}: {e}")
            raise

        logging.info(f"EV_Central escuchando en {self.host}:{self.port} | Kafka: {self.kafka_bootstrap}")
        self._status_send("CENTRAL_UP")
        threading.Thread(target=self._heartbeat_loop, name="hb", daemon=True).start()

        try:
            while True:
                try:
                    self.server_socket.settimeout(1.0)
                    try:
                        client_socket, addr = self.server_socket.accept()
                    except socket.timeout:
                        continue # Si no viene nadie en 1 seg, volvemos a comprobar si hay Ctrl+C

                    # Si conectan, volvemos a poner el socket en modo bloqueante para el cliente
                    self.server_socket.settimeout(None)

                    logging.info(f"Nueva conexión desde {addr}")
                    t = threading.Thread(target=self.handle_client, args=(client_socket, addr), daemon=True)
                    t.start()
                except OSError as e:
                    logging.warning(f"Error en accept(): {e}")
                    continue
        except KeyboardInterrupt:
            logging.info("Apagando la central...")
        finally:
            try:
                self._hb_stop.set()
                self.producer.flush(2)
                self.producer.close(2)
            except Exception:
                pass
            try:
                self._status_send("CENTRAL_DOWN")
                self.server_socket.close()
            except Exception:
                pass
            os._exit(0)

    def handle_client(self, conn: socket.socket, addr) -> None:
        identified_cp_id = None
        current_cipher = None
        identified = False

        try:
            while conn.fileno() != -1:
                try:
                    data = conn.recv(4096)
                except OSError as e:
                    logging.warning(f"Error de lectura en socket: {e}")
                    self._on_disconnect(conn)
                    break

                if not data:
                    self._on_disconnect(conn)
                    break

                # Lógica de Descifrado
                try:
                    if identified_cp_id:
                        current_cipher = self.cp_ciphers.get(identified_cp_id)

                    op, fields = parse_message(data, cipher=current_cipher)
                except ValueError:
                    # Fallback
                    try:
                        op, fields = parse_message(data, cipher=None)
                    except ValueError as e:
                        logging.warning(f"Mensaje inválido o indescifrable desde {addr}: {e}")
                        continue

                # Auditoría
                self.audit(op.value, str(fields), f"IP:{addr}")

                if not identified:
                    if op == Operation.BOOT and len(fields) >= 1:
                        cp_id_temp = (fields[0] or "").strip()
                        logging.info(f"Conectado CP {cp_id_temp} desde {addr}")
                        identified = True
                    elif op == Operation.AUTH_REQUEST and len(fields) >= 1:
                        driver_id_temp = (fields[0] or "").strip()
                        logging.info(f"Conectado DRIVER {driver_id_temp} desde {addr}")
                        identified = True

                if op == Operation.BOOT:
                    actual_id = self.register_cp(fields, conn)
                    if actual_id:
                        identified_cp_id = actual_id
                        current_cipher = self.cp_ciphers.get(actual_id)

                elif op == Operation.AUTH_REQUEST:
                    self.process_auth_request(fields, conn)
                elif op == Operation.STATE_UPDATE:
                    self.update_state(op, fields)
                elif op == Operation.RECONNECT:
                    self.process_reconnect(fields)
                elif op == Operation.ERROR:
                    self.process_error(fields)
                elif op == Operation.STOP_CHARGE:
                    self.process_stop(fields)
                else:
                    logging.info(f"Operación {op} no implementada todavía")
        finally:
            try:
                conn.close()
            except Exception:
                pass
            self._on_disconnect(conn)

    def register_cp(self, fields: List[str], conn: socket.socket) -> Optional[str]:
        """Autentica un CP consultando al Registry y registra conexión."""
        if len(fields) < 2:
            logging.warning("BOOT sin suficientes campos")
            try:
                conn.sendall(build_message(Operation.NACK, ["BOOT_KO", "MISSING_FIELDS"], cipher=None))
            except Exception: pass
            return None

        cp_id = fields[0].strip()
        cp_loc = fields[1].strip()
        price_in_msg = float(fields[2]) if len(fields) >= 3 else None

        # --- CAMBIO IMPORTANTE: Consultar Token al Registry Remoto (API) ---
        token = None
        try:
            # Endpoint interno que creamos en el Registry
            url = f"{self.registry_url}/internal/get-token"
            logging.info(f"Consultando token a Registry en {url} para {cp_id}...")

            # verify=False porque usamos certificados autofirmados
            resp = requests.get(url, params={"id": cp_id}, verify=False, timeout=3)

            if resp.status_code == 200:
                data = resp.json()
                token = data.get("token")
            else:
                logging.warning(f"Registry devolvió {resp.status_code}: {resp.text}")
        except Exception as e:
            logging.error(f"Error conectando con Registry para obtener token: {e}")
            # Opcional: Intentar fallback a BD local si falla la red
            token = self.storage.get_cp_security_token(cp_id)
        # -------------------------------------------------------------------

        cipher_for_this_cp = None

        if token:
            try:
                cipher_for_this_cp = AESCipher(token)
                with self.lock:
                    self.cp_ciphers[cp_id] = cipher_for_this_cp
                logging.info(f"Seguridad activada para CP {cp_id} (Token obtenido de Registry).")
                self.audit("SEC_INIT", "Cifrado activado", cp_id)
            except Exception as e:
                logging.error(f"Error iniciando seguridad para {cp_id}: {e}")
                return None
        else:
            logging.error(f"ACCESO DENEGADO a {cp_id}: No está registrado en el Registry.")
            self.audit("AUTH_FAIL", "Intento de conexión sin registro previo", cp_id)
            try:
                conn.sendall(build_message(Operation.NACK, ["BOOT_KO", "NOT_REGISTERED"], cipher=None))
            except: pass
            return None

        # 2. Lógica de BD Local (Para estadísticas)
        with self.storage._lock:
            row: sqlite3.Row = self.storage.conn.execute(
                "SELECT id, location, price FROM cps WHERE id=?", (cp_id,)
            ).fetchone()

        # Guardamos en la BD local de la Central (PC1) el estado, pero NO sobrescribimos el token
        # porque el token real vive en el Registry (PC3).
        if row:
            current_loc = row["location"]
            current_price = float(row["price"]) if row["price"] is not None else 0.0
            new_loc = cp_loc if cp_loc else current_loc
            new_price = price_in_msg if price_in_msg is not None else current_price
            self.storage.upsert_cp(cp_id, new_loc, price=new_price, status="ACTIVADO", token=None)
            location, price = new_loc, str(new_price)
        else:
            new_price = price_in_msg if price_in_msg is not None else 0.0
            self.storage.upsert_cp(cp_id, cp_loc, price=new_price, status="ACTIVADO", token=None)
            location, price = cp_loc, str(new_price)

        # 3. Gestión de Sockets
        old_conn = None
        with self.lock:
            old_conn = self.cp_conn_by_id.get(cp_id)
            if old_conn is not None and old_conn is not conn:
                try: old_conn.close()
                except: pass
                self.conn_to_cp.pop(old_conn, None)

            self.conn_to_cp[conn] = cp_id
            self.cp_conn_by_id[cp_id] = conn

        self.storage.set_cp_status(cp_id, "ACTIVADO", driver_id=None)

        # 4. Enviar ACK
        self._kafka_send(self.topic_eventos, f"BOOT_OK;{cp_id}")
        try:
            ack_msg = build_message(Operation.ACK, ["BOOT_OK", location, price], cipher=cipher_for_this_cp)
            conn.sendall(ack_msg)
        except OSError as e:
            logging.error(f"No se pudo enviar BOOT_ACK a {cp_id}: {e}")

        return cp_id

    def process_auth_request(self, fields: List[str], conn: socket.socket) -> None:
        if len(fields) < 2: return
        client_id, cp_id = fields[0], fields[1]

        if cp_id == "":
            with self.lock: self.clients[client_id] = conn
            return

        with self.storage._lock:
            row = self.storage.conn.execute("SELECT status FROM cps WHERE id=?", (cp_id,)).fetchone()

        if not row:
            conn.sendall(build_message(Operation.AUTH_RESPONSE, ["KO", cp_id, "NO_SUCH_CP"]))
            self._kafka_send(self.topic_eventos, f"AUTH_KO;{client_id};{cp_id};NO_SUCH_CP")
            return

        estado = row["status"]
        if estado != "ACTIVADO":
            conn.sendall(build_message(Operation.AUTH_RESPONSE, ["KO", cp_id, f"STATE_{estado}"]))
            self._kafka_send(self.topic_eventos, f"AUTH_KO;{client_id};{cp_id};STATE_{estado}")
            return

        try:
            self.storage.set_cp_status(cp_id, "SUMINISTRANDO", driver_id=client_id)
            self.storage.begin_session(cp_id, client_id)
        except Exception:
            conn.sendall(build_message(Operation.AUTH_RESPONSE, ["KO", cp_id, "DB_ERROR"]))
            return

        self._kafka_send(self.topic_eventos, f"START_CHARGE;{client_id};{cp_id}")
        self.audit("AUTH_OK", f"Cliente {client_id} inicia carga en {cp_id}", "Central")

        conn.sendall(build_message(Operation.AUTH_RESPONSE, ["OK", cp_id]))
        self._kafka_send(self.topic_eventos, f"AUTH_OK;{client_id};{cp_id}")

        with self.lock:
            self.clients[client_id] = conn
            self.active_session[cp_id] = client_id

    def update_state(self, operation: Operation, fields: List[str]) -> None:
        if len(fields) < 5: return
        cp_id = (fields[0] or "").strip()

        with self.storage._lock:
            row = self.storage.conn.execute("SELECT driver_id FROM cps WHERE id=?", (cp_id,)).fetchone()
        if not row: return

        if row["driver_id"] and row["driver_id"] != fields[3] and row["driver_id"] != "":
            self._kafka_send(self.topic_eventos, f"CP_REJECT;{row['driver_id']}")

        try:
            kw = float(fields[1])
            euros = float(fields[2])
        except: kw, euros = 0.0, 0.0

        driver_id = fields[3] or None
        estado = (fields[4] or "").strip().upper()
        status_to_set = estado if estado in ("ACTIVADO","PARADO","SUMINISTRANDO","AVERIADO","DESCONECTADO") else None

        self.storage.update_cp_metrics(cp_id, kw, euros, driver_id, status_to_set)

        if estado == "SUMINISTRANDO" and driver_id:
            with self.lock: self.active_session[cp_id] = driver_id
        else:
            with self.lock:
                if self.active_session.get(cp_id) == driver_id or driver_id is None:
                    self.active_session.pop(cp_id, None)

        d_field = driver_id if driver_id else ""
        self._kafka_send(self.topic_telemetria, f"{cp_id};{kw};{euros};{d_field};{estado}")

    def process_reconnect(self, fields: List[str]) -> None:
        if not fields: return
        cp_id, status = fields[0], fields[1] if len(fields) > 1 else ""
        logging.info(f"Reconexión CP {cp_id} -> {status}")
        self.audit("RECONNECT", f"Estado reportado: {status}", cp_id)
        self.storage.set_cp_status(cp_id, status, driver_id=None)
        self._kafka_send(self.topic_eventos, f"RECONNECT;{cp_id};{status}")

    def process_error(self, fields: List[str]) -> None:
        if not fields: return
        cp_id = fields[0]
        desc = fields[1] if len(fields) > 1 else "Unknown"
        logging.error(f"Error en CP {cp_id}: {desc}")
        self.audit("CP_ERROR", desc, cp_id)
        self.storage.set_cp_status(cp_id, "AVERIADO", driver_id=None)

        driver_id = None
        drv_conn = None
        with self.lock:
            driver_id = self.active_session.pop(cp_id, None)
            if driver_id: drv_conn = self.clients.get(driver_id)

        if driver_id:
            if drv_conn: drv_conn.sendall(build_message(Operation.STOP_CHARGE, [cp_id, driver_id, "ERROR"]))
            self.storage.end_session(cp_id, driver_id, reason="ERROR", kwh=None, euros=None)

        self._kafka_send(self.topic_eventos, f"ERROR;{cp_id};{desc}")

    def process_stop(self, fields: List[str]) -> None:
        if len(fields) < 2: return
        cp_id = fields[0]
        client_id = fields[3]
        motivo = fields[4] if len(fields) > 4 else "FIN_OK"
        kwh = fields[1]
        spent = fields[2]

        logging.info(f"Fin recarga {cp_id}/{client_id}: {motivo}")
        self.audit("STOP_CHARGE", f"Fin recarga. Motivo: {motivo}", cp_id)

        with self.lock: drv_conn = self.clients.get(client_id)
        if drv_conn:
            drv_conn.sendall(build_message(Operation.STOP_CHARGE, [cp_id, client_id, motivo, kwh, spent]))

        self.storage.end_session(cp_id, client_id, reason=motivo, kwh=None, euros=None)
        self.storage.set_cp_status(cp_id, "ACTIVADO", driver_id=None)
        with self.lock: self.active_session.pop(cp_id, None)
        self._kafka_send(self.topic_eventos, f"STOP_OK;{client_id};{cp_id};{motivo}")

    def _on_disconnect(self, conn: socket.socket) -> None:
        cp_id = None
        driver_id = None
        drv_conn = None

        with self.lock:
            cp_id = self.conn_to_cp.pop(conn, None)
            if cp_id:
                self.cp_conn_by_id.pop(cp_id, None)
                self.cp_ciphers.pop(cp_id, None)
                driver_id = self.active_session.pop(cp_id, None)
                if driver_id: drv_conn = self.clients.get(driver_id)
            else:
                removed = [cid for cid, c in list(self.clients.items()) if c is conn]
                for cid in removed: del self.clients[cid]
                return

        if cp_id:
            logging.warning(f"CP {cp_id} desconectado")
            self.audit("DISCONNECT", "Socket cerrado", cp_id)
            self.storage.mark_cp_disconnected(cp_id)
            if driver_id:
                if drv_conn: drv_conn.sendall(build_message(Operation.STOP_CHARGE, [cp_id, driver_id, "CP_DOWN"]))
                self.storage.end_session(cp_id, driver_id, reason="CP_DOWN", kwh=None, euros=None)
            self._kafka_send(self.topic_eventos, f"CP_DOWN;{cp_id}")

    def admin_revoke_key(self, cp_id: str) -> bool:
        """Simula vulnerabilidad: Borra la clave del CP y fuerza desconexión."""
        self.audit("REVOKE", f"Revocando claves de {cp_id}", "AdminPanel")
        # Nota: En distribuido esto solo borra el token local (si lo hubiera) y echa al CP.
        # El CP al reconectar volverá a pedir el token al Registry.
        with self.storage._lock:
            self.storage.conn.execute("UPDATE cps SET security_token=NULL, status='DESCONECTADO' WHERE id=?", (cp_id,))
            self.storage.conn.commit()

        with self.lock:
            if cp_id in self.cp_ciphers: del self.cp_ciphers[cp_id]
            conn = self.cp_conn_by_id.get(cp_id)
            if conn:
                try: conn.close()
                except: pass
                self.cp_conn_by_id.pop(cp_id, None)
                self.conn_to_cp.pop(conn, None)

        logging.warning(f"Claves de {cp_id} revocadas. CP expulsado.")
        return True

    def admin_stop_cp(self, cp_id: str, reason: str = "ADMIN_STOP") -> bool:
        self.audit("ADMIN", f"Forzar parada {cp_id}", "AdminPanel")
        try: st = self.storage.get_cp_status(cp_id)
        except: return False
        if st == "ACTIVADO": self.storage.update_cp_status(cp_id, "PARADO")
        self._kafka_send(self.topic_eventos, f"ADMIN_STOP;{cp_id};{reason}")
        return True

    def admin_resume_cp(self, cp_id: str) -> bool:
        self.audit("ADMIN", f"Reanudar {cp_id}", "AdminPanel")
        try: self.storage.update_cp_status(cp_id, "ACTIVADO")
        except: return False
        self._kafka_send(self.topic_eventos, f"ADMIN_RESUME;{cp_id}")
        return True

    def admin_stop_all(self, reason: str) -> int:
        self.audit("ADMIN", "Stop All", "AdminPanel")
        n = 0
        rows = self.storage.list_cps_ids_and_status()
        for cpid, st in rows:
            if st in ("ACTIVADO", "SUMINISTRANDO"):
                if st == "ACTIVADO": self.storage.update_cp_status(cpid, "PARADO")
                n += 1
        self._kafka_send(self.topic_eventos, f"ADMIN_STOP_ALL;count={n}")
        return n

    def admin_resume_all(self) -> int:
        self.audit("ADMIN", "Resume All", "AdminPanel")
        n = 0
        rows = self.storage.list_cps_ids_and_status()
        for cpid, st in rows:
            if st == "PARADO":
                self.storage.update_cp_status(cpid, "ACTIVADO")
                n += 1
        self._kafka_send(self.topic_eventos, f"ADMIN_RESUME_ALL;count={n}")
        return n

    def _status_send(self, typ: str) -> None:
        try: self._kafka_send(self.topic_status, f"{typ};ts={int(time.time())}")
        except: pass

    def _heartbeat_loop(self, interval=5):
        while not self._hb_stop.is_set():
            self._status_send("CENTRAL_HEARTBEAT")
            self._hb_stop.wait(interval)

    def _admin_loop(self):
        import shlex
        print(">> Panel Admin: stop, resume, stopall, resumeall, exit")
        while True:
            try:
                line = input("admin> ").strip()
                if not line: continue
                args = shlex.split(line)
            except: break
            cmd = args[0].lower()
            if cmd == "exit": os._exit(0)
            elif cmd == "stop" and len(args)>1: self.admin_stop_cp(args[1], " ".join(args[2:]) or "ADMIN")
            elif cmd == "resume" and len(args)>1: self.admin_resume_cp(args[1])
            elif cmd == "stopall": self.admin_stop_all(" ".join(args[1:]) or "ALL")
            elif cmd == "resumeall": self.admin_resume_all()
            elif cmd == "revoke" and len(args) >= 2: self.admin_revoke_key(args[1])

class Api:
    def __init__(self, central: CentralServer) -> None:
        self.central_ref = central
        self.app = Flask(__name__)
        CORS(self.app)
        self._set_up_routes()

    def _set_up_routes(self):
        @self.app.route('/weather/update', methods=['POST'])
        def weather_update():
            cps = request.json.get('cps')

            for cp in cps:
                id, temp = cp.get('id'), cp.get('temp')
                # status = ""

                with self.central_ref.lock:
                    row = self.central_ref.storage.conn.execute(
                        "SELECT temp FROM cps WHERE id=?",
                        (id,)
                    ).fetchone()
                if not row:
                    continue

                old_temp = row["temp"]

                if temp < 0:
                    if old_temp >= 0:
                        self.central_ref.audit("WEATHER", "EV_W", f"CP {id} has had to stop due to bad weather")
                        self.central_ref.admin_stop_cp(id, "BAD_WEATHER")
                else:
                    if old_temp < 0:
                        self.central_ref.audit("WEATHER", "EV_W", f"CP {id} can continue, the weather has gotten better")
                        self.central_ref.admin_resume_cp(id)
                self.central_ref.storage.conn.execute("UPDATE cps SET temp=? WHERE id=?", (temp, id))

            return jsonify({"Status": "OK"})

        @self.app.route('/cp/status', methods=['GET'])
        def get_cps():
            # cp_id = request.json.get('id')
            rows = self.central_ref.storage.conn.execute("SELECT id, location, price, status, driver_id, kw, temp, euros FROM cps").fetchall()

            answer = []
            for row in rows:
                cp = {}
                cp["id"] = row["id"]
                cp["location"] = row["location"]
                cp["price"] = row["price"]
                cp["status"] = row["status"]
                cp["driver_id"] = row["driver_id"]
                cp["kw"] = row["kw"]
                cp["temp"] = row["temp"]
                cp["euros"] = row["euros"]
                answer.append(cp)

            return jsonify(answer)

    def start(self, host: str, port: int):
        threading.Thread(
            target=lambda: self._run(host, port),
            daemon=True
        ).start()

    def _run(self, host: str, port: int):
        self.app.run(
            host=host,
            port=port,
            use_reloader=False
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_Central")
    parser.add_argument("--host", default="0.0.0.0", help="Interfaz")
    parser.add_argument("--port", type=int, required=True, help="Puerto TCP")
    parser.add_argument("--api-host", default="0.0.0.0", help="Interfaz de la API REST")
    parser.add_argument("--api-port", type=int, required=True, help="Puerto TCP para la API REST")
    parser.add_argument("--kafka-bootstrap", help="Broker Kafka")
    # CAMBIO: Usamos --registry-url completo
    parser.add_argument("--registry-url", default="https://localhost:5001", help="URL completa del Registry (ej: https://192.168.1.50:5001)")
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    # Pasamos el registry_url al constructor
    central = CentralServer(args.host, args.port, kafka_bootstrap=args.kafka_bootstrap, registry_url=args.registry_url)
    api = Api(central)
    api.start(args.api_host, args.api_port)
    central.start()

if __name__ == "__main__":
    main()
