# evcharging/driver/EV_Driver.py

from __future__ import annotations

import argparse
import socket
from sys import exception
import threading
import time
import logging

from typing import Tuple

from kafka import KafkaConsumer, errors as kerrors

from common.protocol import Operation, build_message, parse_message

logging.basicConfig(
    level=logging.INFO,
    format="[Driver] %(asctime)s - %(levelname)s - %(threadName)s - %(message)s"
)
logging.getLogger("kafka").setLevel(logging.ERROR)


class DriverApp:
    """
    EV_Driver – Control por sockets con EV_Central + consumo de telemetrías/eventos por Kafka.

    - Sockets (obligatorio): AUTH_REQUEST, AUTH_RESPONSE, STOP_CHARGE, TICKET, etc.
    - Kafka (obligatorio): ev.telemetria (telemetrías), ev.eventos (hitos: AUTH_OK/KO, BOOT_OK, CP_DOWN, etc.)

    En Kafka filtramos mensajes para mostrar SOLO los que afectan a este driver (por driver_id),
    cumpliendo que el conductor “solo reciba mensajes del CP que le suministra”, y pueda ver
    también disponibilidad de CPs (leer eventos).
    """

    def __init__(self, client_id: str, central_addr: Tuple[str, int], kafka_bootstrap: str) -> None:
        if not kafka_bootstrap:
            raise ValueError("Debes indicar --kafka-bootstrap (host:puerto)")

        self.client_id = client_id
        self.central_addr = central_addr
        self.kafka_bootstrap = kafka_bootstrap
        self._tcp_up = False
        self._waiting_auth = False
        self._busy_lock = threading.Lock() #probando
        self._state_lock = threading.RLock()
        self.session_active = False   # True si este driver está cargando (telemetría o AUTH OK)
        self._ignore_telemetry_until = 0.0  # ignorar telemetrías rezagadas tras REJECT/DOWN

        # Socket TCP hacia la Central (plano de control)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        # Kafka Consumers (plano de datos/streaming)
        try:
            # Consumimos telemetrías y eventos en dos suscripciones
            self.telemetry_consumer = KafkaConsumer(
                "ev.telemetria",
                bootstrap_servers=self.kafka_bootstrap,
                enable_auto_commit=True,
                auto_offset_reset="latest",
                group_id=f"driver-{self.client_id}-telemetry",
                value_deserializer=lambda b: b.decode("utf-8")
            )
            self.events_consumer = KafkaConsumer(
                "ev.eventos",
                bootstrap_servers=self.kafka_bootstrap,
                enable_auto_commit=True,
                auto_offset_reset="latest",
                group_id=f"driver-{self.client_id}-events",
                value_deserializer=lambda b: b.decode("utf-8")
            )
            self.status_consumer = KafkaConsumer(
                "ev.status",
                bootstrap_servers=self.kafka_bootstrap,
                enable_auto_commit=True,
                auto_offset_reset="latest",
                group_id=f"driver-{self.client_id}-status",
                value_deserializer=lambda b: b.decode("utf-8"),
            )
        except kerrors.KafkaError as e:
            raise SystemExit(f"No se pudieron crear los consumidores de Kafka en {self.kafka_bootstrap}: {e}")

        # Validación rápida (obtiene metadatos; si hay problema, fallará aquí)
        try:
            _ = self.telemetry_consumer.topics()
            _ = self.events_consumer.topics()
        except Exception as e:
            raise SystemExit(f"Error validando conexión con Kafka: {e}")

        # Hilos de consumo y señal de parada
        self._stop = threading.Event()
        self._t_kafka_telemetry: threading.Thread | None = None
        self._t_kafka_events: threading.Thread | None = None

        # CP en curso (informativo)
        self.current_cp: str | None = None

        self._abort_charge = threading.Event()   #  abortar espera si vemos CP_DOWN

        self._central_up = False
        self._last_hb = 0.0
        self._t_kafka_status: threading.Thread | None = None
        self._t_status_watchdog: threading.Thread | None = None

    # ------------------------------------------------------------------------------------
    # Ciclo de vida
    # ------------------------------------------------------------------------------------
    def connect(self) -> None:
        """Conecta con la Central y arranca los consumidores de Kafka."""
        self._connect_tcp()  # <- en vez de self.sock.connect(...)
        self._t_kafka_telemetry = threading.Thread(
            target=self._consume_telemetry, name="kafka-telemetry", daemon=True
        )
        self._t_kafka_events = threading.Thread(
            target=self._consume_events, name="kafka-events", daemon=True
        )
        self._t_kafka_status = threading.Thread(
            target=self._consume_status, name="kafka-status", daemon=True
        )
        self._t_status_watchdog = threading.Thread(
            target=self._status_watchdog, name="status-watchdog", daemon=True
        )
        self._t_kafka_telemetry.start()
        self._t_kafka_events.start()
        self._t_kafka_status.start()
        self._t_status_watchdog.start()


    def close(self) -> None:
        """Cierre ordenado."""
        self._stop.set()
        try:
            self.status_consumer.close()
        except Exception:
            pass
        try:
            self.telemetry_consumer.close()
        except Exception:
            pass
        try:
            self.events_consumer.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass



    # ------------------------------------------------------------------------------------
    # Consumo Kafka
    # ------------------------------------------------------------------------------------
    def _consume_telemetry(self) -> None:
        """
        ev.telemetria: cp_id;kw;euros_acum;driver_id;estado
        Solo mostramos y actuamos si driver_id == este cliente.
        """
        try:
            for msg in self.telemetry_consumer:
                if self._stop.is_set():
                    break
                payload = msg.value  # str
                parts = payload.split(";")
                if len(parts) >= 5:
                    cp_id, kw, euros, driver_id, estado = parts[0], parts[1], parts[2], parts[3], parts[4]
                    if driver_id == self.client_id:
                        if time.time() < self._ignore_telemetry_until:
                            logging.debug("[Kafka][Telemetría] Ignorada por cooldown REJECT/DOWN")
                            continue
                        logging.info(f"[Kafka][Telemetría] CP {cp_id} – {kw} kW, {euros} €, estado={estado}")
                        st = (estado or "").upper()
                        if st == "SUMINISTRANDO":
                            # Estamos (o seguimos) en sesión → marca activos y bloquea peticiones nuevas
                            with self._state_lock:
                                if not self.current_cp:
                                    self._connect_tcp()
                                    req = build_message(Operation.AUTH_REQUEST, [self.client_id, ""])
                                    try:
                                        self.sock.sendall(req)
                                    except Exception as e:
                                        print(f"[Driver] No se pudo autenticar de nuevo con la central: {e}")
                                    threading.Thread(target=self._listen_during_charge).start()
                                self.session_active = True
                                self.current_cp = cp_id
                        else:
                            # Si era mi CP actual y dejó de suministrar → libera
                            with self._state_lock:
                                if self.current_cp == cp_id:
                                    self.session_active = False
                                    self.current_cp = None
                else:
                    logging.debug(f"[Kafka][Telemetría] payload no reconocido: {payload!r}")
        except Exception as e:
            logging.error(f"[Kafka][Telemetría] Error de consumo: {e}")


    def _consume_events(self) -> None:
        """
        Eventos de alto nivel (ev.eventos). Ejemplos:
          BOOT_OK;cp42;ParkingA
          AUTH_OK;driver17;cp42
          AUTH_KO;driverX;cp99;NO_SUCH_CP
          CP_DOWN;cp42
        Mostramos los relevantes para este driver (AUTH_OK/KO del propio driver), y
        también algunos de interés general (p. ej., CP_DOWN) como “contexto” del sistema.
        """
        """
        Nota: Añadida tag CP_REJECT, el CP sigue activo pero ha rechazado la recarga a posteriori
        Se comporta igual que CP_DOWN pero especificando el motivo
        Esto solo puede suceder cuando ocurren a la vez:
        - Se asigna un CP desde la central
        - El CP empieza una recarga desde el engine
        """
        try:
            for msg in self.events_consumer:
                if self._stop.is_set():
                    break
                payload = msg.value  # str
                parts = payload.split(";")
                if not parts:
                    continue
                tag = parts[0]
                # Relevantes para este driver
                if tag in ("AUTH_OK", "AUTH_KO") and len(parts) >= 3:
                    drv = parts[1]
                    if drv == self.client_id:
                        logging.info(f"[Kafka][Evento] {payload}")
                # Algunos de interés general (podrías filtrarlos si no quieres ruido)
                elif tag in ("CP_DOWN", "CP_REJECT"):
                    logging.info(f"[Kafka][Evento] {payload}")
                    # Posibles formatos:
                    #  CP_DOWN;CPxx
                    #  CP_REJECT;driverX
                    #  CP_REJECT;driverX;CPxx;motivo
                    target1 = parts[1] if len(parts) >= 2 else ""
                    target2 = parts[2] if len(parts) >= 3 else ""
                    affects_by_driver = (target1 == self.client_id) or (target2 == self.client_id)
                    affects_by_cp = (self.current_cp is not None) and (target1 == self.current_cp or target2 == self.current_cp)

                    if affects_by_driver or affects_by_cp:
                        logging.warning(f"[Kafka][Evento] {tag} me afecta; abortaré la espera de STOP")
                        self._abort_charge.set()  # hace salir a _listen_during_charge si estaba dentro
                        # Limpia estado para que el fichero pueda avanzar ya
                        with self._state_lock:
                            self.session_active = False
                            self.current_cp = None
                            self._waiting_auth = False
                            self._ignore_telemetry_until = time.time() + 2.0  # evita reenganche por telemetría tardía


                elif tag in ("BOOT_OK", "ERROR"):
                    logging.info(f"[Kafka][Evento] {payload}")
        except Exception as e:
            logging.error(f"[Kafka][Eventos] Error de consumo: {e}")

    def _consume_status(self) -> None:
        """
        Consume ev.status y mantiene el enlace TCP en línea:
        - DOWN o timeout -> cerramos socket (drop)
        - UP/HEARTBEAT si estaba down -> reconectamos socket
        """
        try:
            for msg in self.status_consumer:
                if self._stop.is_set():
                    break
                payload = msg.value
                tag = payload.split(";", 1)[0].strip()
                now = time.time()

                if tag == "CENTRAL_HEARTBEAT":
                    self._last_hb = now
                    if not self._central_up:
                        self._central_up = True
                        print("[Driver] Central reconectada.")

                        # Si el TCP estaba abajo, intenta reconectar ahora
                        self._ensure_tcp()
                elif tag == "CENTRAL_UP":
                    self._last_hb = now
                    if not self._central_up:
                        self._central_up = True
                        print("[Driver] Central reconectada.")

                    self._connect_tcp()
                    req = build_message(Operation.AUTH_REQUEST, [self.client_id, ""])
                    try:
                        self.sock.sendall(req)
                    except Exception as e:
                        print(f"[Driver] No se pudo autenticar de nuevo con la central: {e}")
                elif tag == "CENTRAL_DOWN":
                    if self._central_up:
                        print("[Driver] Central fuera de servicio.")
                    self._central_up = False
                    # corta el socket: obligamos a reconectar al volver a estar UP
                    self._drop_tcp()
        except Exception as e:
            if not self._stop.is_set():
                logging.error(f"[Kafka][Status] Error de consumo: {e}")


    def _status_watchdog(self, timeout: int = 12):
        while not self._stop.is_set():
            now = time.time()
            if self._central_up and (now - self._last_hb) > timeout:
                self._central_up = False
                print("[Driver] Central fuera de servicio.")
                self._drop_tcp()  # fuerza reconexión TCP cuando vuelvan heartbeats
            time.sleep(1)



    # ------------------------------------------------------------------------------------
    # Interacción con la CENTRAL por sockets
    # ------------------------------------------------------------------------------------
    def request_charge(self, cp_id: str) -> None:
        """Solicita a la CENTRAL un suministro en el CP dado y espera AUTH_RESPONSE.
        Mientras llega, ignora mensajes asíncronos (p.ej., STOP_CHARGE rezagados)."""
        # No permitas solapar solicitudes
        if self._waiting_auth or self.current_cp or self.session_active:
            logging.warning("Ya hay una solicitud en curso o una recarga activa; ignoro petición.")
            return

        # Asegura enlace TCP
        if not self._ensure_tcp():
            print("[Driver] Central fuera de servicio. No se puede solicitar recarga ahora.")
            return

        req = build_message(Operation.AUTH_REQUEST, [self.client_id, cp_id])

        # Intento de envío (con un reintento de reconexión)
        def _send_req() -> bool:
            try:
                self.sock.sendall(req)
                logging.info(f"Solicitado suministro en CP {cp_id}")
                return True
            except OSError as e:
                logging.warning(f"Fallo de socket en AUTH_REQUEST (primer intento): {e}")
                self._drop_tcp()
                if not self._connect_tcp():
                    return False
                try:
                    self.sock.sendall(req)
                    logging.info(f"Solicitado suministro en CP {cp_id} (reintento)")
                    return True
                except OSError as e2:
                    logging.warning(f"Fallo de socket en AUTH_REQUEST (reintento): {e2}")
                    return False

        self._waiting_auth = True
        self.sock.settimeout(1.0)  # sondeo corto
        t_end = time.time() + 8.0  # timeout esperando AUTH_RESPONSE

        try:
            if not _send_req():
                print("[Driver] No se pudo completar la solicitud. Intenta de nuevo.")
                return

            # Leer hasta obtener AUTH_RESPONSE o agotar timeout
            while time.time() < t_end and not self._stop.is_set():
                try:
                    data = self.sock.recv(4096)
                except socket.timeout:
                    continue
                except OSError as e:
                    logging.warning(f"Socket error esperando AUTH_RESPONSE: {e}")
                    return

                if not data:
                    logging.info("Conexión cerrada esperando AUTH_RESPONSE")
                    return

                op, fields = parse_message(data)

                if op == Operation.AUTH_RESPONSE:
                    # AUTH OK → entrar en modo escucha de carga
                    if fields and fields[0] == "OK":
                        logging.info(f"Autorizada recarga en CP {cp_id}")
                        self.current_cp = cp_id
                        self._waiting_auth = False
                        self.sock.settimeout(None)
                        self._listen_during_charge()  # bloquea hasta STOP/abort
                        return
                    # AUTH KO → log y salir
                    logging.warning(f"Recarga no autorizada: {fields}")
                    return

                # Cualquier otro mensaje aquí es asíncrono (p.ej., STOP del CP anterior)
                if op == Operation.STOP_CHARGE:
                    logging.info(f"Ignoro STOP_CHARGE recibido mientras espero AUTH_RESPONSE: {fields}")
                    continue
                elif op == Operation.STATE_UPDATE:
                    logging.debug(f"Ignoro STATE_UPDATE mientras espero AUTH_RESPONSE: {fields}")
                    continue
                else:
                    logging.debug(f"Ignoro {op} mientras espero AUTH_RESPONSE: {fields}")
                    continue

            logging.warning("Timeout esperando AUTH_RESPONSE")
        finally:
            self.sock.settimeout(None)
            self._waiting_auth = False


    def _listen_during_charge(self) -> None:
        """
        Durante la recarga seguimos escuchando mensajes de control por TCP.
        Salimos si:
        - recibimos STOP_CHARGE,
        - detectamos CP_DOWN por Kafka (self._abort_charge),
        
        """
        t0 = time.time()
        # sondeo con timeout corto para poder comprobar bandera y timeout
        self.sock.settimeout(1.0)
        warned = False
        try:
            while True:
                # 1) abortar si Kafka ha dicho CP_DOWN del CP en curso
                if self._abort_charge.is_set():
                    logging.warning("Abortando espera: CP_DOWN detectado por Kafka")
                    break

                try:
                    data = self.sock.recv(4096)
                except socket.timeout:
                    continue  # reintentar, seguimos chequeando bandera/timeout
                except Exception as e:
                    if not warned:
                        logging.warning(f"Socket error durante recarga: {e}")
                        warned = True
                    time.sleep(1)
                    continue

                if not data:
                    if not warned:
                        logging.info("Conexión con Central cerrada durante la recarga")
                        warned = True
                    time.sleep(1)
                    continue

                warned = False

                # actividad recibida: resetea reloj de timeout
                # t0 = time.time()

                op, fields = parse_message(data)
                if op == Operation.STOP_CHARGE:
                    motivo = fields[2] if len(fields) > 2 else "FIN"
                    kwh = fields[3] if len(fields) > 3 else "-"
                    spent = fields[4] if len(fields) > 4 else "-"
                    logging.info(f"Fin de la recarga (STOP_CHARGE recibido, motivo={motivo}, consumo final: {kwh}kwh, {spent}€)")
                    if fields:
                        logging.info(f"Resumen: {fields}")
                    break
                elif op == Operation.STATE_UPDATE:
                    logging.debug(f"[TCP] STATE_UPDATE: {fields}")
                elif op == Operation.ERROR:
                    logging.error(f"Error durante recarga: {fields}")
                    break
                else:
                    logging.debug(f"[TCP] Recibido {op}: {fields}")
        finally:
            # limpieza
            self.sock.settimeout(None)
            self._abort_charge.clear()
            with self._state_lock:
                self.current_cp = None
                self.session_active = False

    def _make_sock(self) -> socket.socket:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Opcional: keepalive para detectar sockets zombis
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            if hasattr(socket, "TCP_KEEPIDLE"):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 15)
            if hasattr(socket, "TCP_KEEPINTVL"):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 5)
            if hasattr(socket, "TCP_KEEPCNT"):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
        except Exception:
            pass
        return s

    def _connect_tcp(self) -> bool:
        try:
            if self.sock:
                try:
                    self.sock.close()
                except Exception:
                    pass
            self.sock = self._make_sock()
            self.sock.connect(self.central_addr)
            self._tcp_up = True
            logging.info(f"Conectado a Central en {self.central_addr[0]}:{self.central_addr[1]}")
            return True
        except OSError as e:
            self._tcp_up = False
            logging.warning(f"No se pudo conectar TCP con la Central: {e}")
            return False

    def _drop_tcp(self) -> None:
        self._tcp_up = False
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass
        # deja preparado un nuevo socket “virgen”
        self.sock = self._make_sock()

    def _ensure_tcp(self) -> bool:
        # Conecta si no está conectado
        return self._tcp_up or self._connect_tcp()


    # ------------------------------------------------------------------------------------
    # Utilidad: ejecutar una batería de solicitudes desde fichero
    # ------------------------------------------------------------------------------------
    def run_from_file(self, cp_file: str) -> None:
        """Lee un fichero de CPs y solicita recargas secuenciales, esperando si hay sesión activa."""
        with open(cp_file, 'r', encoding='utf-8') as f:
            cps = [line.strip() for line in f if line.strip()]

        # Si arrancamos con sesión activa, espera a que termine
        while self.session_active and not self._stop.is_set():
            time.sleep(0.7)

        for cp in cps:
            # No pidas otro CP mientras haya AUTH en curso o una sesión activa
            while (self._waiting_auth or self.current_cp or self.session_active) and not self._stop.is_set():
                time.sleep(0.3)

            if self._stop.is_set():
                break

            self.request_charge(cp)
            # Pequeña pausa defensiva por si la respuesta fue inmediata (KO, etc.)
            time.sleep(4)
    """def run_from_file(self, cp_file: str) -> None:
        #Lee un fichero de CPs y solicita recargas secuenciales con pausas de 4s
        with open(cp_file, 'r', encoding='utf-8') as f:
            cps = [line.strip() for line in f if line.strip()]
        for cp in cps:
            self.request_charge(cp)
            time.sleep(4)"""


# ----------------------------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_Driver – aplicación para conductores (Kafka obligatorio)")
    parser.add_argument("--client-id", required=True, help="Identificador único del cliente")
    parser.add_argument("--central-ip", required=True, help="IP de la Central")
    parser.add_argument("--central-port", type=int, required=True, help="Puerto de la Central")
    parser.add_argument("--kafka-bootstrap", required=True, help="Broker Kafka (host:puerto)")
    parser.add_argument("--requests-file", help="Fichero con una lista de IDs de CPs a recargar")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    driver = DriverApp(args.client_id, (args.central_ip, args.central_port),
                       kafka_bootstrap=args.kafka_bootstrap)
    try:
        driver.connect()
        time.sleep(0.7)

        # 1) Si hay fichero, ejecútalo primero...
        if args.requests_file:
            driver.run_from_file(args.requests_file)
        

        # 2) ...y después entra en el modo interactivo igualmente
        while True:
            cp_id = input("Introduce el ID del CP donde recargar (o 'exit'): ").strip()
            if cp_id.lower() == "exit":
                break
            if cp_id:
                driver.request_charge(cp_id)

    except KeyboardInterrupt:
        print("\nSaliendo por Ctrl+C...")
    finally:
        driver.close()



if __name__ == "__main__":
    main()
