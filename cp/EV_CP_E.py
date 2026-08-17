"""
EV_CP_E
=======

Motor (Engine) de un punto de recarga. Este módulo implementa la lógica
principal del CP, permitiendo registrarse en la Central, recibir órdenes de
inicio y fin de suministro y reportar telemetrías periódicas mientras dura
una recarga. También se comunica con su monitor (EV_CP_M) para recibir
indicaciones de estado.

El esqueleto está diseñado para ser extendido. Las funciones marcadas con
`TODO` deben completarse con la lógica propia del estudiante. Para simplificar
las pruebas, se utilizan sockets TCP para la comunicación de control y se
ofrece la posibilidad de emitir eventos mediante Kafka (si se configura con
`--kafka-bootstrap`).
"""

# TODO: salidas de las aplicaciones no van suaves
# TODO: location no se reconoce en engine
# TODO: mejorar resiliencia 
# TODO: 

from __future__ import annotations

import os
import sys
import signal
import uuid
import argparse
import socket
import threading
import time
import logging
from copy import deepcopy
from typing import Optional
from types import SimpleNamespace

from PyQt5 import QtWidgets
from PyQt5.QtCore import QTimer, qInstallMessageHandler
from kafka.metrics import stats

from cp.common import Address, create_consumer
from kafka import KafkaProducer

from common.protocol import Operation, build_message, parse_message

from cp.ui import Engine_UI

logging.basicConfig(level=logging.INFO, format="[CP_E] %(asctime)s - %(levelname)s - %(message)s")
logging.getLogger("kafka").setLevel(logging.ERROR)

em_dash = '—'

class Status(SimpleNamespace):
    supplying: bool
    stopped: bool
    broken: bool
    finishing_charge: bool

class SupplyStatus(SimpleNamespace):
    spent: float
    kwh: float

class Ticket(SimpleNamespace):
    driver_id: Optional[str]
    kwh: Optional[float]
    spent: Optional[float]
    reason: str

    def clear(self):
        self.driver_id = None
        self.kwh = None
        self.spent = None
        self.reason = ""

class ChargingPointEngine:
    """Clase que representa el Engine de un CP.

    Al iniciar el programa se conecta a la Central para registrarse. A
    continuación queda a la espera de órdenes de inicio de suministro o
    actualizaciones de estado provenientes de su monitor. Este motor simula
    consumos enviando un mensaje cada segundo con datos ficticios.
    """

    def __init__(self, kafka_bootstrap: Address, host_address: Address) -> None:
        # Communications info
        self.host_address = host_address
        self.kafka_bootstrap = kafka_bootstrap

        # Monitor session info
        self.id: Optional[str] = None
        self.location: Optional[str] = None
        self.price: Optional[float] = 0
        self.driver_id: Optional[str] = None

        self.ticket = Ticket()
        self.ticket.clear()

        self.status = Status(
            supplying = False,
            stopped = False,
            broken = False,
            finishing_charge = False
        )
        self.supply_status = SupplyStatus(
            spent = 0,
            kwh = 0
        )

        # Concurrency tools
        self.lock: threading.Lock = threading.Lock()
        self.stop_event = threading.Event()
        self.start_supply_event = threading.Event()
        self.stop_supply_event = threading.Event()
        self.disconnect_event = threading.Event()

        # UI
        os.environ["QT_LOGGING_RULES"] = "*.debug=false;*.warning=false"
        self.app = QtWidgets.QApplication([])
        self.panel = self.Panel()
        self.panel.show()

        # Set intial values
        self.set_id(None)
        self.set_location(None)
        self.set_price(None)
        self.set_driver_id(None)
        self.reset_consume()
        self.set_status()

        # Hook UI events
        self.panel.BDisconnect.clicked.connect(self.disconnect)
        self.panel.BStart_charge.clicked.connect(self.start_supply)
        self.panel.BStop_serving_2.clicked.connect(self.stop_supply)
        self.panel.BRepair.clicked.connect(self.repair)
        self.panel.BFail.clicked.connect(self.force_failure)

    def start(self):
        threads = []
        threads.append(threading.Thread(target=self.listen_socket))
        threads.append(threading.Thread(target=self.listen_kafka))
        threads.append(threading.Thread(target=self.serve))

        for t in threads:
            t.start()

        def stop_func(a, b):
            QtWidgets.QApplication.quit()

        # app.exec() blocks the main thread and it won't work in another thread
        # We force the app to check for exceptions every 100ms
        timer = QTimer()
        timer.start(100)  # every 100 ms
        timer.timeout.connect(lambda: None)  # no-op

        # The exception raises just entering the function set in the previous line
        # Even if it were a function with a try catch in the first line, it wouldn't
        # be handled properly. So we have to resort to this method
        signal.signal(signal.SIGINT, stop_func)

        self.app.exec()

        # Restore the default behaviour for handling ctlr c
        signal.signal(signal.SIGINT, signal.SIG_DFL)
        logging.info("Closing program...")
        self.stop_event.set()

        for t in threads:
            t.join()

    ############################################################
    ## UI                                                     ##
    ############################################################
    class Panel(QtWidgets.QMainWindow, Engine_UI):
        def __init__(self):
            super().__init__()
            self.setupUi(self)

    def stop_supply(self):
        if self.compile_status() == "SUMINISTRANDO":
            self.stop_supply_event.set()
            logging.info("Parando el suministro")
        else:
            logging.info("stop_supply button was pressed with no effect")

    def start_supply(self):
        if self.compile_status() == "ACTIVADO" and self.get_ui_driver_id() != '':
            driver_id = self.get_ui_driver_id()
            self.set_driver_id(driver_id)
            self.set_status(supplying=True)
            self.start_supply_event.set()
            logging.info(f"Comenzando suministro a cliente {driver_id}")
        else:
            logging.info("start_supply button was pressed with no effect")

    def force_failure(self):
        if self.get_id() != None:
            self.set_status(broken=True)
            logging.info("Se ha forzado una avería. Esperando reparación...")
        else:
            logging.info("force_failure button was pressed with no effect")

    def repair(self):
        if self.get_id() != None:
            self.set_status(broken=False)
            logging.info("Se ha reparado la avería")
        else:
            logging.info("repair button was pressed with no effect")

    def disconnect(self):
        if self.get_id() != None:
            self.disconnect_event.set()
            logging.info("Desconectando el monitor...")
        else:
            logging.info("disconnect button was pressed with no effect")


    ############################################################
    ## SETTERS / GETTERS                                      ##
    ############################################################

    def compile_status(self) -> str:
        with self.lock:
            if self.id == None: 
                return "DESCONECTADO"
            if self.status.broken:
                return "AVERIADO"
            if self.status.stopped:
                return "PARADO"
            if self.status.supplying:
                return "SUMINISTRANDO"
            return "ACTIVADO"

    def set_id(self, id: str | None):
        with self.lock:
            self.id = id
            self.panel.LTitle.setText(id if id else "Sin conexión")

    def set_location(self, location: str | None):
        with self.lock:
            self.location = location
            self.panel.LLocation.setText(location if location else em_dash)

    def set_price(self, price: float | None):
        with self.lock:
            self.price = round(price or 0, 2)
            self.panel.LPrice.setText(f"{price}€" if price else em_dash)

    def set_driver_id(self, driver_id: str | None):
        with self.lock:
            if driver_id == None:
                self.ticket.driver_id = self.driver_id
            self.driver_id = driver_id
            self.panel.LDriver_ID.setText(driver_id if driver_id else em_dash)

    def reset_consume(self):
        with self.lock:
            self.ticket.spent = self.supply_status.spent
            self.ticket.kwh = self.supply_status.kwh

            self.supply_status.kwh = 0
            self.supply_status.spent = 0
            self.panel.LConsumed.setText(em_dash)

    def consume(self):
        with self.lock:
            if not self.price:
                return

            self.supply_status.kwh += 0.5
            self.supply_status.spent += self.price / 2
            self.supply_status.spent = round(self.supply_status.spent, 2)
            self.panel.LConsumed.setText(
                f"{self.supply_status.kwh}kwh - {self.supply_status.spent}€"
            )

    def set_disconnected_state(self):
        self.set_id(None)
        self.set_price(None)
        self.set_location(None)
        self.set_driver_id(None)
        self.set_status(None, None, None, None)

    def set_status(self, supplying: Optional[bool] = None, stopped: Optional[bool] = None, broken: Optional[bool] = None, finishing_charge: Optional[bool] = None):
        with self.lock:
            if supplying != None:
                self.status.supplying = supplying
            if stopped != None:
                self.status.stopped = stopped
            if broken != None:
                self.status.broken = broken
            if finishing_charge != None:
                self.status.finishing_charge = finishing_charge

        status = self.compile_status()
        with self.lock:
            self.panel.LStatus.setText(status)
            if status == "ACTIVADO" or status == "SUMINISTRANDO": 
                self.panel.LStatus.setProperty("class", "green")
            else:
                self.panel.LStatus.setProperty("class", "red")

            style = self.panel.LStatus.style()
            assert(style != None)
            style.polish(self.panel.LStatus)

    def get_ui_driver_id(self):
        return self.panel.lineEdit.text()

    def get_id(self):
        with self.lock:
            return self.id

    def get_location(self):
        with self.lock:
            return self.location

    def get_price(self):
        with self.lock:
            return self.price

    def get_driver_id(self):
        with self.lock:
            return self.driver_id

    def get_status(self):
        with self.lock:
            return self.status

    def get_supply_status(self):
        with self.lock:
            return self.supply_status


    ############################################################
    ## SOCKET THREAD                                          ##
    ############################################################
    def listen_socket(self) -> None:
        """Hilo principal que escucha comandos y del Monitor."""
        
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        try:
            s.bind(self.host_address.get_tuple())
            s.listen(64)
        except OSError as e:
            logging.error(f"No se pudo abrir el puerto {self.host_address.get_full()}: {e}")
            return

        try:
            s.settimeout(1)
            timeout = False
            while not self.stop_event.is_set():
                if not timeout:
                    logging.info(f"Engine escuchando en {self.host_address.get_full()}")
                else:
                    timeout = False

                try:
                    client_socket, addr = s.accept()
                except socket.timeout:
                    timeout = True
                    continue
                except OSError as e:
                    logging.warning(f"Error en accept(): {e}")
                    continue

                logging.info(f"Monitor conectado desde {addr}")

                # Handshake
                try:
                    client_socket.settimeout(0.5)
                    data = client_socket.recv(1024)

                    if not data:
                        logging.warning("Conexión cerrada por el Monitor")
                        continue

                    op, fields = parse_message(data)
                    if op != Operation.HANDSHAKE:
                        logging.warning(f"Respuesta inesperada: {op}, {fields}")
                        client_socket.sendall(build_message(Operation.NACK, []))
                        continue

                    client_socket.sendall(build_message(Operation.ACK, []))

                    self.set_id(fields[0])
                    self.set_location(fields[1])
                    self.set_price(float(fields[2]))
                    self.set_status()
                except Exception as e:
                    logging.warning(f"El handshake con el monitor ha fallado: {e}")
                    continue

                logging.info(f"CP asignado: {self.id} ({self.location})")

                client_socket.settimeout(1.5)
                self.handle_monitor(client_socket)
                client_socket.close()

        except KeyboardInterrupt:
            logging.info("Apagando engine...")
        finally:
            s.close()

    def handle_monitor(self, client_socket: socket.SocketType) -> None:
        """Gestiona mensajes provenientes del Monitor (heartbeats o KO)."""
        while not self.disconnect_event.is_set():
            try:
                data = client_socket.recv(1024)
                if not data:
                    logging.info("El monitor ha terminado la comunicación")
                    break

                op, _ = parse_message(data)
                if op == Operation.HEARTBEAT:
                    payload = [self.compile_status()]
                    with self.lock:
                        payload.append(str(self.ticket.kwh or self.supply_status.kwh)) # 1
                        payload.append(str(self.ticket.spent or self.supply_status.spent)) # 2
                        if self.status.finishing_charge:
                            payload.append(self.ticket.driver_id or "") # 3
                        else:
                            payload.append(self.driver_id or "") # 3
                        payload.append(str(self.status.finishing_charge)) # 4
                        payload.append(self.ticket.reason) # 5

                        # For the final ticket
                        self.ticket.clear()

                        self.status.finishing_charge = False # Ensure that finishing charge is only sent once

                    logging.info(f"Enviando status: {payload}")
                    response = build_message(Operation.STATE_UPDATE, payload)
                    client_socket.sendall(response)
                else:
                    logging.info(f"Mensaje inesperado del monitor: {op}")
            except socket.timeout:
                logging.error(f"Se ha agotado el tiempo de espera. Cerrando conexión con monitor...")
            except Exception as e:
                logging.error(f"Error en comunicación con monitor: {e}")

        if self.disconnect_event.is_set():
            req = build_message(Operation.TERMINATE, [])
            client_socket.sendall(req)
            self.disconnect_event.clear()
        self.stop_supply_event.set()
        self.set_disconnected_state()

    ############################################################
    ## KAFKA THREAD                                           ##
    ############################################################
    def listen_kafka(self) -> None: 
        id = uuid.uuid4()
        consumer = create_consumer(self.kafka_bootstrap.get_full(), 'ev.eventos', f'engine-{id}')

        for _msg in consumer:
            msg = _msg.value.split(";")

            match(msg[0]):
                case "START_CHARGE":
                    if self.get_id() != msg[2]:
                        continue
                    if not self.get_status().supplying:
                        self.set_driver_id(msg[1])
                        self.set_status(supplying=True)
                        self.start_supply_event.set()

                case "ADMIN_RESUME_ALL":
                    self.set_status(stopped=False)

                case "ADMIN_STOP_ALL":
                    self.set_status(stopped=True)

                case "ADMIN_RESUME":
                    if self.get_id() != msg[1]:
                        continue
                    self.set_status(stopped=False)

                case "ADMIN_STOP":
                    if self.get_id() != msg[1]:
                        continue
                    self.set_status(stopped=True)

    ############################################################
    ## SUPPLY THREAD                                          ##
    ############################################################

    def serve(self):
        while not self.stop_event.is_set():
            self.start_supply_event.wait()
            self.start_supply_event.clear()

            next_tick = time.time() + 1
            while not self.stop_supply_event.is_set():
                if not self.get_status().broken and not self.get_status().stopped:
                    self.consume()
                else:
                    self.set_status(supplying=False)
                    break

                sleep_time = next_tick - time.time()
                if sleep_time > 0:
                    time.sleep(sleep_time)

                next_tick += 1

            with self.lock:
                if self.status.broken:
                    self.ticket.reason = "CP_FAIL"
                elif self.status.stopped:
                    self.ticket.reason = "CP_STOPPED"
                else:
                    self.ticket.reason = "FIN_OK"

            logging.info("El suministro se ha parado correctamente")
            self.reset_consume()
            self.set_driver_id(None)
            self.set_status(supplying=False, finishing_charge=True)
            self.stop_supply_event.clear()

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_CP_E – engine de un punto de recarga")
    parser.add_argument("--kafka-bootstrap", required=True, help="Dirección del broker Kafka (host:puerto)")
    parser.add_argument("--host-address", required=True, help="Interfaz de escucha (host:puerto)")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    engine = ChargingPointEngine(
        Address.parse(args.kafka_bootstrap),
        Address.parse(args.host_address)
    )
    engine.start()


if __name__ == "__main__":
    main()
