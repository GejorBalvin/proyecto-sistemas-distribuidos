"""
EV_CP_M
=======
Monitor de un punto de recarga.
"""

from __future__ import annotations

import argparse
import socket
import os
import sys
import threading
import time
import logging
import requests
import urllib3
from typing import Any, Callable, Tuple

# Importamos la seguridad y el protocolo actualizado
from common.security import AESCipher
from cp.common import Address, connect_to, reconnect
from common.protocol import Operation, build_message, parse_message

logging.basicConfig(level=logging.INFO, format="[CP_M] %(asctime)s - %(levelname)s - %(message)s")
logging.getLogger("kafka").setLevel(logging.ERROR)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Shared memory section
clock_event = threading.Event()
stop_event = threading.Event()

class ChargingPointMonitor:
    """Clase que representa el Monitor de un CP."""

    def __init__(self, id: str, location:str, engine_addr: Address, central_addr: Address, registry_url: str, price: float = 0.0) -> None:
        self.id = id
        self.engine_addr = engine_addr
        self.central_addr = central_addr
        self.registry_url = registry_url
        self.central_socket: socket.SocketType | None = None
        self.engine_socket: socket.SocketType | None = None
        self.location: str = location
        self.price: float = price
        self.warned = True
        
        # Variables de seguridad
        self.security_token = None
        self.cipher = None

    def use_socket(self, s: socket.SocketType, func: Callable[[socket.SocketType], Any]) -> Tuple[Any, bool]:
        assert(s != None)
        assert(s is self.central_socket or s is self.engine_socket)

        try:
            result = func(s)
            return result, True
        except Exception as e:
            name = "Central" if s is self.central_socket else "Engine"
            logging.warning(f"Problema detectado en el socket {name}: {e}")
            self.reconnect(s)
            return None, False

    def reconnect(self, s: socket.SocketType):
        assert(s != None)
        assert(s is self.central_socket or s is self.engine_socket)

        is_engine: bool = s is self.engine_socket
        name = "Engine" if is_engine else "Central"
        
        # Si reconectamos con Central, usamos auth
        recover_func = self.connect_to_engine if is_engine else self.auth

        if is_engine and self.central_socket is not None:
            try:
                req = build_message(Operation.ERROR, [self.id, "ENGINE_DOWN"], cipher=self.cipher)
                self.central_socket.sendall(req)
            except Exception:
                pass
        
        # Si se cae la Central, al reintentar, volvemos a pedir credenciales por si acaso
        if not is_engine:
            logging.info("Conexión perdida. Re-validando credenciales con Registry...")
            self.register_in_registry()

        reconnect(name, recover_func)
        
        if is_engine and self.central_socket is not None:
            try:
                req = build_message(Operation.RECONNECT, [self.id, "ACTIVADO"], cipher=self.cipher)
                self.central_socket.sendall(req)
            except Exception:
                pass

    def register_in_registry(self) -> bool:
        """Se conecta al Registry vía HTTPS para obtener credenciales."""
        logging.info(f"Conectando al Registry en {self.registry_url}...")
        payload = {
            "id": self.id,
            "location": self.location,
            "price": self.price
        }
        try:
            response = requests.post(f"{self.registry_url}/register", json=payload, verify=False, timeout=5)
            
            if response.status_code == 200:
                data = response.json()
                self.security_token = data.get('token')
                if self.security_token:
                    self.cipher = AESCipher(self.security_token)
                    logging.info("Registro exitoso. Token de seguridad obtenido y cifrado activado.")
                    return True
                else:
                    logging.error("Registro incompleto: No se recibió token.")
                    return False
            else:
                logging.error(f"Fallo en registro. Código: {response.status_code}, Resp: {response.text}")
                return False
        except Exception as e:
            logging.error(f"Excepción conectando al Registry: {e}")
            return False

    def auth(self) -> bool: 
        # Permitimos intentar conectar sin token para demostrar que la Central rechaza
        if not self.security_token:
            logging.warning("Intentando conectar sin credenciales locales (Esperando rechazo de Central)...")

        self.central_socket = connect_to(self.central_addr, 'central', timeout=0.5)
        if not self.central_socket: 
            return False

        # Enviamos BOOT en claro
        req = build_message(Operation.BOOT, [self.id, self.location, f"{self.price}"], cipher=None)
        self.central_socket.sendall(req)
        logging.info("Enviado BOOT a Central ... esperando ACK")

        try:
            data = self.central_socket.recv(4096)
        except OSError:
            data = None

        if not data:
            logging.warning("Conexión cerrada por la Central al esperar AUTH_RESPONSE")
            self.central_socket.close()
            return False

        # Intentamos descifrar la respuesta
        try:
            op, fields = parse_message(data, cipher=self.cipher)
        except Exception:
            # Si falla (o no tenemos clave), pasamos al Intento 2
            try:
                # Intento 2: Leer como texto plano
                op, fields = parse_message(data, cipher=None)
            except ValueError:
                logging.error("Error Crítico: La Central me ha respondido con un mensaje CIFRADO.")
                logging.error("Motivo: La Central recuerda mi Token de una sesión anterior, pero yo lo he olvidado al reiniciar.")
                logging.error("-> SOLUCIÓN: Selecciona la Opción 1 (Registrarse) para recuperar el Token del Registry.")
                self.central_socket.close()
                return False

        if op == Operation.ACK:
            logging.info("Autenticación con central exitosa. Canal Socket seguro establecido.")
            if len(fields) >= 3:
                self.location, self.price = fields[1], float(fields[2])
            return True

        elif op == Operation.NACK:
            logging.warning('Autenticación con central denegada')
        else: 
            logging.warning(f'Respuesta inesperada recibida: {op}, {fields}')

        self.central_socket.close()
        return False

    def connect_to_engine(self): 
        self.engine_socket = connect_to(self.engine_addr, 'Engine', 0.5)
        if not self.engine_socket: return False

        logging.info('Conectando con engine...')
        req = build_message(Operation.HANDSHAKE, [self.id, self.location, str(self.price)])
        self.engine_socket.sendall(req)

        try:
            data = self.engine_socket.recv(1024)
        except socket.timeout:
            return False

        if not data or parse_message(data)[0] != Operation.ACK:
            logging.warning('El handshake con Engine ha fallado')
            return False

        logging.info('Handshake con Engine completado')        
        self.warned = False
        return True

    def check_status(self):
        assert(self.engine_socket != None)
        assert(self.central_socket != None)

        while True:
            clock_event.wait()
            clock_event.clear()

            if stop_event.is_set(): return

            hb = build_message(Operation.HEARTBEAT, [])
            _, ok = self.use_socket(self.engine_socket, lambda s: s.sendall(hb))
            if not ok: continue
            
            data, ok = self.use_socket(self.engine_socket, lambda s: s.recv(1024))
            if not ok: continue

            if not data:
                logging.warning('Connection closed by engine')
                self.reconnect(self.engine_socket)
                continue

            op, fields = parse_message(data) 

            if op != Operation.STATE_UPDATE and op != Operation.TERMINATE:
                logging.warning(f'Mensaje inesperado: {op}')
            elif op == Operation.TERMINATE:
                stop_event.set()
                logging.info("Terminando...")
                return
            else:
                status = fields[0]
                kwh = fields[1]
                spent = fields[2]
                driver = fields[3]
                finishing_charge = fields[4] == "True"
                reason = fields[5]
                
                fields_central = [self.id, kwh, spent, driver]
                op_central = Operation.STOP_CHARGE if finishing_charge else Operation.STATE_UPDATE
                if finishing_charge: fields_central.append(reason)
                else: fields_central.append(status)

                # Enviamos a Central CIFRADO
                msg = build_message(op_central, fields_central, cipher=self.cipher)
                self.use_socket(self.central_socket, lambda s: s.sendall(msg))

    def close_sockets(self):
        if self.central_socket: self.central_socket.close()
        if self.engine_socket: self.engine_socket.close()
    
    def unregister_from_system(self):
        """Solicita la BAJA definitiva al Registry (DELETE)."""
        logging.info(f"Solicitando BAJA definitiva al Registry en {self.registry_url}...")
        payload = {"id": self.id}
        try:
            resp = requests.delete(f"{self.registry_url}/register", json=payload, verify=False, timeout=5)
            if resp.status_code == 200:
                logging.info(" BAJA COMPLETADA: El CP ha sido eliminado del registro.")
                # Limpiamos credenciales locales
                self.security_token = None
                self.cipher = None
                return True
            else:
                logging.error(f"Fallo al dar de baja: {resp.text}")
                return False
        except Exception as e:
            logging.error(f"Error conectando para dar de baja: {e}")
            return False

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_CP_M")
    parser.add_argument("--id", required=True, help="ID CP")
    parser.add_argument("--location", required=True, help="Ubicación")
    parser.add_argument("--price", required=True, type=float, help="Precio")
    parser.add_argument("--engine-address", required=True, help="IP:Puerto Engine")
    parser.add_argument("--central-address", required=True, help="IP:Puerto Central")
    parser.add_argument("--registry-url", required=False, default="https://localhost:5001", help="URL Registry")
    return parser.parse_args()

def clock() -> None: 
    next_tick = time.time() + 1
    while True:
        sleep_time = next_tick - time.time()
        if sleep_time > 0: time.sleep(sleep_time)
        clock_event.set()
        next_tick += 1

def main() -> None:
    args = parse_args()

    monitor = ChargingPointMonitor(
        args.id, args.location,
        Address.parse(args.engine_address), Address.parse(args.central_address),
        registry_url=args.registry_url, price=args.price
    )

    # --- MENÚ INTERACTIVO DE ARRANQUE ---
    while True:
        print("\n=== MENÚ DE GESTIÓN CP ===")
        print(f"ID: {monitor.id} | Location: {monitor.location}")
        print("1. Registrarse en EV_Registry (Obtener Credenciales)")
        print("2. Iniciar conexión con EV_Central (Requiere paso 1)")
        print("3. Dar de baja en EV_Registry (Borrar Credenciales)") # NUEVA OPCIÓN
        print("4. Salir")
        
        try:
            opcion = input("Selecciona una opción: ").strip()
        except KeyboardInterrupt:
            sys.exit(0)

        if opcion == "1":
            monitor.register_in_registry()
        
        elif opcion == "2":
            if monitor.auth():
                print("Conexión con Central establecida. Iniciando sistema...")
                break 
            else:
                print("Intento de conexión fallido.")
        
        elif opcion == "3":
            # Llamamos a la baja y limpiamos credenciales
            monitor.unregister_from_system()
            
        elif opcion == "4":
            print("Saliendo.")
            sys.exit(0)
        else:
            print("Opción no válida.")

    # --- INICIO DEL FUNCIONAMIENTO NORMAL ---
    if not monitor.connect_to_engine():
        monitor.close_sockets()
        sys.exit(1)

    t_clock = threading.Thread(target=clock, daemon=True)
    t_status = threading.Thread(target=lambda: monitor.check_status(), daemon=True)
    t_clock.start()
    t_status.start()

    try:
        while not stop_event.is_set():
            time.sleep(0.5)
    except KeyboardInterrupt: 
        stop_event.set()
        logging.info('Interrumpido por el usuario')
    finally:
        monitor.close_sockets()
        # YA NO PREGUNTA NADA AQUÍ
        logging.info('Terminando...')
        os._exit(0)

if __name__ == "__main__":
    main()