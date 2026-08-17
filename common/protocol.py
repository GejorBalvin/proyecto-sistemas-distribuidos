"""
common.protocol
================

Módulo con utilidades compartidas para el sistema EVCharging. Aquí se definen
constantes de protocolo y funciones de ayuda para empaquetar y desempaquetar
mensajes intercambiados mediante sockets.

[RELEASE 2] Actualización: Soporte para cifrado AES transparente.
"""

from __future__ import annotations
import enum
import functools
from typing import List, Tuple, Optional, Any

# Intentamos importar AESCipher para el tipado. 
# Si no existe aún el archivo, usamos Any para no romper la ejecución en pruebas parciales.
try:
    from common.security import AESCipher
except ImportError:
    AESCipher = Any

# Caracteres de control para enmarcar mensajes
STX = b"\x02"
ETX = b"\x03"

# Delimitador de campos dentro del cuerpo del mensaje
DELIMITER = b"#"
DELIM_STR = DELIMITER.decode("utf-8")

class Operation(str, enum.Enum):
    """Enumerado con códigos de operación de alto nivel."""

    BOOT = "BOOT"
    HEARTBEAT = "HEARTBEAT"
    AUTH_REQUEST = "AUTH_REQUEST"
    AUTH_RESPONSE = "AUTH_RESPONSE"
    START_CHARGE = "START_CHARGE"
    STOP_CHARGE = "STOP_CHARGE"
    STATE_UPDATE = "STATE_UPDATE"
    ERROR = "ERROR"
    ACK = "ACK"
    NACK = "NACK"
    STOP_CP   = "STOP_CP"    
    RESUME_CP = "RESUME_CP"  

    HANDSHAKE = "HANDSHAKE" 
    RECONNECT = "RECONNECT"
    TERMINATE = "TERMINATE"


def lrc(data: bytes) -> int:
    """Calcula el LRC (Longitudinal Redundancy Check) mediante XOR."""
    return functools.reduce(lambda x, y: x ^ y, data, 0)


def build_message(op: Operation, fields: List[str], cipher: Optional[AESCipher] = None) -> bytes:
    """
    Construye <STX><payload><ETX><LRC>.
    
    Si 'cipher' no es None, el <payload> se cifra antes de empaquetar.
    El formato final será: STX + Encrypted(OP#ARG1#ARG2) + ETX + LRC
    """
    # 1. Construir el payload en texto claro
    if fields:
        payload_str = op.value + DELIM_STR + DELIM_STR.join(fields)
    else:
        payload_str = op.value

    payload_bytes = payload_str.encode("utf-8")

    # 2. [NUEVO] Si hay cifrador, encriptamos el payload
    if cipher:
        try:
            payload_bytes = cipher.encrypt(payload_bytes)
        except Exception as e:
            # En caso de error de cifrado, es mejor fallar visiblemente o loguear
            print(f"Error crítico cifrando mensaje: {e}")
            raise e

    # 3. Calcular checksum sobre los bytes finales (cifrados o no)
    checksum = lrc(payload_bytes)
    
    # 4. Empaquetar
    return STX + payload_bytes + ETX + bytes([checksum])


def parse_message(data: bytes, cipher: Optional[AESCipher] = None) -> Tuple[Operation, List[str]]:
    """Extrae la operación y los campos de un mensaje recibido.
    
    Si 'cipher' no es None, intenta descifrar el payload extraído.
    """
    if not (data.startswith(STX) and ETX in data):
        raise ValueError("Mensaje mal formado: faltan STX o ETX")

    # Separamos las partes: STX | payload | ETX | checksum
    etx_index = data.find(ETX)
    payload = data[len(STX):etx_index]
    received_checksum = data[etx_index + len(ETX)]

    # 1. Verificamos la integridad (LRC)
    # Esto se hace sobre lo recibido (sea cifrado o texto plano)
    if lrc(payload) != received_checksum:
        raise ValueError("Checksum incorrecto")

    # 2. [NUEVO] Si hay cifrador, desencriptamos el payload
    if cipher:
        try:
            payload = cipher.decrypt(payload)
        except Exception:
            raise ValueError("Error de desencriptación: clave incorrecta o datos corruptos")

    # 3. Decodificar y separar campos
    try:
        parts = payload.decode("utf-8").split(DELIMITER.decode("utf-8"))
    except UnicodeDecodeError:
        raise ValueError("Error decodificando UTF-8 (¿Mensaje cifrado leído sin cipher?)")

    op_str = parts[0]
    try:
        op = Operation(op_str)
    except ValueError:
        raise ValueError(f"Operación desconocida: {op_str}")
    
    return op, parts[1:]


__all__ = ["STX", "ETX", "DELIMITER", "Operation", "build_message", "parse_message", "lrc"]