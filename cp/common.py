import logging
import socket
import time
from typing import Any, Callable, Tuple, Self

from kafka import KafkaConsumer, KafkaProducer
from kafka.protocol.admin import Boolean

class Address: 
    def __init__(self, ip: str, port: int): 
        self.ip = ip
        self.port = port

    def get_full(self): 
        return f"{self.ip}:{self.port}"

    def get_tuple(self) -> Tuple[str, int]:
        return (self.ip, self.port)

    @classmethod
    def parse(cls, _address: str) -> Self:
        address = _address.split(":")
        return cls(address[0], int(address[1]))


def connect_to(address: Address, name: str, timeout: float | None = None) -> socket.SocketType | None:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if timeout:
        s.settimeout(timeout)

    try:
        logging.info(f"Conectando con {name} en {address.get_full()}")
        s.connect(address.get_tuple())
    except Exception as e: 
        logging.error(f"No se pudo conectar con {name}: {e}")
        return None

    return s

def reconnect(name: str, func: Callable[[], bool]):
    tries = 0
    seconds = 1
    while True:
        if tries == 10:
            seconds = 3

        logging.info(f"Trying to reconnect with {name}...")
        if func():
            break
        logging.info(f"Reconnect failed, trying again in {seconds}s")
        tries += 1
        time.sleep(seconds)

def create_consumer(kafka_address: str, topic: str, name: str):
    return KafkaConsumer(
        topic, 
        bootstrap_servers=kafka_address,
        enable_auto_commit=True,
        auto_offset_reset="latest",
        group_id=name,
        value_deserializer=lambda b: b.decode("utf-8")
    )

def create_producer(self, kafka_address: Address) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=kafka_address.get_full(),
        acks='all',
        linger_ms=5,
        retries=3,
        value_serializer=lambda v: v if isinstance(v, (bytes, bytearray)) else str(v).encode("utf-8"),
    )


