# common/security.py
from cryptography.fernet import Fernet
import logging

class AESCipher:
    def __init__(self, key: str):
        """
        key: Debe ser una cadena base64 url-safe de 32 bytes (lo que devuelve Fernet.generate_key())
        """
        if isinstance(key, str):
            key = key.encode()
        self.cipher = Fernet(key)

    def encrypt(self, message: bytes) -> bytes:
        try:
            return self.cipher.encrypt(message)
        except Exception as e:
            logging.error(f"Error cifrando: {e}")
            return message # Fallback (o raise exception)

    def decrypt(self, token: bytes) -> bytes:
        try:
            return self.cipher.decrypt(token)
        except Exception as e:
            logging.error(f"Error descifrando: {e}")
            raise ValueError("Fallo de desencriptación")