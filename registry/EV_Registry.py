# registry/EV_Registry.py
import sqlite3
import uuid
import logging
import argparse  # <--- IMPORTANTE: Añadido para leer argumentos de terminal
from flask import Flask, request, jsonify
from pathlib import Path

# Configuración
app = Flask(__name__)
DB_PATH = Path(__file__).resolve().parents[1] / "baseDatos.db"
logging.basicConfig(level=logging.INFO, format="[Registry] %(asctime)s - %(message)s")

def get_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn

@app.route('/register', methods=['POST'])
def register_cp():
    """
    Recibe: { "id": "CP1", "location": "Alicante", "price": 0.50 }
    Devuelve: { "token": "clave_segura_para_el_socket" }
    """
    data = request.json
    cp_id = data.get('id')
    location = data.get('location')
    price = data.get('price', 0.0)

    if not cp_id or not location:
        return jsonify({"error": "Faltan datos"}), 400

    from cryptography.fernet import Fernet
    token_simetrico = Fernet.generate_key().decode()

    try:
        conn = get_db()
        cursor = conn.cursor()

        cursor.execute("SELECT id FROM cps WHERE id=?", (cp_id,))
        exists = cursor.fetchone()

        if exists:
            cursor.execute("""
                UPDATE cps SET location=?, price=?, status='DESCONECTADO', security_token=?
                WHERE id=?""", (location, price, token_simetrico, cp_id))
        else:
            cursor.execute("""
                INSERT INTO cps (id, location, price, status, security_token)
                VALUES (?, ?, ?, 'DESCONECTADO', ?)""",
                (cp_id, location, price, token_simetrico))

        conn.commit()
        conn.close()

        logging.info(f"CP {cp_id} registrado exitosamente. Token generado.")
        return jsonify({"message": "Registrado", "token": token_simetrico}), 200

    except Exception as e:
        logging.error(f"Error en BD: {e}")
        return jsonify({"error": "Error interno"}), 500

@app.route('/register', methods=['DELETE'])
def unregister_cp():
    """Dar de baja un CP del sistema."""
    data = request.json
    cp_id = data.get('id')

    if not cp_id:
        return jsonify({"error": "Falta ID"}), 400

    try:
        conn = get_db()
        conn.execute("UPDATE cps SET status='DESCONECTADO', security_token=NULL WHERE id=?", (cp_id,))
        conn.commit()
        conn.close()
        logging.info(f"CP {cp_id} dado de baja (Token revocado).")
        return jsonify({"message": "CP dado de baja"}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/register', methods=['GET'])
def list_cps():
    """Devuelve la lista de todos los CPs registrados."""
    try:
        conn = get_db()
        cursor = conn.execute("SELECT id, location, price, status FROM cps")
        rows = cursor.fetchall()
        conn.close()

        cps_list = [dict(row) for row in rows]
        return jsonify(cps_list), 200
    except Exception as e:
        logging.error(f"Error listando CPs: {e}")
        return jsonify({"error": "Error interno"}), 500

# [NUEVO] Endpoint para uso interno de la Central
@app.route('/internal/get-token', methods=['GET'])
def get_token_for_central():
    """
    Permite a la Central recuperar el token de seguridad de un CP.
    Uso: GET /internal/get-token?id=CP01
    """
    cp_id = request.args.get('id')
    if not cp_id:
        return jsonify({"error": "Falta ID"}), 400

    try:
        conn = get_db()
        # Aquí SÍ devolvemos el token porque quien pregunta es la Central (confianza)
        row = conn.execute("SELECT security_token FROM cps WHERE id=?", (cp_id,)).fetchone()
        conn.close()

        if row and row['security_token']:
            return jsonify({"token": row['security_token']}), 200
        else:
            return jsonify({"error": "CP no encontrado o sin token"}), 404
    except Exception as e:
        logging.error(f"Error interno recuperando token: {e}")
        return jsonify({"error": "Error de BD"}), 500

def parse_args():
    """Parsea los argumentos de la línea de comandos."""
    parser = argparse.ArgumentParser(description="Servidor de Registro EV (API REST)")
    # Argumento HOST: Por defecto 0.0.0.0, pero puedes pasar tu IP
    parser.add_argument("--host", default="0.0.0.0", help="IP donde escuchar (ej: 192.168.1.50)")
    # Argumento PORT: Por defecto 5001
    parser.add_argument("--port", type=int, default=5001, help="Puerto de escucha (default: 5001)")
    return parser.parse_args()



if __name__ == '__main__':
    args = parse_args()

    print(f"Iniciando EV_Registry en https://{args.host}:{args.port} ...")

    # Usamos los argumentos pasados por terminal
    app.run(host=args.host, port=args.port, ssl_context=('server.crt', 'server.key'))
