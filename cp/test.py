import argparse

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_CP_E – engine de un punto de recarga")
    parser.add_argument("--cp-id", required=True, help="Identificador único del CP")
    parser.add_argument("--central-ip", required=True, help="IP de la Central")
    parser.add_argument("--central-port", type=int, required=True, help="Puerto de la Central")
    parser.add_argument("--monitor-ip", required=True, help="IP del monitor asociado")
    parser.add_argument("--monitor-port", type=int, required=True, help="Puerto por el que escuchará el monitor")
    parser.add_argument("--kafka-bootstrap", help="Dirección del broker Kafka (host:puerto)")
    return parser.parse_args()

args = parse_args()
