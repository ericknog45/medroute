import json, os, random, time, uuid
from datetime import datetime, timezone
import pika

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "medroute")
SENHA = os.getenv("RABBITMQ_PASS", "medroute123")
N_VEICULOS = int(os.getenv("N_VEICULOS", "5"))
INTERVALO = float(os.getenv("INTERVALO", "5"))
FILA = "entrada"

def conectar():
    credenciais = pika.PlainCredentials(USER, SENHA)
    parametros = pika.ConnectionParameters(host=HOST, credentials=credenciais)
    espera = 1
    while True:
        try:
            return pika.BlockingConnection(parametros)
        except (pika.exceptions.AMQPConnectionError, OSError):
            print(f"RabbitMQ indisponível, tentando de novo em {espera}s...")
            time.sleep(espera)
            espera = min(espera * 2, 30)

conexao = conectar()
canal = conexao.channel()
canal.queue_declare(queue=FILA, durable=True)

veiculos = [
    {"veiculo": f"CAM-{i:02d}", "lote": f"LOTE-{100 + i}", "temp": 5.0, "lat": -16.68, "lon": -49.25}
    for i in range(1, N_VEICULOS + 1)
]

while True:
    for v in veiculos:
        v["temp"] += (5.0 - v["temp"]) * 0.2 + random.uniform(-0.3, 0.3)
        if random.random() < 0.03:
            v["temp"] += 4

        v["lat"] += random.uniform(-0.001, 0.001)
        v["lon"] += random.uniform(-0.001, 0.001)
        leitura = {
            "id_leitura": str(uuid.uuid4()),
            "veiculo": v["veiculo"],
            "lote": v["lote"],
            "temperatura": round(v["temp"], 2),
            "lat": round(v["lat"], 5),
            "lon": round(v["lon"], 5),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        canal.basic_publish(
            exchange="",
            routing_key=FILA,
            body=json.dumps(leitura),
            properties=pika.BasicProperties(delivery_mode=2),
        )
        print("enviado:", leitura["veiculo"], leitura["temperatura"], "°C")
    time.sleep(INTERVALO)