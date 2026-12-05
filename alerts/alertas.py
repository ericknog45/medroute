import json, os, time
from datetime import datetime, timezone
import pika

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "medroute")
SENHA = os.getenv("RABBITMQ_PASS", "medroute123")
FILA_ALERTAS = "alertas"
INTERVALO_REPETICAO_S = float(os.getenv("INTERVALO_REPETICAO", "30"))

ultimo_aviso = {}
suprimidos = {}


def conectar_rabbitmq():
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


def gravidade(t):
    if t > 10 or t < 0:
        return "CRITICO"
    return "ATENCAO"


def ao_receber(canal, metodo, propriedades, corpo):
    try:
        leitura = json.loads(corpo)
        lote = leitura["lote"]
        t = float(leitura["temperatura"])
        medido_em = datetime.fromisoformat(leitura["timestamp"])
    except (ValueError, KeyError, TypeError):
        canal.basic_ack(delivery_tag=metodo.delivery_tag)
        return

    agora = time.time()
    atraso = (datetime.now(timezone.utc) - medido_em).total_seconds()

    if agora - ultimo_aviso.get(lote, 0) >= INTERVALO_REPETICAO_S:
        extra = ""
        if suprimidos.get(lote):
            extra = f" | +{suprimidos[lote]} leitura(s) em risco desde o ultimo aviso"
        print(
            f"[ALERTA {gravidade(t)}] {lote} no {leitura['veiculo']}: {t:.1f} °C "
            f"(faixa segura: 2 a 8 °C) | medido ha {atraso:.1f}s "
            f"| posicao {leitura['lat']}, {leitura['lon']}{extra}"
        )
        ultimo_aviso[lote] = agora
        suprimidos[lote] = 0
    else:
        suprimidos[lote] = suprimidos.get(lote, 0) + 1

    canal.basic_ack(delivery_tag=metodo.delivery_tag)


conexao = conectar_rabbitmq()
canal = conexao.channel()
canal.queue_declare(queue=FILA_ALERTAS, durable=True)
canal.basic_qos(prefetch_count=10)
canal.basic_consume(queue=FILA_ALERTAS, on_message_callback=ao_receber)
print("Servico de alertas aguardando leituras em risco...")
canal.start_consuming()