import json, os, socket, time
import pika
import psycopg

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "medroute")
SENHA = os.getenv("RABBITMQ_PASS", "medroute123")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_URL = f"host={DB_HOST} dbname=medroute user=medroute password=medroute123 connect_timeout=3"

FILA_ENTRADA = "entrada"
FILA_FALHAS = "falhas"
FILA_ALERTAS = "alertas"
FILA_HEARTBEATS = "heartbeats"
MAX_TENTATIVAS = 5
ESPERA_BASE_MS = 1000
INTERVALO_HEARTBEAT_S = 2
ATRASO_MS = int(os.getenv("ATRASO_MS", "0"))
WORKER_ID = socket.gethostname()
MINHA_FILA = f"worker.{WORKER_ID}"

CRIAR_TABELA = """
    CREATE TABLE IF NOT EXISTS leituras (
        id_leitura UUID PRIMARY KEY,
        veiculo TEXT NOT NULL,
        lote TEXT NOT NULL,
        temperatura REAL NOT NULL,
        lat DOUBLE PRECISION,
        lon DOUBLE PRECISION,
        medido_em TIMESTAMPTZ NOT NULL,
        status TEXT NOT NULL,
        processado_por TEXT,
        gravado_em TIMESTAMPTZ DEFAULT now()
    )
"""

INSERIR = """
    INSERT INTO leituras
    (id_leitura, veiculo, lote, temperatura, lat, lon, medido_em, status, processado_por)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (id_leitura) DO NOTHING
"""

banco = None
processadas = 0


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


def obter_banco():
    global banco
    if banco is None or banco.closed:
        banco = psycopg.connect(DB_URL, autocommit=True)
        banco.execute(CRIAR_TABELA)
    return banco


def publicar(canal, fila, corpo, headers=None):
    canal.basic_publish(
        exchange="",
        routing_key=fila,
        body=corpo,
        properties=pika.BasicProperties(delivery_mode=2, headers=headers or {}),
    )


def fila_de_espera(canal, espera_ms):
    nome = f"espera.{espera_ms}ms"
    canal.queue_declare(
        queue=nome,
        durable=True,
        arguments={
            "x-message-ttl": espera_ms,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": FILA_ENTRADA,
        },
    )
    return nome


def enviar_para_falhas(canal, corpo, tentativa, motivo):
    print(f"Enviando para '{FILA_FALHAS}' após {tentativa} tentativa(s): {motivo}")
    publicar(canal, FILA_FALHAS, corpo, {"tentativa": tentativa, "motivo": motivo, "worker": WORKER_ID})


def agendar_nova_tentativa(canal, corpo, tentativa, motivo):
    if tentativa >= MAX_TENTATIVAS:
        enviar_para_falhas(canal, corpo, tentativa + 1, motivo)
        return
    espera_ms = ESPERA_BASE_MS * 2 ** tentativa
    print(f"Tentativa {tentativa + 1} falhou ({motivo}). Nova tentativa em {espera_ms // 1000}s")
    publicar(canal, fila_de_espera(canal, espera_ms), corpo, {"tentativa": tentativa + 1})


def enviar_heartbeat():
    pendentes = canal.queue_declare(queue=MINHA_FILA, durable=True, passive=True).method.message_count
    corpo = json.dumps({"worker": WORKER_ID, "pendentes": pendentes, "processadas": processadas})
    canal.basic_publish(exchange="", routing_key=FILA_HEARTBEATS, body=corpo)
    conexao.call_later(INTERVALO_HEARTBEAT_S, enviar_heartbeat)


def ao_receber(canal, metodo, propriedades, corpo):
    global banco, processadas
    if ATRASO_MS:
        time.sleep(ATRASO_MS / 1000)
    tentativa = (propriedades.headers or {}).get("tentativa", 0)

    try:
        leitura = json.loads(corpo)
        t = float(leitura["temperatura"])
        status = "OK" if 2 <= t <= 8 else "RISCO"
        dados = (
            leitura["id_leitura"], leitura["veiculo"], leitura["lote"], t,
            leitura["lat"], leitura["lon"], leitura["timestamp"], status, WORKER_ID,
        )
    except (ValueError, KeyError, TypeError) as erro:
        enviar_para_falhas(canal, corpo, tentativa, f"leitura inválida: {erro}")
        canal.basic_ack(delivery_tag=metodo.delivery_tag)
        return

    try:
        obter_banco().execute(INSERIR, dados)
    except (psycopg.OperationalError, psycopg.InterfaceError):
        banco = None
        agendar_nova_tentativa(canal, corpo, tentativa, "banco indisponível")
        canal.basic_ack(delivery_tag=metodo.delivery_tag)
        return

    if status == "RISCO":
        publicar(canal, FILA_ALERTAS, corpo)
    processadas += 1
    extra = f" (tentativa {tentativa + 1})" if tentativa else ""
    print(f"[{status}] {leitura['veiculo']} {leitura['lote']}: {t} °C{extra}")
    canal.basic_ack(delivery_tag=metodo.delivery_tag)


conexao = conectar_rabbitmq()
canal = conexao.channel()
for fila in (FILA_ENTRADA, FILA_FALHAS, FILA_ALERTAS, MINHA_FILA):
    canal.queue_declare(queue=fila, durable=True)
canal.queue_declare(queue=FILA_HEARTBEATS, arguments={"x-message-ttl": 5000})

canal.basic_qos(prefetch_count=1)
canal.basic_consume(queue=MINHA_FILA, on_message_callback=ao_receber)
enviar_heartbeat()
print(f"Worker {WORKER_ID} aguardando leituras na fila {MINHA_FILA}...")
canal.start_consuming()