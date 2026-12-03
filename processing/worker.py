import json, os, socket, time
import pika
import psycopg

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "medroute")
SENHA = os.getenv("RABBITMQ_PASS", "medroute123")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_URL = f"host={DB_HOST} dbname=medroute user=medroute password=medroute123"
FILA = "entrada"
WORKER_ID = socket.gethostname()

def conectar_rabbitmq():
    credenciais = pika.PlainCredentials(USER, SENHA)
    parametros = pika.ConnectionParameters(host=HOST, credentials=credenciais)
    espera = 1
    while True:
        try:
            return pika.BlockingConnection(parametros)
        except pika.exceptions.AMQPConnectionError:
            print(f"RabbitMQ indisponível, tentando de novo em {espera}s...")
            time.sleep(espera)
            espera = min(espera * 2, 30)

def conectar_banco():
    espera = 1
    while True:
        try:
            banco = psycopg.connect(DB_URL, autocommit=True)
            banco.execute("""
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
            """)
            return banco
        except psycopg.OperationalError:
            print(f"Banco indisponível, tentando de novo em {espera}s...")
            time.sleep(espera)
            espera = min(espera * 2, 30)

banco = conectar_banco()
conexao = conectar_rabbitmq()
canal = conexao.channel()
canal.queue_declare(queue=FILA, durable=True)

def ao_receber(canal, metodo, propriedades, corpo):
    global banco
    leitura = json.loads(corpo)
    t = leitura["temperatura"]
    status = "OK" if 2 <= t <= 8 else "RISCO"
    try:
        banco.execute(
            """INSERT INTO leituras
               (id_leitura, veiculo, lote, temperatura, lat, lon, medido_em, status, processado_por)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (id_leitura) DO NOTHING""",
            (leitura["id_leitura"], leitura["veiculo"], leitura["lote"], t,
             leitura["lat"], leitura["lon"], leitura["timestamp"], status, WORKER_ID),
        )
    except (psycopg.OperationalError, psycopg.InterfaceError):
        print("Falha ao gravar no banco, devolvendo a leitura para a fila")
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)
        time.sleep(2)
        banco = conectar_banco()
        return
    print(f"[{status}] {leitura['veiculo']} {leitura['lote']}: {t} °C")
    canal.basic_ack(delivery_tag=metodo.delivery_tag)

canal.basic_qos(prefetch_count=1)
canal.basic_consume(queue=FILA, on_message_callback=ao_receber)
print("Worker aguardando leituras...")
canal.start_consuming()