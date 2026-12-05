import json, os, random, time
import pika

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "medroute")
SENHA = os.getenv("RABBITMQ_PASS", "medroute123")

FILA_ENTRADA = "entrada"
FILA_HEARTBEATS = "heartbeats"
TIMEOUT_S = float(os.getenv("TIMEOUT_HEARTBEAT", "6"))
VERIFICAR_A_CADA_S = 2
RESUMO_A_CADA_S = 10

workers = {}
ultimo_aviso = 0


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


def carga(w):
    return workers[w]["pendentes"] + workers[w]["enviados"]


def escolher_worker():
    vivos = [w for w, info in workers.items() if info["vivo"]]
    if not vivos:
        return None
    menor = min(carga(w) for w in vivos)
    return random.choice([w for w in vivos if carga(w) == menor])


def encaminhar(corpo, propriedades, destino):
    canal.basic_publish(
        exchange="",
        routing_key=f"worker.{destino}",
        body=corpo,
        properties=pika.BasicProperties(delivery_mode=2, headers=propriedades.headers),
    )
    workers[destino]["enviados"] += 1
    workers[destino]["total"] += 1


def ao_receber_heartbeat(canal, metodo, propriedades, corpo):
    hb = json.loads(corpo)
    w = hb["worker"]
    if w not in workers:
        print(f"Novo worker registrado: {w}")
        workers[w] = {"total": 0}
    elif not workers[w]["vivo"]:
        print(f"Worker {w} voltou a responder e retornou ao balanceamento")
    workers[w].update(pendentes=hb["pendentes"], enviados=0, visto_em=time.time(), vivo=True)
    canal.basic_ack(delivery_tag=metodo.delivery_tag)


def ao_receber_leitura(canal, metodo, propriedades, corpo):
    global ultimo_aviso
    destino = escolher_worker()
    if destino is None:
        if time.time() - ultimo_aviso > 5:
            print("Nenhum worker disponível, segurando as leituras na fila...")
            ultimo_aviso = time.time()
        time.sleep(0.1)
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)
        return
    encaminhar(corpo, propriedades, destino)
    canal.basic_ack(delivery_tag=metodo.delivery_tag)


def redistribuir(w):
    movidas = 0
    while True:
        metodo, propriedades, corpo = canal.basic_get(queue=f"worker.{w}", auto_ack=False)
        if metodo is None:
            break
        destino = escolher_worker()
        if destino is None:
            canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)
            break
        encaminhar(corpo, propriedades, destino)
        canal.basic_ack(delivery_tag=metodo.delivery_tag)
        movidas += 1
    if movidas:
        print(f"{movidas} leitura(s) presas no worker {w} foram redistribuídas")


def verificar_workers():
    agora = time.time()
    for w, info in workers.items():
        if info["vivo"] and agora - info["visto_em"] > TIMEOUT_S:
            info["vivo"] = False
            print(f"FALHA DETECTADA: worker {w} sem heartbeat há {agora - info['visto_em']:.0f}s, removido do balanceamento")
        if not info["vivo"]:
            redistribuir(w)
    conexao.call_later(VERIFICAR_A_CADA_S, verificar_workers)


def mostrar_resumo():
    vivos = [w for w, info in workers.items() if info["vivo"]]
    if vivos:
        partes = [f"{w}: {workers[w]['total']} enviadas, carga {carga(w)}" for w in vivos]
        print("Distribuição | " + " | ".join(partes))
    conexao.call_later(RESUMO_A_CADA_S, mostrar_resumo)


conexao = conectar_rabbitmq()
canal = conexao.channel()
canal.queue_declare(queue=FILA_ENTRADA, durable=True)
canal.queue_declare(queue=FILA_HEARTBEATS, arguments={"x-message-ttl": 5000})

canal.basic_qos(prefetch_count=10)
canal.basic_consume(queue=FILA_HEARTBEATS, on_message_callback=ao_receber_heartbeat)
canal.basic_consume(queue=FILA_ENTRADA, on_message_callback=ao_receber_leitura)
conexao.call_later(VERIFICAR_A_CADA_S, verificar_workers)
conexao.call_later(RESUMO_A_CADA_S, mostrar_resumo)
print("Despachante iniciado: balanceamento por menor carga")
canal.start_consuming()