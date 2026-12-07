import json
import logging
import os
import random
import re
import signal
import socket
import sys
import time
import pika
import redis
from datetime import datetime, timezone
from pika.exceptions import AMQPError
from redis.exceptions import RedisError

# Configuração
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "admin")
FILA_PEDIDOS = os.getenv("FILA_PEDIDOS", "pedidos")
FILA_DLQ = os.getenv("FILA_DLQ", f"{FILA_PEDIDOS}.dlq")
EXCHANGE_EVENTOS = os.getenv("EXCHANGE_EVENTOS", "pedidos_concluidos")

REDIS_HOST = os.getenv("REDIS_HOST", "") # vazio = idempotência desligada
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

MAX_TENTATIVAS = int(os.getenv("MAX_TENTATIVAS", "3"))
TEMPO_MIN = float(os.getenv("TEMPO_PROCESSAMENTO_MIN", "2"))
TEMPO_MAX = float(os.getenv("TEMPO_PROCESSAMENTO_MAX", "5"))
TAXA_FALHA = float(os.getenv("TAXA_FALHA", "0")) # 0.2 = 20% de falhas transitórias simuladas
TTL_IDEMPOTENCIA = int(os.getenv("TTL_IDEMPOTENCIA_S", str(24 * 3600)))

def descobrir_nome():
    """Nome legível do worker, ex.: "worker-2".

    Com deploy.replicas o hostname do container é um id aleatório (ex.: 3f9a1c2b7d10).
    O DNS interno do Docker resolve o IP do container para o nome dele
    ("pedidos-rabbitmq-worker-2.pedidos-rabbitmq_default"); daí extraímos "worker-2".
    """
    if os.getenv("WORKER_ID"):
        return os.getenv("WORKER_ID")
    host = socket.gethostname()
    try:
        nome = socket.gethostbyaddr(socket.gethostbyname(host))[0].split(".")[0]
        achado = re.search(r"(worker-\d+)$", nome)
        if achado:
            return achado.group(1)
    except OSError:
        pass
    return host

WORKER_ID = descobrir_nome()

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [{WORKER_ID}] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)
logging.getLogger("pika").setLevel(logging.CRITICAL)  # erros de conexão já são logados abaixo
log = logging.getLogger("worker")
parar = False # alterado pelo handler de SIGTERM/SIGINT
banco = (
    redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=5)
    if REDIS_HOST else None
)

class ErroPermanente(Exception):
    """Não adianta tentar de novo (ex.: pedido mal formado). Vai direto para a DLQ."""

class ErroTransitorio(Exception):
    """Pode dar certo numa nova tentativa (ex.: serviço externo indisponível)."""

def agora():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

# Topologia
def declarar_topologia(canal):
    # Fila de pedidos (durable=True, sem argumentos).
    canal.queue_declare(queue=FILA_PEDIDOS, durable=True)
    # Fila de mensagens com problema (só o worker usa).
    canal.queue_declare(queue=FILA_DLQ, durable=True)
    # Exchange de eventos de resultado (publish/subscribe; a notificação consome).
    canal.exchange_declare(exchange=EXCHANGE_EVENTOS, exchange_type="fanout", durable=True)

# Regra de negócio
def validar(pedido):
    """Confere o contrato da mensagem (README). Pedido inválido nunca vai dar certo."""
    problemas = []
    for campo in ("id", "cliente", "item"):
        if not isinstance(pedido.get(campo), str) or not pedido.get(campo).strip():
            problemas.append(f"'{campo}' ausente ou vazio")
    qtd = pedido.get("quantidade")
    if not isinstance(qtd, int) or isinstance(qtd, bool) or qtd <= 0:
        problemas.append("'quantidade' deve ser inteiro > 0")
    if problemas:
        raise ErroPermanente("; ".join(problemas))

def processar(pedido):
    """Simula o processamento do pedido (pagamento, estoque etc.)."""
    validar(pedido)
    time.sleep(random.uniform(TEMPO_MIN, TEMPO_MAX))
    # Para a demonstração: um item com "falhar" no nome falha SEMPRE (vai para a DLQ após MAX_TENTATIVAS); os demais falham aleatoriamente com probabilidade TAXA_FALHA.
    if "falhar" in str(pedido["item"]).lower():
        raise ErroTransitorio("falha simulada (item de teste)")
    if random.random() < TAXA_FALHA:
        raise ErroTransitorio("falha transitória simulada")

# Publicação
def _props(props, headers_extra=None):
    headers = dict(props.headers or {}) if props else {}
    headers.update(headers_extra or {})
    return pika.BasicProperties(
        content_type=(props.content_type if props else None) or "application/json",
        delivery_mode=pika.DeliveryMode.Persistent,
        message_id=props.message_id if props else None,
        headers=headers or None,
    )

def publicar_evento(canal, evento):
    """Publica o resultado na exchange de eventos (consumida pela notificação)."""
    canal.basic_publish(
        exchange=EXCHANGE_EVENTOS,
        routing_key="",
        body=json.dumps(evento, ensure_ascii=False),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=str(evento["id"]),
        ),
    )

def reenfileirar(canal, corpo, props, tentativas):
    """Publica uma cópia da mensagem no fim da fila com o contador de tentativas."""
    canal.basic_publish(
        exchange="", routing_key=FILA_PEDIDOS, body=corpo,
        properties=_props(props, {"x-tentativas": tentativas}),
        mandatory=True, # erro se a fila não existir, em vez de perder a mensagem
    )

def mover_para_dlq(canal, tag, corpo, props, motivo, tentativas):
    """Copia a mensagem para a DLQ com o motivo e SÓ DEPOIS remove da fila (ACK)."""
    canal.basic_publish(
        exchange="", routing_key=FILA_DLQ, body=corpo,
        properties=_props(props, {
            "x-tentativas": tentativas,
            "x-erro": str(motivo)[:500],
            "x-worker": WORKER_ID,
            "x-falhou-em": agora(),
        }),
        mandatory=True,
    )
    canal.basic_ack(tag)

def evento_de(pedido, status):
    """Evento no formato exato do README (seção "Evento de pedido concluído")."""
    return {
        "id": pedido.get("id"),
        "status": status, # "concluido" ou "falhou"
        "worker": WORKER_ID,
        "finalizado_em": agora(),
    }

def avisar_falha(canal, pedido, tem_id):
    """Publica o evento "falhou", mas só se a mensagem tiver um id válido.

    Sem id não há pedido a que o evento se refira: a notificação descartaria o evento
    como inválido. A mensagem continua indo para a DLQ, com o motivo em x-erro.
    """
    if tem_id:
        publicar_evento(canal, evento_de(pedido, "falhou"))
    else:
        log.warning("mensagem sem 'id' válido: nenhum evento publicado (só a DLQ)")

# Callback
def ao_receber(canal, metodo, props, corpo):
    tag = metodo.delivery_tag
    tentativa = int((props.headers or {}).get("x-tentativas", 0)) + 1

    # 1) Decodifica. Mensagem ilegível nunca vai funcionar: DLQ direto
    try:
        pedido = json.loads(corpo)
        if not isinstance(pedido, dict):
            raise ValueError("JSON não é um objeto")
    except ValueError as e:
        log.error("mensagem inválida (%s) -> DLQ: %r", e, corpo[:200])
        mover_para_dlq(canal, tag, corpo, props, f"mensagem inválida: {e}", tentativa)
        return
    pid = pedido.get("id")
    tem_id = isinstance(pid, str) and bool(pid.strip())
    log.info(
        "recebido pedido %s (%s x%s de %s, tentativa %d/%d%s)",
        pid, pedido.get("item"), pedido.get("quantidade"), pedido.get("cliente"),
        tentativa, MAX_TENTATIVAS,
        ", REENTREGUE pelo broker" if metodo.redelivered else "",
    )

    # 2) Idempotência: se já foi processado, não processa de novo
    chave = f"pedido:{pid}:resultado"
    if banco is not None and tem_id:
        ja_feito = banco.get(chave)
        if isinstance(ja_feito, str): # decode_responses=True: sempre str ou None
            log.warning("pedido %s JÁ processado -> duplicata ignorada (evento republicado)", pid)
            # Republica o evento: se o worker anterior caiu entre salvar e publicar, a notificação ainda não sabe do resultado.
            publicar_evento(canal, json.loads(ja_feito))
            canal.basic_ack(tag)
            return

    # 3) Processa
    try:
        processar(pedido)
    except ErroPermanente as e:
        log.error("pedido %s com erro permanente (%s) -> DLQ", pid, e)
        avisar_falha(canal, pedido, tem_id)
        mover_para_dlq(canal, tag, corpo, props, e, tentativa)
        return
    except Exception as e: # ErroTransitorio ou qualquer erro inesperado
        if tentativa < MAX_TENTATIVAS:
            log.warning("pedido %s falhou (%s) -> reenfileirado (tentativa %d/%d)",
                        pid, e, tentativa, MAX_TENTATIVAS)
            # Publica a nova cópia antes de confirmar a original: se cair no meio, no pior caso surge uma duplicata, tratada pela idempotência.
            reenfileirar(canal, corpo, props, tentativa)
            canal.basic_ack(tag)
        else:
            log.error("pedido %s esgotou %d tentativas (%s) -> DLQ", pid, MAX_TENTATIVAS, e)
            avisar_falha(canal, pedido, tem_id)
            mover_para_dlq(canal, tag, corpo, props, e, tentativa)
        return

    # 4) Sucesso: grava o resultado (idempotência), avisa a notificação e só então dá ACK.
    # A ordem importa: se o worker morrer antes do ACK, a mensagem volta para a fila, a reentrega encontra o resultado no Redis e não processa duas vezes.
    evento = evento_de(pedido, "concluido")
    if banco is not None and tem_id:
        banco.set(chave, json.dumps(evento, ensure_ascii=False), ex=TTL_IDEMPOTENCIA)
    publicar_evento(canal, evento)
    canal.basic_ack(tag)
    log.info("pedido %s concluído e confirmado (ACK)", pid)

# Ciclo de vida
def ao_sinal(signum, _frame):
    global parar
    parar = True
    log.info("sinal %s recebido: terminando o pedido atual e encerrando...", signum)

def executar():
    signal.signal(signal.SIGTERM, ao_sinal)
    signal.signal(signal.SIGINT, ao_sinal)
    if banco is None:
        log.warning("REDIS_HOST não definido: idempotência DESLIGADA (duplicatas serão reprocessadas)")
    parametros = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS),
        heartbeat=30,
        blocked_connection_timeout=60,
    )
    espera = 1
    while not parar:
        conexao = None
        try:
            conexao = pika.BlockingConnection(parametros)
            canal = conexao.channel()
            canal.confirm_delivery()          # publicações confirmadas pelo broker
            declarar_topologia(canal)
            canal.basic_qos(prefetch_count=1)  # 1 pedido por vez por worker
            canal.basic_consume(queue=FILA_PEDIDOS, on_message_callback=ao_receber,
                                auto_ack=False)
            if banco is not None:
                banco.ping()
            log.info("conectado a %s; aguardando pedidos na fila '%s'", RABBITMQ_HOST, FILA_PEDIDOS)
            espera = 1

            while not parar:
                conexao.process_data_events(time_limit=1)

        except (AMQPError, RedisError, OSError) as e:
            log.warning("conexão perdida/indisponível (%s: %s); nova tentativa em %ds",
                        type(e).__name__, e, espera)
            time.sleep(espera)
            espera = min(espera * 2, 30)
        finally:
            # Fechar a conexão devolve à fila qualquer mensagem sem ACK.
            if conexao is not None and conexao.is_open:
                try:
                    conexao.close()
                except Exception:
                    pass
    log.info("worker encerrado")

if __name__ == "__main__":
    executar()