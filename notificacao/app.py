"""
Serviço de notificação (status dos pedidos).

Os workers publicam um evento na exchange fanout "pedidos_concluidos" quando
terminam (ou desistem de) um pedido. Este serviço:

  1. consome esses eventos de uma fila PRÓPRIA, nomeada e durável
     ("notificacao_status"), ligada à exchange. Um fanout só copia a mensagem
     para as filas que já estão ligadas no momento da publicação; se usássemos
     uma fila exclusiva/auto-delete (nome gerado pelo servidor), ela sumiria
     quando o consumidor desconectasse e todo evento publicado com o serviço
     fora do ar seria perdido. A fila nomeada e durável continua acumulando.
  2. grava o status final de cada pedido em SQLite (volume do Docker);
  3. expõe o status por HTTP: GET /pedidos/{id} (porta 8001), consultado
     direto pelo cliente.

Entrega "pelo menos uma vez" (at-least-once): o ack só é enviado DEPOIS de
gravar no banco. Se o processo morrer entre o commit e o ack, o RabbitMQ
reentrega a mensagem. Por isso o armazenamento é idempotente: o id do pedido é
chave primária e o primeiro evento final vence; reentregas só são contadas.

Modelo de threads: o consumidor pika roda em uma thread própria, com a sua
própria BlockingConnection (que não é thread-safe); as rotas HTTP rodam no
threadpool do FastAPI e nunca tocam na conexão do RabbitMQ.
"""

import contextlib
import json
import logging
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pika
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "admin")
EXCHANGE_CONCLUIDOS = os.getenv("EXCHANGE_CONCLUIDOS", "pedidos_concluidos")
FILA_NOTIFICACAO = os.getenv("FILA_NOTIFICACAO", "notificacao_status")
CAMINHO_BANCO = os.getenv("CAMINHO_BANCO", "/data/status.db")
PREFETCH = int(os.getenv("PREFETCH", "10"))

STATUS_VALIDOS = ("concluido", "falhou")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
logger = logging.getLogger("notificacao")
# Nosso laço de reconexão já loga cada falha em uma linha legível; os
# tracebacks do próprio pika inundariam o log durante a demonstração.
logging.getLogger("pika").setLevel(logging.CRITICAL)

# Escrito apenas pela thread consumidora e lido pelas threads HTTP; atribuições
# simples são atômicas no CPython, então não é preciso lock.
estado = {"conectado": False, "ultimo_erro": None}


# ---------------------------------------------------------------------------
# Armazenamento (SQLite)
# ---------------------------------------------------------------------------

def abrir_banco() -> sqlite3.Connection:
    """Abre uma conexão NOVA a cada operação.

    Assim nenhum objeto de conexão é compartilhado entre a thread consumidora
    e o threadpool do FastAPI. Quem chama deve fechar a conexão: o
    `with sqlite3.connect(...)` só faz commit/rollback e NÃO fecha.
    """
    conexao = sqlite3.connect(CAMINHO_BANCO, timeout=10)
    conexao.row_factory = sqlite3.Row
    return conexao


def iniciar_banco() -> None:
    os.makedirs(os.path.dirname(CAMINHO_BANCO) or ".", exist_ok=True)
    with contextlib.closing(abrir_banco()) as conexao:
        # WAL: leituras HTTP não bloqueiam as escritas do consumidor
        conexao.execute("PRAGMA journal_mode=WAL")
        conexao.execute(
            """
            CREATE TABLE IF NOT EXISTS status_pedidos (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                worker TEXT NOT NULL,
                finalizado_em TEXT NOT NULL,
                recebido_em TEXT NOT NULL,
                duplicatas_ignoradas INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conexao.commit()


def salvar_status(evento: dict) -> tuple[bool, dict]:
    """Grava o evento de forma idempotente. Retorna (novo, registro_guardado).

    Regra: o primeiro evento final para um id vence. Uma reentrega (ou um
    evento conflitante) nunca altera status/worker/finalizado_em, porque pelo
    contrato o evento é final: o worker terminou ou desistiu. Duplicatas
    apenas incrementam `duplicatas_ignoradas`.
    """
    with contextlib.closing(abrir_banco()) as conexao:
        cursor = conexao.execute(
            "INSERT INTO status_pedidos (id, status, worker, finalizado_em, recebido_em) "
            "VALUES (?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING",
            (
                evento["id"],
                evento["status"],
                evento["worker"],
                evento["finalizado_em"],
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        novo = cursor.rowcount == 1
        if not novo:
            conexao.execute(
                "UPDATE status_pedidos SET duplicatas_ignoradas = duplicatas_ignoradas + 1 "
                "WHERE id = ?",
                (evento["id"],),
            )
        conexao.commit()
        linha = conexao.execute(
            "SELECT * FROM status_pedidos WHERE id = ?", (evento["id"],)
        ).fetchone()
    return novo, dict(linha)


def buscar_status(pedido_id: str) -> dict | None:
    with contextlib.closing(abrir_banco()) as conexao:
        linha = conexao.execute(
            "SELECT * FROM status_pedidos WHERE id = ?", (pedido_id,)
        ).fetchone()
    return dict(linha) if linha else None


def listar_status(limite: int) -> dict:
    with contextlib.closing(abrir_banco()) as conexao:
        total = conexao.execute("SELECT COUNT(*) FROM status_pedidos").fetchone()[0]
        por_status = {
            linha[0]: linha[1]
            for linha in conexao.execute(
                "SELECT status, COUNT(*) FROM status_pedidos GROUP BY status"
            )
        }
        # Distribuição por worker: mostra a divisão de carga no vídeo
        por_worker = {
            linha[0]: linha[1]
            for linha in conexao.execute(
                "SELECT worker, COUNT(*) FROM status_pedidos GROUP BY worker"
            )
        }
        duplicatas = conexao.execute(
            "SELECT COALESCE(SUM(duplicatas_ignoradas), 0) FROM status_pedidos"
        ).fetchone()[0]
        pedidos = [
            dict(linha)
            for linha in conexao.execute(
                "SELECT * FROM status_pedidos ORDER BY recebido_em DESC LIMIT ?",
                (limite,),
            )
        ]
    return {
        "total": total,
        "por_status": por_status,
        "por_worker": por_worker,
        "duplicatas_ignoradas": duplicatas,
        "pedidos": pedidos,
    }


# ---------------------------------------------------------------------------
# Consumidor RabbitMQ
# ---------------------------------------------------------------------------

def validar_evento(corpo: bytes) -> dict:
    """Valida o corpo contra o contrato; levanta ValueError com o motivo.

    UnicodeDecodeError e JSONDecodeError são subclasses de ValueError.
    Campos extras são ignorados (compatível com evoluções do contrato).
    """
    evento = json.loads(corpo.decode("utf-8"))
    if not isinstance(evento, dict):
        raise ValueError("o JSON não é um objeto")
    for campo in ("id", "worker"):
        valor = evento.get(campo)
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError(f"campo '{campo}' ausente ou não é texto")
    if evento.get("status") not in STATUS_VALIDOS:
        raise ValueError(f"campo 'status' deve ser um de {STATUS_VALIDOS}")
    finalizado_em = evento.get("finalizado_em")
    if not isinstance(finalizado_em, str):
        raise ValueError("campo 'finalizado_em' ausente ou não é texto")
    datetime.fromisoformat(finalizado_em)  # ValueError se não for ISO 8601
    return {
        "id": evento["id"],
        "status": evento["status"],
        "worker": evento["worker"],
        "finalizado_em": finalizado_em,
    }


def ao_receber(canal, metodo, propriedades, corpo):
    try:
        evento = validar_evento(corpo)
    except ValueError as erro:
        logger.info("[notificacao] mensagem inválida descartada: %s", erro)
        # requeue=False: com requeue=True a mensagem "veneno" voltaria para a
        # cabeça da fila para sempre, num laço infinito de reentrega.
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=False)
        return

    try:
        novo, registro = salvar_status(evento)
    except sqlite3.Error as erro:
        # Falha transitória de armazenamento: a mensagem volta para a fila,
        # nada é perdido.
        logger.info("[notificacao] falha ao gravar no banco (%r); devolvendo à fila", erro)
        time.sleep(1)
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)
        return

    # Ack só DEPOIS do commit (at-least-once): se o processo morrer entre o
    # commit e o ack, o RabbitMQ reentrega e o armazenamento idempotente
    # absorve a duplicata.
    canal.basic_ack(delivery_tag=metodo.delivery_tag)

    if novo:
        sufixo = " (reentrega)" if metodo.redelivered else ""
        logger.info(
            "[notificacao] pedido %s %s por %s%s",
            evento["id"], evento["status"], evento["worker"], sufixo,
        )
    else:
        logger.info(
            "[notificacao] pedido %s duplicado: guardado %s por %s, recebido %s por %s; "
            "entrega ignorada",
            evento["id"], registro["status"], registro["worker"],
            evento["status"], evento["worker"],
        )


def consumir_para_sempre() -> None:
    espera = 2
    while True:
        conexao = None
        try:
            credenciais = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            parametros = pika.ConnectionParameters(
                host=RABBITMQ_HOST, credentials=credenciais, heartbeat=30
            )
            # A BlockingConnection não é thread-safe: esta thread é dona dela
            # e as threads HTTP nunca a tocam.
            conexao = pika.BlockingConnection(parametros)
            canal = conexao.channel()

            # Mesmos argumentos do contrato do README; argumentos diferentes
            # fazem o RabbitMQ recusar a declaração (PRECONDITION_FAILED, 406).
            canal.exchange_declare(
                exchange=EXCHANGE_CONCLUIDOS, exchange_type="fanout", durable=True
            )
            # Fila nomeada e durável (não exclusiva, sem auto_delete): o fanout
            # só copia mensagens para filas já ligadas; uma fila com nome
            # gerado pelo servidor sumiria com a desconexão e perderíamos os
            # eventos publicados enquanto o serviço está parado. Esta continua
            # acumulando mensagens.
            canal.queue_declare(queue=FILA_NOTIFICACAO, durable=True)
            canal.queue_bind(queue=FILA_NOTIFICACAO, exchange=EXCHANGE_CONCLUIDOS)
            # Limita quantas mensagens sem ack ficam em voo para este consumidor
            canal.basic_qos(prefetch_count=PREFETCH)
            canal.basic_consume(
                queue=FILA_NOTIFICACAO, on_message_callback=ao_receber, auto_ack=False
            )

            estado["conectado"] = True
            estado["ultimo_erro"] = None
            espera = 2
            logger.info(
                "[notificacao] conectado ao RabbitMQ: exchange=%s fila=%s",
                EXCHANGE_CONCLUIDOS, FILA_NOTIFICACAO,
            )
            canal.start_consuming()  # bloqueia; só volta por exceção
        except (pika.exceptions.AMQPError, OSError) as erro:
            # Cobre: AMQPConnectionError (broker ainda não aceita conexões),
            # ConnectionClosedByBroker (desligamento limpo do broker, ex.:
            # `docker compose restart rabbitmq`), StreamLostError (socket
            # caiu) e OSError/socket.gaierror quando o contêiner do rabbitmq
            # está parado e o Docker remove o nome DNS (mesma causa do 503
            # em api/app.py, ver docs/prints/03_log_gaierror.txt).
            estado["ultimo_erro"] = repr(erro)
            logger.info(
                "[notificacao] RabbitMQ indisponível (%r); nova tentativa em %ss",
                erro, espera,
            )
        except Exception as erro:
            # A thread nunca pode morrer: loga e tenta de novo. A mensagem sem
            # ack será reentregue pelo RabbitMQ.
            estado["ultimo_erro"] = repr(erro)
            logger.exception(
                "[notificacao] erro inesperado no consumidor; nova tentativa em %ss", espera
            )
        finally:
            estado["conectado"] = False
            if conexao is not None:
                try:
                    if conexao.is_open:
                        conexao.close()
                except Exception:
                    pass  # fechar uma conexão já morta levanta exceção
        time.sleep(espera)
        espera = min(espera * 2, 30)


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    iniciar_banco()
    # daemon=True: o desligamento do uvicorn não fica preso nesta thread. Se o
    # processo morrer com mensagens sem ack, o RabbitMQ as devolve à fila.
    threading.Thread(
        target=consumir_para_sempre, name="consumidor-rabbitmq", daemon=True
    ).start()
    yield


app = FastAPI(title="Serviço de Notificação", version="1.0", lifespan=lifespan)

# O cliente web da Pessoa 4 consulta o status direto deste serviço pelo
# navegador. Mesma política da API: "*" serve para rodar localmente.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# Rotas `def` (e não `async def`) rodam no threadpool do FastAPI; por isso o
# SQLite usa uma conexão por operação.
@app.get("/health")
def health():
    # Sempre 200: os status já gravados continuam consultáveis com o broker
    # fora do ar; a flag diz se novos eventos estão chegando.
    return {
        "status": "ok",
        "consumidor_conectado": estado["conectado"],
        "exchange": EXCHANGE_CONCLUIDOS,
        "fila": FILA_NOTIFICACAO,
        "ultimo_erro": estado["ultimo_erro"],
    }


@app.get("/status")
def listar(limite: int = Query(50, ge=1, le=1000)):
    return listar_status(limite)


@app.get("/pedidos/{pedido_id}")
def consultar_pedido(pedido_id: str):
    registro = buscar_status(pedido_id)
    if registro is None:
        raise HTTPException(
            status_code=404,
            detail=f"Pedido {pedido_id} ainda sem status final: pode estar na "
                   "fila/em processamento ou o id não existe",
        )
    return registro
