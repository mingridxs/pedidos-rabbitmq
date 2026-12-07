"""
API produtora do sistema de pedidos.

Recebe pedidos via HTTP e publica cada um na fila "pedidos" do RabbitMQ.
A API NÃO processa o pedido: ela só confirma o recebimento (HTTP 202)
e deixa o processamento para os workers, de forma assíncrona.
"""

import json
import os
import uuid
from datetime import datetime, timezone

import pika
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "admin")
FILA_PEDIDOS = os.getenv("FILA_PEDIDOS", "pedidos")

app = FastAPI(title="API de Pedidos", version="1.0")

# Libera chamadas vindas do navegador (cliente web da Pessoa 4).
# "*" é aceitável para um trabalho rodando localmente; em produção, restringir as origens.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class NovoPedido(BaseModel):
    cliente: str = Field(..., min_length=1, examples=["Ingrid"])
    item: str = Field(..., min_length=1, examples=["Pizza"])
    quantidade: int = Field(..., gt=0, examples=[2])


def publicar(mensagem: dict) -> None:
    """Abre uma conexão, garante que a fila existe e publica a mensagem.

    Uma conexão por requisição é mais simples e segura aqui, porque a
    BlockingConnection do pika não pode ser compartilhada entre threads.
    """
    credenciais = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parametros = pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credenciais)

    conexao = pika.BlockingConnection(parametros)
    try:
        canal = conexao.channel()
        # durable=True: a fila sobrevive a um reinício do RabbitMQ
        canal.queue_declare(queue=FILA_PEDIDOS, durable=True)
        canal.basic_publish(
            exchange="",                 # exchange padrão: entrega direto na fila
            routing_key=FILA_PEDIDOS,
            body=json.dumps(mensagem).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,  # mensagem gravada em disco
                content_type="application/json",
                message_id=mensagem["id"],
            ),
        )
    finally:
        conexao.close()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post(
    "/pedidos",
    status_code=202,
    responses={503: {"description": "RabbitMQ indisponível"}},
)
def criar_pedido(pedido: NovoPedido):
    mensagem = {
        "id": str(uuid.uuid4()),
        "cliente": pedido.cliente,
        "item": pedido.item,
        "quantidade": pedido.quantidade,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": "pendente",
    }
    try:
        publicar(mensagem)
    except (pika.exceptions.AMQPError, OSError) as erro:
        # OSError cobre o caso em que o contêiner do RabbitMQ está parado:
        # o Docker remove o nome "rabbitmq" da rede e a resolução de DNS falha
        # (socket.gaierror) antes mesmo de o pika tentar a conexão AMQP.
        raise HTTPException(status_code=503, detail=f"RabbitMQ indisponível: {erro}")

    return {"mensagem": "Pedido recebido e enviado para processamento", "pedido": mensagem}

