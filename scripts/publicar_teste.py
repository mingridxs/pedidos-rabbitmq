"""
Publica mensagens de teste direto na fila, sem passar pela API.

Serve para a Pessoa 2 (workers) e a Pessoa 3 (notificação) testarem
suas partes sem depender da API estar pronta.

Uso (com o RabbitMQ rodando no docker compose):
    pip install pika
    python scripts/publicar_teste.py          # publica 1 pedido
    python scripts/publicar_teste.py 20       # publica 20 pedidos
"""

import json
import sys
import uuid
from datetime import datetime, timezone

import pika

FILA = "pedidos"
ITENS = ["Pizza", "Hamburguer", "Refrigerante", "Salada", "Sorvete"]


def main():
    quantidade = int(sys.argv[1]) if len(sys.argv) > 1 else 1

    credenciais = pika.PlainCredentials("admin", "admin")
    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", credentials=credenciais)
    )
    canal = conexao.channel()
    canal.queue_declare(queue=FILA, durable=True)

    for i in range(quantidade):
        mensagem = {
            "id": str(uuid.uuid4()),
            "cliente": f"Cliente Teste {i + 1}",
            "item": ITENS[i % len(ITENS)],
            "quantidade": (i % 3) + 1,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": "pendente",
        }
        canal.basic_publish(
            exchange="",
            routing_key=FILA,
            body=json.dumps(mensagem).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
                message_id=mensagem["id"],
            ),
        )
        print(f"[enviado] {mensagem['id']}  {mensagem['item']} x{mensagem['quantidade']}")

    conexao.close()


if __name__ == "__main__":
    main()
