"""
Publica mensagens que exercitam a tolerância a falhas dos workers (Pessoa 2).

Uso (com o RabbitMQ rodando no docker compose):
    pip install pika
    python scripts/publicar_falhas.py falhar           # pedido que SEMPRE falha -> 3 tentativas -> DLQ
    python scripts/publicar_falhas.py invalido         # mensagem que não é JSON -> DLQ direto
    python scripts/publicar_falhas.py fora-do-contrato # JSON sem "cliente" e com quantidade 0 -> DLQ direto
    python scripts/publicar_falhas.py sem-id           # JSON sem "id" -> DLQ direto, sem evento
    python scripts/publicar_falhas.py duplicar <id>    # reenvia um pedido já concluído -> ignorado

Para "duplicar", copie o id de um pedido já concluído (aparece no log do worker
e na saída de scripts/publicar_teste.py).
"""

import json
import sys
import uuid
from datetime import datetime, timezone
import pika

FILA = "pedidos"

def mensagem(item, pid=None, **extra):
    m = {
        "id": pid or str(uuid.uuid4()),
        "cliente": "Teste de Falhas",
        "item": item,
        "quantidade": 1,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": "pendente",
    }
    m.update(extra)
    return m

def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("falhar", "invalido", "fora-do-contrato", "sem-id", "duplicar"):
        print(__doc__)
        sys.exit(1)
    cenario = sys.argv[1]
    if cenario == "duplicar" and len(sys.argv) < 3:
        print("informe o id: python scripts/publicar_falhas.py duplicar <id>")
        sys.exit(1)
    if cenario == "falhar":
        corpo = mensagem("Pedido para falhar") # "falhar" no item: o worker sempre falha
    elif cenario == "invalido":
        corpo = None
    elif cenario == "fora-do-contrato":
        corpo = mensagem("Pizza", quantidade=0)
        del corpo["cliente"]
    elif cenario == "sem-id":
        corpo = mensagem("Pizza")
        del corpo["id"]
    else:
        corpo = mensagem("Pizza (duplicado)", pid=sys.argv[2])
    credenciais = pika.PlainCredentials("admin", "admin")
    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", credentials=credenciais)
    )
    canal = conexao.channel()
    canal.queue_declare(queue=FILA, durable=True)

    dados = b"isto nao e json" if corpo is None else json.dumps(corpo).encode("utf-8")
    canal.basic_publish(
        exchange="",
        routing_key=FILA,
        body=dados,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            message_id=corpo.get("id") if corpo else None,
        ),
    )
    print(f"[enviado] cenário '{cenario}'" + (f"  id={corpo['id']}" if corpo and "id" in corpo else ""))
    conexao.close()

if __name__ == "__main__":
    main()
