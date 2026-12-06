"""
Publica eventos de pedido concluído na exchange "pedidos_concluidos".

Simula os workers (Pessoa 2) para que a Pessoa 3 (notificação) e a Pessoa 4
(cliente) testem suas partes sem depender dos workers estarem prontos.

Uso (com o RabbitMQ rodando no docker compose):
    pip install pika
    python scripts/publicar_conclusao_teste.py                  # 1 evento
    python scripts/publicar_conclusao_teste.py 10               # 10 eventos, workers worker-1..worker-3 alternando
    python scripts/publicar_conclusao_teste.py --ids ID [ID ...]   # conclui pedidos específicos
                                                                   # (ex.: um criado com POST /pedidos)
    python scripts/publicar_conclusao_teste.py --status falhou  # eventos com status "falhou"
    python scripts/publicar_conclusao_teste.py 5 --duplicar     # reenvia uma cópia idêntica do 1º evento
                                                                # (mesmo corpo e message_id, como uma
                                                                # reentrega) para demonstrar a idempotência
    python scripts/publicar_conclusao_teste.py 5 --invalidas    # também publica uma mensagem que não é
                                                                # JSON e um JSON sem os campos do contrato,
                                                                # para demonstrar o nack sem requeue

Sem pika local, rode dentro do contêiner da API (a imagem já tem pika e
RABBITMQ_HOST=rabbitmq; funciona em bash e PowerShell):
    cat scripts/publicar_conclusao_teste.py | docker compose exec -T api python - 5 --duplicar
"""

import argparse
import json
import os
import uuid
from datetime import datetime, timezone

import pika

EXCHANGE = "pedidos_concluidos"


def id_uuid(texto: str) -> str:
    """Valida o id e devolve a forma canônica do UUID."""
    try:
        return str(uuid.UUID(texto))
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{texto}' não é um UUID válido")


def publicar(canal, corpo: bytes, message_id: str | None = None) -> None:
    canal.basic_publish(
        exchange=EXCHANGE,
        routing_key="",  # fanout ignora a routing key
        body=corpo,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            message_id=message_id,
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("quantidade", nargs="?", type=int, default=1,
                        help="quantidade de eventos (padrão: 1)")
    parser.add_argument("--ids", nargs="+", type=id_uuid, metavar="ID",
                        help="publica um evento por id (ignora a quantidade)")
    parser.add_argument("--status", choices=("concluido", "falhou"), default="concluido")
    parser.add_argument("--workers", type=int, default=3,
                        help="quantos workers simular, em rodízio (padrão: 3)")
    parser.add_argument("--duplicar", action="store_true",
                        help="reenvia uma cópia idêntica do primeiro evento")
    parser.add_argument("--invalidas", action="store_true",
                        help="publica também duas mensagens malformadas")
    args = parser.parse_args()
    if args.quantidade < 0:
        parser.error("a quantidade não pode ser negativa")
    if args.workers < 1:
        parser.error("--workers deve ser pelo menos 1")

    ids = args.ids if args.ids else [str(uuid.uuid4()) for _ in range(args.quantidade)]

    credenciais = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "admin"), os.getenv("RABBITMQ_PASS", "admin")
    )
    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv("RABBITMQ_HOST", "localhost"), credentials=credenciais
        )
    )
    canal = conexao.channel()
    # Mesmos argumentos do contrato (fanout, durable=True). Nenhuma fila é
    # declarada nem ligada aqui: quem publica não sabe quem consome; esse
    # desacoplamento é o ponto do fanout.
    canal.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)

    primeiro = None
    for i, pedido_id in enumerate(ids):
        evento = {
            "id": pedido_id,
            "status": args.status,
            "worker": f"worker-{(i % args.workers) + 1}",
            "finalizado_em": datetime.now(timezone.utc).isoformat(),
        }
        corpo = json.dumps(evento).encode("utf-8")
        publicar(canal, corpo, message_id=pedido_id)
        print(f"[enviado] {pedido_id} {evento['status']} por {evento['worker']}")
        if primeiro is None:
            primeiro = (pedido_id, corpo)

    if args.duplicar:
        if primeiro is None:
            print("[aviso] nada foi publicado; --duplicar ignorado")
        else:
            publicar(canal, primeiro[1], message_id=primeiro[0])
            print(f"[duplicado] {primeiro[0]} (mesmo corpo reenviado)")

    if args.invalidas:
        publicar(canal, b"isto nao e json")
        print("[invalida] corpo que não é JSON")
        publicar(canal, json.dumps({"id": str(uuid.uuid4())}).encode("utf-8"))
        print("[invalida] JSON sem status, worker e finalizado_em")

    conexao.close()


if __name__ == "__main__":
    main()
