import json
import pika

EXCHANGE = "pedidos_concluidos"

credenciais = pika.PlainCredentials("admin", "admin")
conexao = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", credentials=credenciais)
)
canal = conexao.channel()
canal.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)

# Fila temporária e exclusiva só para este ouvinte (some quando ele fecha).
fila = canal.queue_declare(queue="", exclusive=True).method.queue
if not isinstance(fila, str):
    raise RuntimeError(f"nome de fila inesperado: {fila!r}")
canal.queue_bind(queue=fila, exchange=EXCHANGE)

def ao_receber(_canal, _metodo, _props, corpo):
    e = json.loads(corpo)
    print(f"[evento] {e['status']:>9}  {e['id']}  por {e['worker']}  em {e['finalizado_em']}",
          flush=True)

canal.basic_consume(queue=fila, on_message_callback=ao_receber, auto_ack=True)
print(f"Ouvindo a exchange '{EXCHANGE}'... (Ctrl+C para sair)", flush=True)
try:
    canal.start_consuming()
except KeyboardInterrupt:
    conexao.close()