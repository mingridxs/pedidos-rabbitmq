# Workers (Pessoa 2)

Consumidores da fila `pedidos`. Rodam em 3 réplicas (`deploy.replicas: 3`) e garantem que
nenhum pedido se perde nem é processado duas vezes, mesmo com quedas.

## O que o worker faz com cada mensagem

```
recebe da fila "pedidos" (prefetch = 1, ack manual)
  ├─ não é JSON / fora do contrato  ──────────────► pedidos.dlq + evento "falhou"*
  ├─ id já está no Redis (duplicata) ─────────────► republica o evento salvo + ACK
  └─ processa
       ├─ sucesso ──► grava no Redis ► publica "concluido" ► ACK
       └─ falha
            ├─ tentativa < MAX_TENTATIVAS ──► republica no fim da fila (x-tentativas+1) ► ACK
            └─ tentativa = MAX_TENTATIVAS ──► pedidos.dlq + evento "falhou" ► ACK
```
\* mensagem sem `id` válido (inclusive a que não é JSON) não gera evento: vai só para a DLQ.

Se o worker morrer antes do ACK, o RabbitMQ devolve a mensagem à fila e outro worker a recebe
(`REENTREGUE pelo broker` no log).

## Fila `pedidos.dlq` (dead-letter queue)

Criada pelo worker (durável). Recebe as mensagens que não têm como dar certo, com o corpo
original e os cabeçalhos `x-erro`, `x-tentativas`, `x-worker` e `x-falhou-em`. Para ver:
painel → Queues → `pedidos.dlq` → *Get messages*.

A fila `pedidos` continua declarada **só** com `durable=True`, como manda o contrato. O
dead-lettering nativo do RabbitMQ exigiria um argumento extra nessa declaração, e aí a API
receberia `PRECONDITION_FAILED`. Por isso é o próprio worker que move a mensagem.

## Variáveis de ambiente

| Variável | Padrão | Função |
|---|---|---|
| `RABBITMQ_HOST` / `RABBITMQ_USER` / `RABBITMQ_PASS` | `localhost` / `admin` / `admin` | conexão (iguais às da API) |
| `FILA_PEDIDOS` | `pedidos` | fila consumida |
| `REDIS_HOST` | vazio | `redis` no compose; vazio = idempotência desligada (com aviso no log) |
| `MAX_TENTATIVAS` | `3` | tentativas antes da DLQ |
| `TAXA_FALHA` | `0` | probabilidade de falha transitória simulada, de 0 a 1; `"0"` (desligada) no compose. Para mostrar uma retentativa que dá certo, use por exemplo `"0.3"` |
| `TEMPO_PROCESSAMENTO_MIN` / `MAX` | `2` / `5` | tempo simulado de processamento (s) |
| `WORKER_ID` | automático | nome no log e no evento; por padrão sai do nome do container (`worker-2`) |

Um pedido cujo `item` contém a palavra `falhar` falha **sempre**; serve para demonstrar a DLQ.

## Testar

```bash
docker compose up --build
pip install pika
python scripts/ouvir_eventos.py                     # terminal 2: mostra os eventos
python scripts/publicar_teste.py 10                 # terminal 3: pedidos normais
python scripts/publicar_falhas.py falhar            # 3 tentativas -> DLQ
python scripts/publicar_falhas.py invalido          # DLQ direto
python scripts/publicar_falhas.py fora-do-contrato  # DLQ direto
python scripts/publicar_falhas.py sem-id            # DLQ direto, sem evento
python scripts/publicar_falhas.py duplicar <id>     # ignorado (idempotência)
docker compose logs -f worker                       # logs das 3 réplicas
```

## Roteiro para o vídeo

1. **Divisão de carga:** `publicar_teste.py 10`. Nos logs, worker-1, 2 e 3 se revezam; no
   painel, *Unacked* nunca passa de 3 (prefetch = 1).
2. **Queda no meio do processamento:** publique 1 pedido e, durante o processamento, rode
   `docker kill pedidos-rabbitmq-worker-1`. Outro worker loga `REENTREGUE pelo broker` e conclui.
3. **Desligamento gracioso (contraste):** `docker stop pedidos-rabbitmq-worker-2`. O log mostra
   `terminando o pedido atual...`, o ACK e o encerramento.
4. **Retentativas + DLQ:** `publicar_falhas.py falhar` → tentativas 1/3, 2/3, 3/3 → `-> DLQ`.
   Mostre a mensagem e o cabeçalho `x-erro` no painel.
5. **Idempotência:** `publicar_falhas.py duplicar <id>` → `JÁ processado -> duplicata ignorada`.
6. **(Opcional) Reinício do broker:** `docker compose restart rabbitmq`. Os workers reconectam
   sozinhos, e os pedidos persistentes não se perdem.

Os nomes dos containers dependem da pasta onde o projeto foi clonado: confira com `docker compose ps`.

## Testes realizados

Com a API desta branch, os scripts de `scripts/` e 3 workers (RabbitMQ 3.13 + Redis 7):

| Cenário | Resultado |
|---|---|
| `POST /pedidos` na API + `publicar_teste.py 4` | 5 pedidos concluídos, divididos entre os workers |
| `kill -9` no worker que processava o pedido da API | reentregue a outro worker e concluído |
| Falhas aleatórias (`TAXA_FALHA=0.3`) | concluídos na 2ª tentativa ou movidos para a DLQ na 3ª |
| `falhar` | 3 tentativas → DLQ → evento `falhou` |
| `invalido` / `fora-do-contrato` | DLQ direto, com o motivo em `x-erro` |
| Mensagem sem `id` | DLQ direto, sem evento publicado |
| `duplicar` | ignorado, evento republicado |
| SIGTERM durante o processamento | terminou o pedido, deu ACK, encerrou |
| Broker parado durante o processamento / na inicialização | reconexão com backoff (1, 2, 4... 30 s), sem perda |
| Fila redeclarada com argumentos diferentes | `PRECONDITION_FAILED` confirmado; por isso não usamos argumentos |
