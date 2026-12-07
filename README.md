# Sistema de Pedidos com RabbitMQ

Trabalho final de Sistemas Distribuídos (UFPI). Aplicação distribuída que usa
comunicação assíncrona: uma API recebe pedidos e publica numa fila do RabbitMQ,
workers consomem e processam, e um serviço de notificação é avisado quando o
pedido termina.

## Como rodar

Pré-requisito: Docker e Docker Compose.

```bash
docker compose up --build
```

| Serviço | Endereço |
|---|---|
| API (documentação interativa) | http://localhost:8000/docs |
| Serviço de notificação (status dos pedidos) | http://localhost:8001/docs |
| Painel do RabbitMQ (usuário `admin`, senha `admin`) | http://localhost:15672 |

Enviar um pedido de teste:

```bash
curl -X POST http://localhost:8000/pedidos \
  -H "Content-Type: application/json" \
  -d '{"cliente": "Ingrid", "item": "Pizza", "quantidade": 2}'
```

Publicar mensagens direto na fila (sem a API):

```bash
pip install pika
python scripts/publicar_teste.py 20
```

Consultar o status de um pedido (usa o `id` devolvido pelo POST):

```bash
curl http://localhost:8000/pedidos/<id>
```

## Contrato da mensagem

Toda mensagem na fila `pedidos` segue este formato (JSON, UTF-8):

```json
{
  "id": "3f1c2a7e-8b4d-4c1e-9a2f-1d5e6b7c8a90",
  "cliente": "Ingrid",
  "item": "Pizza",
  "quantidade": 2,
  "timestamp": "2026-12-06T17:30:00+00:00",
  "status": "pendente"
}
```

| Campo | Tipo | Descrição |
|---|---|---|
| `id` | string (UUID) | Identificador único do pedido |
| `cliente` | string | Nome de quem fez o pedido |
| `item` | string | Produto pedido |
| `quantidade` | inteiro > 0 | Quantidade do item |
| `timestamp` | string (ISO 8601, UTC) | Momento em que a API recebeu o pedido |
| `status` | string | `pendente` → `processando` → `concluido` (ou `falhou`) |

Configuração da fila: nome `pedidos`, `durable=True`, mensagens com
`delivery_mode` persistente. **Quem consumir deve declarar a fila com
`durable=True` também**, senão o RabbitMQ recusa a declaração.

## Evento de pedido concluído

Quando um worker termina (ou desiste de) um pedido, publica na exchange
`pedidos_concluidos` (tipo `fanout`, `durable=True`), com `routing_key=""`:

```json
{
  "id": "3f1c2a7e-8b4d-4c1e-9a2f-1d5e6b7c8a90",
  "status": "concluido",
  "worker": "worker-2",
  "finalizado_em": "2026-12-06T17:30:05+00:00"
}
```

- `status`: `concluido` ou `falhou`
- `worker`: identificação de quem processou (útil para mostrar a divisão de carga no vídeo)
- Quem publica: Pessoa 2 (workers). Quem consome: Pessoa 3 (notificação).
- **O mesmo evento pode chegar mais de uma vez** (entrega *at-least-once*). Quem consome deve
  apenas sobrescrever o status do pedido, sem contar duas vezes.

## Workers e tolerância a falhas

Os workers (3 réplicas) usam ACK manual e `prefetch_count=1`. Se um worker cai no meio de um
pedido, o RabbitMQ entrega o pedido a outro. Falhas são tentadas de novo até 3 vezes; depois
disso, ou se a mensagem estiver fora do contrato acima, ela vai para a fila `pedidos.dlq`.
Um Redis guarda os pedidos já processados para que uma reentrega não processe duas vezes.

Detalhes, variáveis e roteiro de demonstração: [`worker/README.md`](worker/README.md).
Explicação do mecanismo para o relatório: [`docs/tolerancia_a_falhas.md`](docs/tolerancia_a_falhas.md).

Testar cenários de falha:

```bash
python scripts/ouvir_eventos.py                    # mostra os eventos de pedidos_concluidos
python scripts/publicar_falhas.py falhar           # 3 tentativas -> pedidos.dlq
python scripts/publicar_falhas.py duplicar <id>    # pedido repetido é ignorado
```

## Serviço de notificação (Pessoa 3)

O serviço `notificacao` descobre o status final dos pedidos: consome os eventos
que os workers publicam na exchange `pedidos_concluidos`, grava o resultado em
SQLite e o expõe por HTTP. A API não guarda estado de pedidos; o
`GET /pedidos/{id}` apenas pergunta ao serviço de notificação.

```
worker -> exchange fanout pedidos_concluidos -> fila durável notificacao_status
       -> serviço notificacao -> SQLite (volume notificacao_data)
       -> GET /status/{id} (porta 8001) -> API GET /pedidos/{id} (porta 8000)
```

| Endpoint | Porta | Resposta |
|---|---|---|
| `GET /health` | 8001 | Sempre 200; inclui `consumidor_conectado` (se novos eventos estão chegando) e `ultimo_erro` |
| `GET /status?limite=50` | 8001 | Registros mais recentes, mais os totais `por_worker` e `por_status` (mostra a divisão de carga no vídeo) |
| `GET /status/{id}` | 8001 | 200 com o status final, ou 404 se nenhum evento chegou para o id |
| `GET /pedidos/{id}` | 8000 | 200 status final; 404 sem status final ainda (na fila, em processamento, ou id inexistente); 422 se o id não é UUID; 503 se o serviço de notificação está parado |

### Como testar ponta a ponta sem os workers

1. Suba tudo: `docker compose up --build`.
2. Crie um pedido e copie o `id` da resposta (veja "Enviar um pedido de teste").
3. Publique a conclusão dele, simulando um worker:
   `python scripts/publicar_conclusao_teste.py --ids <id>` (depois de `pip install pika`) ou, sem pika local,
   `cat scripts/publicar_conclusao_teste.py | docker compose exec -T api python - --ids <id>`.
4. Consulte: `curl http://localhost:8000/pedidos/<id>` (antes do passo 3 a resposta é 404).
5. Publique um lote de 10 eventos (`... publicar_conclusao_teste.py 10`) e veja a distribuição em
   `curl http://localhost:8001/status` (campo `por_worker`).
6. Teste a idempotência com `--duplicar` (reenvia uma cópia idêntica do primeiro evento) e confira
   `duplicatas_ignoradas` em `GET /status/{id}` e a linha "duplicado ... entrega ignorada" no log.
7. Teste mensagens malformadas com `--invalidas` e confira a linha "mensagem inválida descartada"
   no log (`docker compose logs -f notificacao`).

### Decisões e por quê

- **Fila própria, nomeada e durável (`notificacao_status`), ligada ao fanout.** Um fanout só copia a
  mensagem para as filas ligadas no momento da publicação. Com uma fila exclusiva/auto-delete, os
  eventos publicados enquanto o serviço está parado seriam perdidos; com a fila durável eles ficam
  acumulados e são processados quando o serviço volta.
- **Ack manual só depois de gravar + `prefetch`.** Garante entrega "pelo menos uma vez" (at-least-once):
  se o processo morrer entre o commit e o ack, o RabbitMQ reentrega. O `prefetch` limita quantas
  mensagens sem ack ficam em voo.
- **Armazenamento idempotente.** At-least-once implica duplicatas. A chave primária é o `id` do
  pedido (`INSERT ... ON CONFLICT DO NOTHING`): o primeiro evento final vence, e as repetições só
  incrementam `duplicatas_ignoradas`, sem alterar status, worker nem `finalizado_em`.
- **Mensagem malformada -> `nack` sem requeue.** Com requeue ela voltaria à fila para sempre, num laço
  infinito de reentrega de uma mensagem "veneno". Ela é descartada e registrada no log.
- **Reconexão com backoff (2s até 30s).** Cobre o reinício do broker e também a falha de DNS quando o
  contêiner `rabbitmq` está parado (a mesma lição do 503 da API).
- **Consumidor em thread própria, com a própria `BlockingConnection`** (ela não é thread-safe); as
  rotas HTTP nunca tocam nessa conexão.
- **SQLite com uma conexão por operação + WAL**, para não compartilhar conexão entre threads e para as
  leituras não bloquearem as escritas.
- **A API não tem `depends_on` do `notificacao`** (isolamento de falhas): o `POST /pedidos` continua
  funcionando com o serviço parado, e o `GET /pedidos/{id}` responde 503.

### Testes de resiliência (para o vídeo)

- Serviço parado: `docker compose stop notificacao`, publique um evento
  (`cat scripts/publicar_conclusao_teste.py | docker compose exec -T api python - --ids <id>`),
  depois `docker compose start notificacao`. O evento estava esperando na fila e é entregue.
- Broker reiniciado: `docker compose restart rabbitmq` e acompanhe
  `docker compose logs -f notificacao`: aparece "RabbitMQ indisponível ... nova tentativa" e, depois,
  "conectado ao RabbitMQ", sem reiniciar o contêiner.

### Para a Pessoa 2 (workers)

- Declare a exchange exatamente como no contrato (`fanout`, `durable=True`), senão o RabbitMQ recusa a
  declaração com `PRECONDITION_FAILED`.
- Publique com `delivery_mode` persistente.
- A fila `notificacao_status` existe desde a primeira subida do serviço de notificação: um fanout
  descarta eventos publicados enquanto nenhuma fila está ligada a ele.

## Estrutura

```
api/            API produtora (FastAPI)          — Pessoa 1
worker/         Consumidores dos pedidos         — Pessoa 2
notificacao/    Serviço de notificação/status    — Pessoa 3
cliente/        Cliente e testes de carga        — Pessoa 4
scripts/        Scripts auxiliares de teste
docs/           Diagramas e material do relatório
```

## Fluxo de trabalho no Git

- Cada pessoa trabalha na sua branch (`pessoa1-api`, `pessoa2-workers`, ...).
- Mudanças entram na `main` por Pull Request.
- Mudou o contrato da mensagem? Avise o grupo antes e atualize este README.
