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
