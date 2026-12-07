# Arquitetura

Diagrama em Mermaid. Para exportar como imagem para o relatório, cole o bloco
em https://mermaid.live e baixe como PNG ou SVG.

```mermaid
flowchart LR
    C[Cliente] -->|POST /pedidos| API[API produtora<br/>FastAPI]
    API -->|publica| Q[(Fila<br/>pedidos)]

    subgraph RabbitMQ
        Q
        X{{Exchange fanout<br/>pedidos_concluidos}}
        QN[(Fila durável<br/>notificacao_status)]
        DLQ[(Fila<br/>pedidos.dlq)]
    end

    R[(Redis<br/>pedidos já processados)]

    Q -->|consome + ack| W1[Worker 1]
    Q -->|consome + ack| W2[Worker 2]
    Q -->|consome + ack| W3[Worker 3]

    W1 -->|publica conclusão| X
    W2 -->|publica conclusão| X
    W3 -->|publica conclusão| X

    W1 & W2 & W3 -.->|esgotou tentativas<br/>ou inválida| DLQ
    W1 & W2 & W3 <-.->|idempotência| R

    X -->|cópia de cada evento| QN
    QN -->|consome + ack manual| N[Serviço de notificação<br/>guarda status]
    N --- DB[("SQLite<br/>volume notificacao_data")]
    C -.->|GET /pedidos/id :8001| N
```

A notificação consome de uma fila própria, nomeada e durável (`notificacao_status`), ligada
à exchange fanout. Um fanout só copia cada evento para as filas já ligadas no momento da
publicação; com uma fila temporária, os eventos publicados enquanto o serviço está parado
seriam perdidos. Detalhes (ack manual, idempotência, reconexão) na seção "Serviço de
notificação (Pessoa 3)" do [README](../README.md).
