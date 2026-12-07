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

    X --> N[Serviço de notificação<br/>guarda status]
    C -->|GET /pedidos/id| API
    API -.->|consulta status| N
```
