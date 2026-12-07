# Cliente e testes (Pessoa 4)

Contém a página web do cliente, o script de carga e o roteiro de testes de falha.

## Cliente web

Abra `cliente/index.html` direto no navegador (duplo clique). Não precisa instalar nada nem
subir servidor. O sistema precisa estar rodando (`docker compose up --build`).

- **Novo pedido:** preenche cliente, item e quantidade e envia para `POST /pedidos` na API.
- **Enviar pedidos de teste:** manda um lote (5, 10, 20 ou 50) de uma vez.
- **Enviar pedido que falha:** o item tem a palavra `falhar`, então o worker tenta 3 vezes e
  manda para a fila `pedidos.dlq` (status final **Falhou**).
- **Tabela de pedidos:** mostra status, worker que processou e tempo. A página consulta
  `GET http://localhost:8001/pedidos/<id>` no serviço de notificação a cada 2 segundos.
- **Endereços dos serviços:** seção recolhida no fim da página, caso as portas sejam outras.

Status mostrados: *Enviado* (API aceitou) → *Na fila / processando* → *Concluído* ou *Falhou*.

### Como a página usa o serviço de notificação (Pessoa 3)

- `GET /pedidos/<id>` (porta 8001) devolve o status **final** (`concluido` ou `falhou`), o
  `worker` e `finalizado_em`. Responde **404** enquanto o pedido não terminou, e a página mostra
  isso como *Na fila / processando*.
- `GET /health` é usado para o indicador "Notificação: no ar" no topo.
- O CORS já está liberado no serviço, então a página abre direto do arquivo.
- A coluna **Tempo** é a diferença entre o envio na página e o `finalizado_em` do worker. Os dois
  relógios precisam ser o mesmo computador (Docker local), senão o valor perde o sentido.

## Script de carga

Usa só a biblioteca padrão do Python:

```bash
python cliente/carga.py 50                  # 50 pedidos
python cliente/carga.py 100 --paralelo 20   # 20 envios simultâneos
python cliente/carga.py 30 --sem-status     # só envia, sem esperar o resultado
```

Imprime quantos pedidos foram aceitos, a vazão e a latência da API, quantos foram concluídos
ou falharam e **quantos cada worker processou** (divisão de carga). Esse resumo serve de
evidência para o relatório.

## Roteiro de testes de falha

Rodar com o sistema no ar. Em outros terminais, `docker compose logs -f worker` e o painel do
RabbitMQ (http://localhost:15672, `admin`/`admin`). Nomes de container: confira com
`docker compose ps`.

| # | Cenário | Como fazer | O que deve acontecer | Resultado observado |
|---|---|---|---|---|
| 1 | Divisão de carga | `python cliente/carga.py 30` | Os 3 workers se revezam; *Unacked* no painel nunca passa de 3 | |
| 2 | Queda brusca de worker | Envie 1 pedido e, durante o processamento (2–5 s), `docker kill <container-do-worker>` | Outro worker loga `REENTREGUE pelo broker` e conclui; nenhum pedido perdido | |
| 3 | Parada graciosa | `docker stop <container-do-worker>` durante o processamento | Worker termina o pedido atual, dá ACK e encerra | |
| 4 | Todos os workers fora | `docker compose stop worker`, enviar 10 pedidos, depois `docker compose start worker` | Pedidos ficam na fila (painel mostra 10 *Ready*) e são processados quando os workers voltam | |
| 5 | Reinício do broker | Enviar 20 pedidos e `docker compose restart rabbitmq` | Workers reconectam com backoff; pedidos persistentes não se perdem | |
| 6 | Broker fora ao enviar | `docker compose stop rabbitmq` e enviar um pedido pela página | A API responde **503** e a página avisa que o pedido não foi enviado; ao religar, volta a funcionar | |
| 7 | Retentativas e DLQ | Botão "Enviar pedido que falha" | 3 tentativas nos logs, pedido em `pedidos.dlq` com `x-erro`, status **Falhou** na página | |
| 8 | Pedido duplicado | `python scripts/publicar_falhas.py duplicar <id>` | Log `JÁ processado -> duplicata ignorada` | |
| 9 | Escalar workers | `docker compose up -d --scale worker=5` e `carga.py 50` | A carga se distribui entre 5 workers | |

Anote em **Resultado observado** o que realmente aconteceu e tire prints (logs e painel). Se
algum cenário se comportar diferente do esperado, isso é material para o item (d) do relatório
(desafios e soluções).

## Dica para o vídeo

Deixe três janelas visíveis: a página do cliente, os logs dos workers e o painel do RabbitMQ.
O roteiro dos cenários 1, 2, 4, 6 e 7 já cobre bem a demonstração.
