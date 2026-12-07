# Mecanismo escolhido: entrega confiável *at-least-once* com confirmação manual, retentativas, *dead-letter queue* e idempotência

## Motivação

Num sistema distribuído, os processos falham de forma independente e parcial: um worker pode
morrer no meio de um pedido, o broker pode reiniciar, a rede pode cair entre duas operações.
Sem um mecanismo explícito, cada uma dessas falhas significa **perder um pedido** (o cliente
acha que comprou, mas ninguém processou) ou **processá-lo duas vezes** (cobrança em dobro).

Não existe entrega *exactly-once* "de graça" entre processos que se comunicam por rede.
É uma consequência clássica do problema dos dois generais: quem envia nunca tem certeza se a
falta de resposta significa que a mensagem se perdeu ou que só a confirmação se perdeu.
Restam duas escolhas:

- **at-most-once:** confirmar antes de processar. Se cair, o pedido se perde.
- **at-least-once:** confirmar só depois de processar. Se cair, o pedido é reentregue,
  e pode haver duplicatas.

Para pedidos, perder é inaceitável. Por isso adotamos **at-least-once** e neutralizamos as
duplicatas com **idempotência**. O efeito observado pelo usuário é equivalente a
*exactly-once*.

## Desacoplamento no tempo e no espaço

A fila do RabbitMQ desacopla a API dos workers:

- **No espaço:** a API não sabe quantos workers existem nem onde estão. Ela publica na fila
  `pedidos`, e qualquer worker pode consumir. Dá para adicionar ou remover réplicas
  (`docker compose up --scale worker=5`) sem mudar a API.
- **No tempo:** produtor e consumidor não precisam estar ativos ao mesmo tempo. Se todos os
  workers estiverem fora do ar, os pedidos ficam armazenados na fila (durável, com mensagens
  persistentes) e são processados quando eles voltarem.

Esse desacoplamento é o que torna a tolerância a falhas possível: a fila funciona como um
*buffer* confiável entre as partes.

## Como o mecanismo funciona

1. **ACK manual (`auto_ack=False`).** O RabbitMQ entrega a mensagem, mas só a remove da fila
   quando o worker envia `basic_ack`. Enquanto isso, ela fica no estado *unacked*. Se o canal
   ou a conexão do worker fechar sem ACK (crash, `kill -9`, queda de rede), o broker devolve a
   mensagem à fila com a flag `redelivered=True`, e outro worker a recebe.

2. **`prefetch_count=1`.** Cada worker tem no máximo 1 mensagem sem ACK por vez. Isso divide a
   carga de forma justa (um worker lento não acumula pedidos enquanto outros ficam ociosos) e
   limita a 1 pedido o que precisa ser reentregue quando um worker cai.

3. **Ordem das operações no sucesso:** processar → gravar resultado no Redis → publicar evento
   → ACK. O ACK é sempre o último passo. Qualquer queda antes dele resulta em reentrega, nunca
   em perda.

4. **Idempotência.** Antes de processar, o worker consulta a chave `pedido:<id>:resultado` no
   Redis, que é compartilhado por todas as réplicas. Se ela existir, o pedido já foi processado
   (por este ou outro worker) e a mensagem é só uma duplicata: o worker republica o evento de
   resultado (caso a queda tenha ocorrido antes da publicação) e dá ACK, sem reprocessar.

5. **Retentativas para falhas transitórias.** Se o processamento lançar uma exceção, o worker
   publica uma cópia da mensagem no fim da fila com o cabeçalho `x-tentativas` incrementado e
   só então dá ACK na original. Publicar antes de confirmar garante que, no pior caso, surja
   uma duplicata (tratada pela idempotência), nunca uma perda.

6. **Dead-letter queue.** Ao atingir `MAX_TENTATIVAS`, ou se a mensagem for inválida, o worker
   publica uma cópia dela na fila `pedidos.dlq`, com os cabeçalhos `x-erro`, `x-tentativas`,
   `x-worker` e `x-falhou-em`, e só então dá ACK na original (mesma regra do item 5: publicar
   antes de confirmar). Isso evita a *poison message*: uma mensagem que sempre falha e,
   reenfileirada para sempre, ocuparia os workers indefinidamente. Na DLQ ela fica guardada
   para análise humana, já com o motivo da falha, e a notificação recebe um evento `falhou`
   pela exchange `pedidos_concluidos`.

   *Decisão de projeto:* o RabbitMQ tem dead-lettering nativo (argumento
   `x-dead-letter-exchange` na declaração da fila). Mas o contrato do grupo (README) fixa a
   declaração da fila `pedidos` apenas com `durable=True`, e o RabbitMQ recusa redeclarar
   uma fila com argumentos diferentes (erro `PRECONDITION_FAILED`, reproduzido nos testes). Mover a mensagem pelo
   próprio worker manteve a declaração idêntica nos dois serviços e ainda permitiu anexar o
   motivo da falha a cada mensagem.

7. **Confirmação de publicação (*publisher confirms*).** O canal do worker usa
   `confirm_delivery()`. Cada publicação (retentativa ou evento) só é considerada feita quando
   o broker confirma o recebimento. Se a publicação falhar, uma exceção impede o ACK, e a
   mensagem original volta para a fila.

8. **Recuperação de conexão e desligamento gracioso.** Se o RabbitMQ ou o Redis ficarem
   indisponíveis, o worker fecha a conexão (as mensagens sem ACK voltam para a fila) e tenta
   reconectar com *backoff* exponencial (1 s, 2 s, 4 s... até 30 s). Ao receber SIGTERM
   (`docker stop`), ele termina o pedido atual, confirma e só então encerra.

## Cenário de falha, passo a passo

```
Worker-1                   RabbitMQ                     Worker-2
   |<--- pedido 42 ----------|  (42 fica "unacked")
   | processando...          |
   X  (kill -9)              |
                             | conexão do worker-1 caiu:
                             | 42 volta para a fila (redelivered)
                             |--- pedido 42 ----------------->|
                             |                                | Redis: 42 já processado?
                             |                                |   não -> processa
                             |<--------------------------- ACK |
```

Se o worker-1 tivesse caído **depois** de gravar no Redis e **antes** do ACK, o worker-2
encontraria o resultado salvo e apenas republicaria o evento. Esse caso foi reproduzido nos
testes ao derrubar o RabbitMQ durante um processamento.

## Limitações conhecidas

- A gravação no Redis e o efeito do processamento não são uma transação atômica. Se o
  processamento tivesse um efeito externo real (ex.: cobrar um cartão) e o worker caísse
  entre esse efeito e a gravação no Redis, o efeito poderia se repetir. A solução completa
  seria passar a chave de idempotência ao serviço externo ou gravar resultado e efeito na
  mesma transação de banco.
- Se o **mesmo pedido** for publicado duas vezes e as duas cópias forem processadas ao mesmo
  tempo por workers diferentes, as duas passam pela verificação antes de qualquer gravação.
  Isso não ocorre com reentregas do RabbitMQ, que nunca entrega a mesma mensagem a dois
  consumidores ao mesmo tempo. Ocorreria apenas com publicação duplicada pelo produtor, e
  exigiria um *lock* distribuído (ex.: `SET NX` no Redis).
- As retentativas são imediatas (a cópia vai para o fim da fila). Um *backoff* entre
  tentativas exigiria uma fila de espera com TTL.
