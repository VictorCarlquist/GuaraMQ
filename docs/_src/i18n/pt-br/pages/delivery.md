<!-- source: 7f0f2fcaea62 -->
# Entrega e confirmações (acks) {#delivery-and-acknowledgements}

O GuaraMQ oferece garantia de entrega **at-least-once** (pelo menos uma vez). Um mesmo evento pode ser entregue novamente após a queda de um consumidor, a perda de um `ack` na rede, o vencimento do timeout de processamento ou uma troca de líder no cluster. Esse comportamento é esperado em sistemas distribuídos, e o broker fornece os metadados necessários para lidar com reentregas com segurança.

## Acks, nacks e timeouts {#acks-nacks-and-timeouts}

| Ação do consumidor | Comportamento do broker |
|---|---|
| `basic.ack` | Avança o agregado e libera o próximo evento para entrega |
| `basic.nack(requeue=True)` | Reenfileira e reentrega o evento (conta como nova tentativa) |
| `basic.nack(requeue=False)` / `basic.reject` | Envia o evento imediatamente para a DLQ |
| Nenhuma resposta em `x-ack-timeout-ms` | Retoma o evento e o reentrega (conta como nova tentativa) |
| Fechamento do canal ou da conexão | Devolve imediatamente à fila todos os eventos sem `ack` |

Após ultrapassar `x-max-retries` tentativas de entrega, o evento é movido para a dead-letter queue (veja [Dead letters e redrive](dead-letters.html)).

## Headers em toda entrega {#headers-on-every-delivery}

Toda entrega inclui os seguintes headers AMQP:

| Header | Descrição |
|---|---|
| `x-aggregate-id` | Identificador do agregado ao qual o evento pertence |
| `x-event-version` | Versão sequencial do evento dentro do agregado |
| `x-global-offset` | Posição do evento no log da exchange |
| `x-lock-epoch` | Token de *fencing* desta entrega (veja abaixo) |

Quando a entrega é uma nova tentativa, a flag AMQP `redelivered` também vem marcada como `true`.

## Consumidores zumbis e `x-lock-epoch` {#zombie-consumers-and-x-lock-epoch}

Considere um cenário clássico de sistemas distribuídos: um consumidor congela durante uma pausa longa de GC, o timeout de `ack` expira e o broker reentrega o evento para outro consumidor. Pouco depois, o primeiro consumidor acorda e tenta enviar o `ack` — ou concluir uma escrita no banco de dados. Quem deve vencer?

Para impedir que consumidores defasados corrompam o estado, toda entrega carrega um token de *fencing* crescente: `x-lock-epoch = (leader_epoch << 32) | sequence`. O broker ignora qualquer `ack` com um token antigo, garantindo que um consumidor zumbi não consiga confirmar um trabalho que não lhe pertence mais.

Se o seu consumidor grava dados em um banco externo, salve o `x-lock-epoch` junto com o progresso do agregado e recuse escritas que cheguem com um token anterior. O [middleware de consumidor em Python](consumer-middleware.html) já implementa essa proteção automaticamente.

## Deduplicando no consumidor {#deduplicating-on-the-consumer-side}

Como o GuaraMQ entrega os eventos estritamente em ordem dentro de cada agregado, deduplicar no consumidor é simples e barato: basta guardar a última versão processada de cada agregado e ignorar qualquer entrega com versão menor ou igual a ela.

```python
last = db.last_version(props.headers["x-aggregate-id"])
if props.headers["x-event-version"] <= last:
    ch.basic_ack(method.delivery_tag)   # já processado, basta confirmar e ignorar
    return
```

!!! tip "Dica"
    Se você precisa que o resultado do processamento seja publicado exatamente uma vez (em fluxos de consumir → processar → publicar), use [transações](transactions.html) em vez de depender de deduplicação nos serviços seguintes.

Próximo: [dead letters e redrive](dead-letters.html).
