<!-- source: 796c6167a3ab -->
# Streams e grupos de consumidores {#streams-and-consumer-groups}

Filas são ótimas para trabalho: cada evento processado uma vez, novas tentativas, DLQ. Às vezes você quer outra coisa: ler o histórico inteiro, ou vários leitores independentes, cada um no seu ritmo, como no Kafka. Para isso, consuma o log da exchange diretamente.

```python
ch.basic_qos(prefetch_count=100)
ch.basic_consume("orders", on_message, arguments={
    "x-consumer-group": "billing",   # position kept by the server
    "x-stream-offset": "first",      # where a new group starts
})
```

Repare no primeiro argumento: é o **nome da exchange**, não de uma fila. É `x-stream-offset` e/ou `x-consumer-group` que dizem ao GuaraMQ para ler o log.

## Por onde começar {#where-to-start}

`x-stream-offset` aceita:

| Valor | Começa em |
|---|---|
| `"first"` | O evento mais antigo ainda no log |
| `"last"` | O evento mais novo |
| `"next"` (padrão) | Só o que for publicado a partir de agora |
| um offset, ex. `1200` | Aquele offset |
| um timestamp AMQP | O primeiro evento naquele momento ou depois |

Cada entrega traz `x-global-offset`, então você sempre sabe onde está.

## Grupos de consumidores {#consumer-groups}

Com `x-consumer-group`, o servidor lembra a posição do grupo: o primeiro offset ainda sem ack. Desconecte, reinicie o broker, volte na semana que vem: o grupo continua de onde parou, e `x-stream-offset` só é usado na primeiríssima vez.

- As posições são salvas a cada 100 ms, num rebalanceamento e quando um membro sai. Depois de uma queda, no máximo os acks dos últimos 100 ms são entregues de novo.
- Nos modos Raft, as posições são replicadas como todo o resto.
- Grupos diferentes são independentes: `billing` e `audit` leem a mesma exchange cada um no seu ritmo.

## Partições e membros {#partitions-and-members}

Vários consumidores com o mesmo grupo dividem entre si as [partições](partitions.html) da exchange. Um membro entra ou sai, as partições são rebalanceadas, e uma partição que muda de dono recomeça da posição do grupo (eventos sem ack são entregues de novo: at-least-once).

Uma exchange simples tem uma partição, então um membro lê e os outros esperam de reserva.

## Acks e nacks {#acks-and-nacks}

| Você faz | Efeito |
|---|---|
| `basic.ack` | Avança a posição do grupo |
| `basic.nack(requeue=True)` | Entrega aquele evento de novo |
| `basic.nack(requeue=False)` / `basic.reject` | Pula o evento (conta como processado) |
| `no_ack=True` | Confirma no envio |

`basic.cancel` interrompe as novas entregas, mas os acks de eventos já em voo continuam contando.

## Gerenciando grupos {#managing-groups}

```bash
curl localhost:8080/admin/consumer-groups                       # members, owners, position, lag
curl -X PUT localhost:8080/admin/consumer-groups/billing/offsets \
     -H 'content-type: application/json' -d '{"exchange": "orders", "offset": "first"}'
curl -X DELETE "localhost:8080/admin/consumer-groups/billing?exchange=orders"   # only without members
```

O offset pode ser `"first"`, `"last"`, `"next"`, um número ou `{"timestamp_ms": T}`, e você pode passar `"partition": n` para mover só uma. Mover um grupo com membros ativos funciona: eles recomeçam da nova posição.

O [console web](console.html) tem uma página *Consumer groups* com o lag por partição e botões para tudo isso.

Próximo: [transações](transactions.html).
