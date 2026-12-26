<!-- source: 704f3c6baad1 -->
# Streams e grupos de consumidores {#streams-and-consumer-groups}

Filas são excelentes para distribuir trabalho: cada evento é processado uma vez, com retentativas e DLQ integradas. Em outros cenários, porém, você precisa de um padrão diferente — ler todo o histórico de eventos desde o começo ou manter vários leitores independentes consumindo o mesmo fluxo cada um no seu ritmo, como no Kafka. Para isso, você pode consumir o log da exchange diretamente como um stream.

```python
ch.basic_qos(prefetch_count=100)
ch.basic_consume("orders", on_message, arguments={
    "x-consumer-group": "billing",   # posição mantida pelo servidor
    "x-stream-offset": "first",      # ponto inicial de um grupo novo
})
```

Repare no primeiro argumento de `basic_consume`: é o **nome da exchange**, e não o de uma fila. Informar `x-stream-offset` e/ou `x-consumer-group` é o que indica ao GuaraMQ para ler diretamente do log da exchange.

## Por onde começar {#where-to-start}

O argumento `x-stream-offset` define de onde a leitura começa:

| Valor | Começa em |
|---|---|
| `"first"` | O evento mais antigo ainda presente no log |
| `"last"` | O evento mais recente no log |
| `"next"` (padrão) | Apenas o que for publicado a partir de agora |
| um offset numérico, ex. `1200` | Exatamente naquele offset |
| um timestamp AMQP | O primeiro evento naquele instante ou depois |

Cada mensagem entregue inclui o header `x-global-offset`, para que o consumidor sempre saiba exatamente em que ponto do log está.

## Grupos de consumidores {#consumer-groups}

Com `x-consumer-group`, o broker guarda a posição do grupo: o primeiro offset que ainda não recebeu ack. Você pode desconectar, reiniciar o broker ou voltar na semana seguinte — o grupo retoma exatamente de onde parou, e `x-stream-offset` só é usado na primeiríssima inicialização do grupo.

- **Persistência da posição:** as posições são salvas a cada 100 ms, em rebalanceamentos e quando um membro sai normalmente. Após uma queda inesperada, no máximo os eventos confirmados nos últimos 100 ms são entregues novamente.
- **Replicação:** nos modos Raft, as posições dos grupos são replicadas junto com o restante do estado do broker.
- **Independência:** grupos diferentes são completamente isolados entre si — `billing` e `audit` podem ler a mesma exchange em paralelo, cada um no seu ritmo.

## Partições e membros {#partitions-and-members}

Vários consumidores no mesmo grupo dividem automaticamente entre si as [partições](partitions.html) da exchange. Sempre que um membro entra ou sai, o GuaraMQ rebalanceia as partições, e qualquer partição que muda de dono retoma a partir da posição confirmada do grupo. Eventos ainda sem ack são entregues novamente, garantindo entrega *at-least-once*.

Uma exchange sem particionamento tem apenas uma partição: um membro lê ativamente enquanto os demais ficam em espera (*standby*) para assumir caso ele se desconecte.

## Acks e nacks {#acks-and-nacks}

| Ação | Efeito |
|---|---|
| `basic.ack` | Avança a posição do grupo |
| `basic.nack(requeue=True)` | Entrega aquele evento novamente |
| `basic.nack(requeue=False)` / `basic.reject` | Pula o evento (conta como processado) |
| `no_ack=True` | Confirma imediatamente no envio |

Chamar `basic.cancel` interrompe novas entregas, mas os acks de eventos já em processamento continuam contando para a posição do grupo.

## Gerenciando grupos {#managing-groups}

Você pode consultar, reposicionar e remover grupos de consumidores pela API administrativa HTTP:

```bash
curl localhost:8080/admin/consumer-groups                       # membros, donos, posição e lag
curl -X PUT localhost:8080/admin/consumer-groups/billing/offsets \
     -H 'content-type: application/json' -d '{"exchange": "orders", "offset": "first"}'
curl -X DELETE "localhost:8080/admin/consumer-groups/billing?exchange=orders"   # somente sem membros ativos
```

O campo `offset` aceita `"first"`, `"last"`, `"next"`, um número ou `{"timestamp_ms": T}`. Você também pode passar `"partition": n` para reposicionar apenas uma partição. Mover um grupo que já tem membros ativos funciona sem problemas: eles reiniciam imediatamente a partir da nova posição.

O [console web](console.html) conta com a página *Consumer groups*, exibindo o lag por partição e botões para todas essas operações.

Próximo: [transações](transactions.html).
