<!-- source: 0830068b4561 -->
# Middleware de consumidor em Python {#python-consumer-middleware}

Escrever um consumidor confiável para atualizar uma projeção em banco SQL exige cuidar de entregas duplicadas, mensagens fora de ordem, commits atômicos e desligamento limpo. Para evitar repetir esse código em cada serviço, o repositório inclui um wrapper enxuto em `clients/python/guaramq_consumer.py` que resolve essa parte crítica e deixa seu handler focado apenas na regra de negócio.

## O que ele garante {#what-it-guarantees}

Dentro da mesma transação SQL em que a sua projeção é atualizada, o middleware garante:

1. **Idempotência**: registra `(queue, aggregate_id, event_version)` na tabela `processed_events`; entregas duplicadas recebem `ack` e são ignoradas automaticamente.
2. **Versões monotônicas e fencing**: descarta eventos mais antigos que o último processado ou com `x-lock-epoch` desatualizado, protegendo a projeção contra entregas zumbi.
3. **Ack somente após o commit**: envia o `ack` ao broker apenas depois que a transação SQL faz commit, evitando perda de eventos em caso de falha no meio do processamento.
4. **Desligamento gracioso**: ao receber `SIGTERM`, cancela o consumidor, conclui as mensagens em andamento (*in-flight*) e encerra a conexão de forma limpa — ideal para deploys no Kubernetes.

## Como usar {#using-it}

```python
import sqlite3
import pika
from guaramq_consumer import GuaraConsumer

db = sqlite3.connect("projection.db")
db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, status TEXT)")
conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))

def handler(cursor, aggregate_id, version, props, body):
    # Executa dentro da mesma transação SQL usada no controle de idempotência.
    cursor.execute(
        "INSERT OR REPLACE INTO orders(id, status) VALUES (?, ?)",
        (aggregate_id, body.decode()),
    )

GuaraConsumer(conn.channel(), "billing", db, handler, prefetch=10).run()
```

O handler recebe o `cursor` da transação aberta, o `aggregate_id`, a `version`, as propriedades AMQP (`props`) e o `body` bruto da mensagem. Para eventos sem agregado (processados pela via *lock-free*), `aggregate_id` e `version` chegam como `None`. Se o handler lançar uma exceção, o wrapper faz rollback da transação SQL e envia `nack` com requeue.

Como o wrapper controla o loop de eventos da conexão diretamente (`process_data_events`), ele espera um canal criado a partir de `pika.BlockingConnection`. Essa classe foi marcada como obsoleta no Pika 1.5, mas continua funcionando até o Pika 2.0; o wrapper será migrado para `pika.Connection` antes disso.

O middleware funciona com qualquer conexão compatível com a especificação DB-API 2.0 do Python. Para drivers como o `psycopg`, informe `paramstyle="%s"`. Para consumidores fanout que precisam observar todas as versões sem lacunas, passe `contiguous=True`. O arquivo é propositalmente curto e foi pensado para ser lido e adaptado à sua stack.

Próximo: [Configuração](configuration.html).
