<!-- source: ac254ca34ede -->
# Middleware de consumidor em Python {#python-consumer-middleware}

O repositório traz um pequeno wrapper de consumidor, `clients/python/guaramq_consumer.py`, para o caso comum: um consumidor que atualiza uma projeção num banco SQL. Ele cuida das partes chatas e perigosas, para o seu handler fazer só a lógica de negócio.

## O que ele garante {#what-it-guarantees}

Dentro da própria transação SQL da sua projeção:

1. **Idempotência**: `(queue, aggregate_id, event_version)` é registrado em `processed_events`; uma duplicata recebe ack e é pulada.
2. **Versões monotônicas e fencing**: um evento mais antigo que o último processado, ou com um `x-lock-epoch` mais antigo, é recusado como desatualizado (uma entrega zumbi).
3. **Ack só depois do commit**: o ack só sai depois que a sua transação faz commit.
4. **Desligamento gracioso**: no `SIGTERM`, ele cancela o consumidor, termina o que está em voo e fecha de forma limpa (bom para o Kubernetes).

## Usando {#using-it}

```python
import sqlite3
import pika
from guaramq_consumer import GuaraConsumer

db = sqlite3.connect("projection.db")
db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, status TEXT)")
conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))

def handler(cursor, aggregate_id, version, props, body):
    # Runs inside the same transaction as the idempotency bookkeeping.
    cursor.execute("INSERT OR REPLACE INTO orders(id, status) VALUES (?, ?)",
                   (aggregate_id, body.decode()))

GuaraConsumer(conn.channel(), "billing", db, handler, prefetch=10).run()
```

O handler recebe o cursor da transação aberta, o agregado, a versão, as propriedades AMQP e o corpo. Para eventos sem agregado (a via sem trava), `aggregate_id` e `version` são `None`. Se o handler lança uma exceção, a transação sofre rollback e o evento recebe nack com requeue.

O wrapper controla a conexão por conta própria (`process_data_events`), então ele recebe um canal de uma `pika.BlockingConnection`. O Pika 1.5 torna essa classe obsoleta, mas ela ainda funciona até o Pika 2.0; o wrapper vai passar para `pika.Connection` antes disso.

Ele funciona com qualquer conexão DB-API 2.0. Para o psycopg, passe `paramstyle="%s"`. Para consumidores fanout que precisam ver todas as versões sem lacunas, passe `contiguous=True`. O arquivo é curto e foi feito para ser lido e adaptado.

Próximo: [configuração](configuration.html).
