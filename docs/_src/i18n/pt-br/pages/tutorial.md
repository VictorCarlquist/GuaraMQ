<!-- source: bfd98c09eb72 -->
# Tutorial: sua primeira aplicação {#tutorial-your-first-app}

Vamos publicar os eventos de um pedido e consumi-los em ordem. Você precisa de um broker rodando ([Instalação](install.html)) e do Pika:

```bash
pip install "pika>=1.5"
```

## Publicando {#publishing}

```python
import queue
import pika

credentials = pika.PlainCredentials("guest", "guest")
conn = pika.Connection(pika.ConnectionParameters("localhost", credentials=credentials))
ch = conn.channel()
ch.exchange_declare("orders", "direct", durable=True)
ch.queue_declare("billing", durable=True)
ch.queue_bind("billing", "orders", "order.paid")

# Publisher confirms arrive on a pika thread; hand them to this one.
# GuaraMQ answers every publish with its own ack or nack.
confirms = queue.Queue()
ch.confirm_delivery(lambda frame: confirms.put(frame.method))

events = [b'{"status": "created"}', b'{"status": "paid"}']

# Every event belongs to an aggregate (here, the order). Events of the
# same aggregate are delivered in order, one at a time.
for version, event in enumerate(events):
    ch.basic_publish(
        "orders", "order.paid", event,
        pika.BasicProperties(headers={
            "x-aggregate-id": "order-42",
            "x-expected-version": version,  # optional: optimistic version control
        }),
    )
for _ in events:
    method = confirms.get(timeout=10)
    if not isinstance(method, pika.spec.Basic.Ack):
        raise SystemExit(f"refused by the broker (version conflict?): {method}")
conn.close()
```

!!! note "Login"
    `guest` / `guest` é o único usuário do modo de desenvolvimento, o padrão do broker quando ele roda sem `--users-file` (é também o que o Pika envia quando você não passa credenciais). Se o seu broker usa um arquivo de usuários, coloque aqui o seu usuário e senha; senão a conexão é recusada com `ACCESS_REFUSED`. Veja [Usuários, permissões e TLS](security.html).

Dois headers fazem o trabalho aqui:

- `x-aggregate-id` diz a qual agregado o evento pertence. Ele é obrigatório por padrão (veja [Filas e agregados](queues.html) para desligar isso).
- `x-expected-version` é opcional. Ele diz "espero que este agregado esteja na versão N". Se outra pessoa escreveu antes, a publicação é recusada (um `basic.nack`, com confirms ligados). O primeiro evento de um agregado usa `0`.

`confirm_delivery()` liga os publisher confirms: o broker só responde depois que o evento está em disco (ou confirmado pelo quórum do cluster). `basic_publish` retorna na hora, então o script espera um ack por evento antes de fechar. Uma publicação recusada (um conflito de versão, por exemplo) volta como `Basic.Nack`.

## Consumindo {#consuming}

```python
import threading
import pika

credentials = pika.PlainCredentials("guest", "guest")
conn = pika.Connection(pika.ConnectionParameters("localhost", credentials=credentials))
ch = conn.channel()
ch.basic_qos(prefetch_count=10)

def handle(ch, method, props, body):
    print(props.headers["x-aggregate-id"], props.headers["x-event-version"], body)
    ch.basic_ack(method.delivery_tag)

# Deliveries run on a pika thread; the main thread just stays alive.
ch.basic_consume("billing", handle)
threading.Event().wait()
```

!!! note "Pika 1.5 e `BlockingConnection`"
    Os exemplos usam `pika.Connection`, a conexão thread-safe adicionada no Pika 1.5. `pika.BlockingConnection` ainda funciona com o GuaraMQ, mas o Pika 1.5 a marca como obsoleta e ela some no Pika 2.0. Se você está em código mais antigo: `confirm_delivery()` agora recebe um callback, e não existe `start_consuming()` (os consumidores rodam na própria thread).

Saída:

```
order-42 1 b'{"status": "created"}'
order-42 2 b'{"status": "paid"}'
```

> se o evento 1 não recebe ack, o evento 2 espera. Os outros pedidos continuam fluindo normalmente.

Toda entrega vem com alguns headers extras: `x-event-version` (a versão que o broker atribuiu), `x-global-offset` (a posição no log da exchange) e `x-lock-epoch` (um token de fencing, veja [Entrega](delivery.html)).

## O que acabou de acontecer {#what-just-happened}

1. A exchange `orders` gravou os dois eventos no seu log e confirmou.
2. A fila `billing` recebeu dois ponteiros (offsets), não duas cópias.
3. A fila viu que os dois eventos pertencem a `order-42`, então entregou o segundo só depois que o primeiro recebeu ack.

## Agora experimente {#now-try-this}

- Rode dois consumidores. Eventos de `order-42` nunca vão para os dois ao mesmo tempo, mas `order-43` pode ser processado em paralelo.
- Ligue uma fila nova com `arguments={"x-replay-from": 1}`: ela recebe todo o histórico da exchange, não só os eventos novos.
- Abra [http://localhost:8080/ui](console.html) e navegue pelo log de `orders`.

Próximo: [como as exchanges funcionam](exchanges.html).
