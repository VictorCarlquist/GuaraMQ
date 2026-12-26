<!-- source: 79e2f7574ce0 -->
# Tutorial: sua primeira aplicação {#tutorial-your-first-app}

Neste guia prático, você vai publicar dois eventos de um pedido e consumi-los estritamente em ordem. Certifique-se de que o broker esteja rodando (veja [Instalação](install.html)) e instale o Pika 1.5 ou superior:

```bash
pip install "pika>=1.5"
```

## Publicando {#publishing}

Execute o script abaixo para declarar uma exchange e uma fila, criar o binding entre elas e publicar dois eventos para o pedido `order-42`:

```python
import queue
import pika

credentials = pika.PlainCredentials("guest", "guest")
conn = pika.Connection(pika.ConnectionParameters("localhost", credentials=credentials))
ch = conn.channel()
ch.exchange_declare("orders", "direct", durable=True)
ch.queue_declare("billing", durable=True)
ch.queue_bind("billing", "orders", "order.paid")

# Os publisher confirms chegam na thread de I/O do Pika; repassamos para esta thread.
# O GuaraMQ responde a cada publicação com um ack ou nack.
confirms = queue.Queue()
ch.confirm_delivery(lambda frame: confirms.put(frame.method))

events = [b'{"status": "created"}', b'{"status": "paid"}']

# Todo evento pertence a um agregado (aqui, um pedido). Eventos do mesmo
# agregado são sempre entregues em ordem, um de cada vez.
for version, event in enumerate(events):
    ch.basic_publish(
        "orders", "order.paid", event,
        pika.BasicProperties(headers={
            "x-aggregate-id": "order-42",
            "x-expected-version": version,  # opcional: controle de concorrência otimista
        }),
    )

for _ in events:
    method = confirms.get(timeout=10)
    if not isinstance(method, pika.spec.Basic.Ack):
        raise SystemExit(f"Publicação recusada pelo broker (conflito de versão?): {method}")

conn.close()
```

!!! note "Login"
    `guest` / `guest` é o único usuário padrão do modo de desenvolvimento, usado sempre que o broker roda sem `--users-file` (e também é o par de credenciais que o Pika envia quando você omite `credentials`). Se o seu broker usa um arquivo de usuários, informe um usuário e senha válidos aqui; caso contrário, a conexão será recusada com `ACCESS_REFUSED`. Veja [Usuários, permissões e TLS](security.html).

Dois headers são essenciais para o modelo de Event Sourcing do GuaraMQ neste exemplo:

- **`x-aggregate-id`** identifica a qual agregado o evento pertence. Ele é obrigatório por padrão (veja [Filas e agregados](queues.html) caso queira desativar essa exigência).
- **`x-expected-version`** é opcional e ativa o controle de concorrência otimista. Ao informar `N`, você diz ao broker: *"só aceite este evento se o agregado estiver exatamente na versão `N`"*. Se outro produtor tiver gravado antes, o GuaraMQ recusa a publicação (enviando um `basic.nack` quando os publisher confirms estão ativos). Para o primeiro evento de um agregado novo, use `0`.

Chamar `confirm_delivery()` ativa os *publisher confirms*: o broker só responde depois que o evento está salvo com segurança em disco (ou confirmado pelo quórum do cluster). Como `basic_publish` retorna imediatamente, o script aguarda uma confirmação por evento antes de encerrar a conexão. Se a publicação for recusada — por um conflito de versão, por exemplo — a resposta chega como `Basic.Nack`.

## Consumindo {#consuming}

Agora execute um consumidor para ler da fila `billing`:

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

# As entregas rodam na thread em segundo plano do Pika; mantemos a thread principal viva.
ch.basic_consume("billing", handle)
threading.Event().wait()
```

!!! note "Pika 1.5 e `BlockingConnection`"
    Os exemplos usam `pika.Connection`, a conexão *thread-safe* introduzida no Pika 1.5. `pika.BlockingConnection` ainda funciona com o GuaraMQ, mas foi marcada como obsoleta no Pika 1.5 e será removida no Pika 2.0. Se você está migrando código antigo, repare que `confirm_delivery()` agora recebe um callback e `start_consuming()` deixou de existir (os consumidores rodam na própria thread do Pika).

Você verá a seguinte saída:

```
order-42 1 b'{"status": "created"}'
order-42 2 b'{"status": "paid"}'
```

> Enquanto o evento 1 não receber `ack`, o evento 2 permanece aguardando. Os demais pedidos, porém, continuam fluindo normalmente para os consumidores livres.

Repare que cada entrega traz headers extras adicionados pelo broker: `x-event-version` (a versão sequencial atribuída ao agregado), `x-global-offset` (a posição permanente do evento no log da exchange) e `x-lock-epoch` (um token de fencing — veja [Entrega e confirmações (acks)](delivery.html)).

## O que acabou de acontecer {#what-just-happened}

1. A exchange `orders` gravou os dois eventos no seu log, garantiu a persistência em disco e confirmou cada publicação.
2. A fila `billing` recebeu apenas dois ponteiros leves (offsets), sem duplicar os payloads.
3. Como os dois eventos pertencem a `order-42`, a fila segurou o segundo até o primeiro receber o `ack`.

## Próximos experimentos {#now-try-this}

- **Rode dois consumidores em paralelo.** Eventos de `order-42` nunca serão entregues aos dois ao mesmo tempo, mas eventos de `order-43` podem ser processados em paralelo.
- **Faça replay do histórico em uma fila nova.** Crie o binding de uma nova fila passando `arguments={"x-replay-from": 1}` e veja ela receber todo o histórico da exchange, não apenas eventos futuros.
- **Explore o console web.** Acesse [http://localhost:8080/ui](console.html) e navegue diretamente pelo log da exchange `orders`.

Próximo: [como as exchanges funcionam](exchanges.html).
