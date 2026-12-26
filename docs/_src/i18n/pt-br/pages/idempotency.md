<!-- source: 938a7c4647f1 -->
# Publicação idempotente {#idempotent-publishing}

Imagine que um publicador envia um evento e a conexão cai antes de a confirmação chegar. Sem saber se o broker gravou o evento ou se ele se perdeu no caminho, a única saída segura é reenviar.

Com o GuaraMQ, reenviar é seguro. Basta atribuir um identificador único (`x-message-id` ou a propriedade AMQP `message_id`) a cada evento: o broker reconhece o reenvio e o confirma sem gravar duplicatas — mesmo após uma reinicialização, um `SIGKILL` ou um failover do cluster.

```python
import uuid

msg_id = str(uuid.uuid4())   # gere uma vez e reutilize em cada tentativa de reenvio
ch.basic_publish("orders", "order.paid", body,
    pika.BasicProperties(message_id=msg_id, headers={"x-aggregate-id": "order-42"}))
```

Tanto a propriedade AMQP `message_id` quanto o header `x-message-id` são aceitos.

## Como um reenvio é reconhecido {#how-a-retry-is-recognized}

O mecanismo de detecção de reenvios depende de você usar ou não concorrência otimista (`x-expected-version`):

| Modo de publicação | Como o reenvio é detectado | Alcance da verificação |
|---|---|---|
| Com `x-expected-version` | Verifica se o evento do agregado na versão `expected + 1` tem o mesmo message ID | O log inteiro |
| Sem `x-expected-version` | Consulta um índice persistente de message IDs | `x-idempotency-window-ms` (padrão: 1 hora) |

Publicar com `x-expected-version` oferece a garantia mais forte: a própria verificação de versão distingue um reenvio legítimo de um conflito real durante toda a vida do log. Um message ID *diferente* enviado com a mesma versão desatualizada continua sendo recusado como conflito.

## A janela {#the-window}

Para publicações sem `x-expected-version`, o índice persistente de message IDs expira entradas por tempo, fazendo seu tamanho acompanhar `vazão × janela` em vez do tamanho total do log. Defina a janela por exchange na declaração:

```python
ch.exchange_declare("orders", "direct", durable=True,
                    arguments={"x-idempotency-window-ms": 24 * 3600 * 1000})
```

Definir `x-idempotency-window-ms` como `0` desativa esse índice persistente. Na frente do índice, cada exchange mantém também um cache em memória (`--idempotency-cache-capacity`, com `100000` IDs por padrão) para manter as consultas rápidas.

## Um id, um evento {#one-id-one-event}

Cada message ID identifica um único evento. Reutilizar o mesmo ID no mesmo agregado para um evento *novo* — seja com outro `x-expected-version`, seja sem versão após o vencimento da janela — é um bug do produtor. Quando detectado, o broker recusa a publicação com um `nack` (`PRECONDITION_FAILED`, `"x-message-id ... already used by version N of aggregate ..."`). Apenas essa publicação falha; as demais do mesmo group commit são gravadas normalmente.

O tempo durante o qual o broker detecta reutilizações indevidas varia conforme o conector de armazenamento:

| Conector | Detecção de reutilização |
|---|---|
| PostgreSQL | Sempre aplicada, por meio de uma constraint `UNIQUE (exchange, aggregate_id, message_id)` |
| `fs_log`, `embedded_kv`, `hybrid` | Detectada enquanto o ID estiver no cache em memória ou, para publicações sem `x-expected-version`, dentro da janela de idempotência; depois disso, o evento é gravado como novo |

Gere sempre um ID inédito (como um UUID) para cada novo evento e reutilize-o exclusivamente ao reenviar a mesma publicação.

Próximo: [tipos de exchange e roteamento](routing.html).
