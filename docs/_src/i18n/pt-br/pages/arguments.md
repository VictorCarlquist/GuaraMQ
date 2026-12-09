<!-- source: 31e1f9c04a9c -->
# Argumentos e headers {#arguments-and-headers}

Tudo o que o GuaraMQ acrescenta ao AMQP, num lugar só.

## Headers da mensagem (publicação) {#message-headers-publishing}

| Header | Tipo | O quê |
|---|---|---|
| `x-aggregate-id` | string | O agregado do evento. Obrigatório, a menos que a exchange tenha `x-require-aggregate-id: false` |
| `x-expected-version` | inteiro ≥ 0 | Só aceita se o agregado estiver nesta versão (ele passa para versão + 1) |
| `x-message-id` | string | Chave de idempotência; a propriedade AMQP `message_id` também funciona |

## Headers da entrega {#delivery-headers}

| Header | O quê |
|---|---|
| `x-aggregate-id` | O agregado (ausente nos eventos sem agregado) |
| `x-event-version` | A versão do evento no agregado |
| `x-global-offset` | O offset do evento no log da exchange (por partição) |
| `x-lock-epoch` | Token de fencing: `(leader_epoch << 32) \| sequence` |

## Headers da cópia de dead letter {#dead-letter-copy-headers}

Na cópia publicada em `x-dead-letter-exchange`: `x-original-queue`, `x-original-exchange`, `x-dlq-reason`, `x-retry-count`, `x-failed-at`.

## Argumentos de exchange {#exchange-arguments}

| Argumento | Padrão | O quê |
|---|---|---|
| `x-partitions` | 1 | Divide em N logs, de 1 a 256 ([Partições](partitions.html)) |
| `x-require-aggregate-id` | `true` | `false` deixa os eventos sem agregado passarem por uma via sem trava |
| `x-storage-backend` | modo do broker | `fs_log`, `embedded_kv` ou `postgres` |
| `x-segment-max-bytes` | 64 MiB | Tamanho do segmento |
| `x-compression-codec` | `none` | `none`, `lz4`, `zstd` para os lotes novos ([Compressão](storage.html#compression)) |
| `x-compression-min-batch-bytes` | 4096 | Lotes menores não são comprimidos |
| `x-cold-compression-codec` | `none` | `none`, `lz4`, `zstd`: recompressão em segundo plano dos segmentos fechados, antes de irem para o S3 |
| `x-cold-compression-level` | 3 | Nível do Zstd, de 1 a 19 |
| `x-retention-ms` | — | Apaga eventos mais antigos que isto ([Retenção](retention.html)) |
| `x-retention-bytes` | — | Mantém o log abaixo deste tamanho |
| `x-retention-force` | `false` | Apaga até o que as filas ainda precisam |
| `x-idempotency-window-ms` | 3600000 | Por quanto tempo os message ids são lembrados; `0` desliga |

Os argumentos de codec, segmento e retenção podem mudar em tempo de execução com `PATCH /admin/exchanges/{name}/config`.

## Argumentos de fila {#queue-arguments}

| Argumento | Padrão | O quê |
|---|---|---|
| `x-max-retries` | 5 | Entregas antes de virar dead letter |
| `x-ack-timeout-ms` | 30000 | Duração da trava antes da reentrega |
| `x-dispatch-mode` | `dynamic` | `dynamic` ou `sticky` |
| `x-dead-letter-exchange` | — | Exchange que recebe uma cópia das dead letters |
| `x-dead-letter-routing-key` | original | Routing key da cópia |
| `x-dlq-policy` | `cascade-aggregate` | `cascade-aggregate` ou `message-only` |

## Argumentos de binding {#binding-arguments}

| Argumento | O quê |
|---|---|
| `x-replay-from` | Começa o binding neste offset (faz replay do histórico) |
| `x-match` | Exchange headers: `all` ou `any` |

## Argumentos de consumo {#consume-arguments}

| Argumento | O quê |
|---|---|
| `x-stream-offset` | Lê o log da exchange: `first`, `last`, `next`, um offset ou um timestamp ([Streams](streams.html)) |
| `x-consumer-group` | Lê o log da exchange como um grupo, com a posição guardada pelo servidor |
