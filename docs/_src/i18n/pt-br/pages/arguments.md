<!-- source: c8351641402d -->
# Argumentos e headers {#arguments-and-headers}

O GuaraMQ estende o AMQP padrão com headers e argumentos de declaração prefixados com `x-` para ordenação por agregado, armazenamento, retenção, DLQ e consumo em stream. Esta página reúne todos os headers e argumentos reconhecidos pelo broker.

## Headers de mensagem (publicação) {#message-headers-publishing}

Envie estes headers na publicação para definir o agregado, aplicar controle otimista de versão e garantir idempotência:

| Header | Tipo | Descrição |
|---|---|---|
| `x-aggregate-id` | string | Agregado ao qual o evento pertence. Obrigatório, a menos que a exchange seja declarada com `x-require-aggregate-id: false`. |
| `x-expected-version` | inteiro ≥ 0 | Checagem otimista de versão: aceita o evento somente se o agregado estiver exatamente nesta versão (que passa para `version + 1`). |
| `x-message-id` | string | Chave de idempotência para deduplicar publicações. A propriedade AMQP `message_id` também funciona. |

## Headers de entrega {#delivery-headers}

O GuaraMQ adiciona estes headers às mensagens entregues aos consumidores:

| Header | Descrição |
|---|---|
| `x-aggregate-id` | Identificador do agregado (ausente em eventos publicados sem agregado). |
| `x-event-version` | Versão do evento dentro do agregado. |
| `x-global-offset` | Offset do evento no log da exchange (por partição). |
| `x-lock-epoch` | Token de fencing no formato `(leader_epoch << 32) \| sequence`. |

## Headers da cópia de dead-letter {#dead-letter-copy-headers}

Quando um evento vai para dead-letter e é copiado para `x-dead-letter-exchange`, o GuaraMQ adiciona estes headers à cópia: `x-original-queue`, `x-original-exchange`, `x-dlq-reason`, `x-retry-count` e `x-failed-at`.

## Argumentos de exchange {#exchange-arguments}

Informe estes argumentos ao declarar uma exchange para configurar particionamento, armazenamento, compressão, retenção e deduplicação:

| Argumento | Padrão | Descrição |
|---|---|---|
| `x-partitions` | `1` | Divide a exchange em `N` logs independentes, de `1` a `256` ([Partições](partitions.html)). |
| `x-require-aggregate-id` | `true` | Quando `false`, eventos sem agregado são aceitos e processados pela via *lock-free*. |
| `x-storage-backend` | modo do broker | Backend de armazenamento da exchange: `fs_log`, `embedded_kv` ou `postgres`. |
| `x-segment-max-bytes` | `64 MiB` | Tamanho máximo de cada segmento do log. |
| `x-compression-codec` | `none` | Codec de compressão para novos lotes: `none`, `lz4` ou `zstd` ([Compressão](storage.html#compression)). |
| `x-compression-min-batch-bytes` | `4096` | Lotes menores que este tamanho em bytes não são comprimidos. |
| `x-cold-compression-codec` | `none` | Codec (`none`, `lz4` ou `zstd`) para recompressão em segundo plano de segmentos fechados antes do envio para o S3. |
| `x-cold-compression-level` | `3` | Nível de compressão Zstd para segmentos frios, de `1` a `19`. |
| `x-retention-ms` | — | Remove eventos mais antigos que este prazo em milissegundos ([Retenção](retention.html)). |
| `x-retention-bytes` | — | Mantém o tamanho total do log abaixo deste limite em bytes. |
| `x-retention-force` | `false` | Permite remover eventos expirados mesmo que alguma fila ainda precise deles. |
| `x-idempotency-window-ms` | `3600000` | Janela (em milissegundos) em que os message IDs ficam registrados para deduplicação; `0` desativa o recurso. |

Os argumentos de codec, tamanho de segmento e retenção podem ser alterados em tempo de execução via `PATCH /admin/exchanges/{name}/config`.

## Argumentos de fila {#queue-arguments}

Informe estes argumentos ao declarar uma fila para ajustar retentativas, timeout de trava, modo de despacho e comportamento da DLQ:

| Argumento | Padrão | Descrição |
|---|---|---|
| `x-max-retries` | `5` | Número de entregas antes de o evento ir para dead-letter. |
| `x-ack-timeout-ms` | `30000` | Duração da trava (em milissegundos) antes de reentregar um evento sem `ack`. |
| `x-dispatch-mode` | `dynamic` | Estratégia de distribuição entre consumidores: `dynamic` ou `sticky`. |
| `x-dead-letter-exchange` | — | Exchange que recebe uma cópia dos eventos enviados para dead-letter. |
| `x-dead-letter-routing-key` | original | Routing key usada na cópia enviada para dead-letter. |
| `x-dlq-policy` | `cascade-aggregate` | Política aplicada ao enviar um evento para dead-letter: `cascade-aggregate` ou `message-only`. |

## Argumentos de binding {#binding-arguments}

| Argumento | Descrição |
|---|---|
| `x-replay-from` | Inicia o binding a partir deste offset do log para fazer replay do histórico. |
| `x-match` | Regra de correspondência em exchanges do tipo `headers`: `all` ou `any`. |

## Argumentos de consumo {#consume-arguments}

| Argumento | Descrição |
|---|---|
| `x-stream-offset` | Lê diretamente do log da exchange a partir de `first`, `last`, `next`, um offset específico ou um timestamp ([Streams](streams.html)). |
| `x-consumer-group` | Lê o log da exchange como membro de um grupo de consumidores cuja posição é gerenciada pelo servidor. |
