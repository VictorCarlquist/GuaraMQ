<!-- source: bac51a56ff06 -->
# Exchanges são logs {#exchanges-are-logs}

No RabbitMQ, uma exchange é um roteador sem estado: ela decide para onde a mensagem deve ir e a descarta logo em seguida. No GuaraMQ, a exchange **é dona dos dados**. Toda exchange (`direct`, `fanout`, `topic` ou `headers`) possui um log *append-only*, e esse log é a fonte única da verdade para os eventos.

## O que acontece em uma publicação {#what-happens-on-publish}

Quando um publicador envia um evento para uma exchange, o broker executa cinco etapas em sequência:

1. Se você informou `x-expected-version`, a exchange compara esse valor com a versão atual do agregado.
2. Ela verifica se a publicação é um reenvio de um evento já gravado (veja [Publicação idempotente](idempotency.html)).
3. Ela anexa o evento ao log, agrupando até 512 publicações em um único `fsync` (*group commit*).
4. Ela roteia o evento: cada fila correspondente ao roteamento recebe apenas um ponteiro leve — o offset do evento no log — sem copiar o payload.
5. Somente então o publicador recebe a confirmação.

Com isso, quando o seu `basic.publish` é confirmado, o evento já está persistido com segurança — não apenas em memória aguardando flush posterior, mas gravado em disco ou confirmado pelo quórum do cluster.

## Declarando {#declaring}

Toda exchange no GuaraMQ é durável. Como ela armazena os eventos para os quais as filas apontam, nunca é removida em uma reinicialização nem quando seu último binding é excluído. Por compatibilidade com clientes AMQP que enviam essas flags por padrão, `durable=false` e `auto_delete=true` são aceitos e ignorados. Para remover uma exchange, use `exchange.delete` explicitamente. Isso também apaga os eventos dela, inclusive os que ainda estão pendentes em filas. Se você a declarar de novo com o mesmo nome, ela será uma exchange nova: os offsets começam em 1 e é preciso refazer o binding das filas.

Redeclarações de uma exchange já existente não têm efeito (*no-op*) quando o tipo e os argumentos coincidem com a definição atual. Se o tipo ou algum argumento divergir — por exemplo, um `x-partitions` ou `x-storage-backend` diferente ou ausente —, o broker recusa a operação com `PRECONDITION_FAILED` (406, `"inequivalent ..."`). Inteiros e booleanos são comparados por valor, independentemente da codificação AMQP usada pelo cliente.

Os argumentos alteráveis em tempo de execução via `PATCH /admin/exchanges/{x}/config` (codecs, `x-segment-max-bytes` e `x-retention-*`) são a única exceção: redeclarar a exchange com valores diferentes para esses parâmetros mantém a configuração ativa e registra um aviso nos logs. Assim, aplicações que redeclaram suas exchanges na inicialização continuam funcionando normalmente mesmo depois que um operador ajustou o armazenamento ou a retenção. Para alterar essas configurações, use o endpoint `PATCH`.

## Offsets {#offsets}

Todo evento gravado em uma exchange recebe um `global_offset` crescente (`1, 2, 3, ...`), único dentro daquela exchange. Esse offset nunca muda e nunca é reutilizado, mesmo depois que a [retenção](retention.html) remove eventos antigos. Toda entrega traz esse valor no header `x-global-offset`, permitindo que você:

- faça replay do histórico em uma nova fila usando `x-replay-from: <offset>` no binding;
- leia a exchange diretamente como um stream a partir de qualquer offset ou instante no tempo (veja [Streams](streams.html));
- navegue diretamente até um evento específico no [console web](console.html).

## Versões {#versions}

Eventos que incluem `x-aggregate-id` também recebem uma versão sequencial por agregado (`1, 2, 3, ...`). Como a exchange é a única escritora do seu log, as versões são sempre contíguas, sem lacunas.

Ao publicar com `x-expected-version: N`, o broker só aceita o evento se o agregado estiver exatamente na versão `N` naquele momento (avançando-o para `N+1`). Isso oferece controle de concorrência otimista no estilo Event Sourcing diretamente no broker, sem precisar de um banco de dados auxiliar:

```python
ch.basic_publish("accounts", "deposit", body,
    pika.BasicProperties(headers={"x-aggregate-id": "acc-7", "x-expected-version": 41}))
```

Se outro escritor já tiver gravado a versão 42 antes, esta publicação é recusada. Basta reler o estado atual do agregado e tentar novamente.

## Lendo um agregado {#reading-an-aggregate}

O broker mantém um índice dedicado para os eventos de cada agregado, permitindo reconstruir o estado de um agregado sem precisar varrer o log inteiro:

```bash
curl "localhost:8080/admin/exchanges/accounts/aggregates/acc-7?from_version=1&limit=100"
```

Agregados também podem ter snapshots salvos via `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot`. Quando existe um snapshot, a leitura retorna o snapshot mais recente seguido dos eventos gravados após ele. Snapshots funcionam apenas como um cache de otimização: você sempre pode reconstruir o agregado a partir dos eventos originais. Consulte [snapshots de agregado](admin-api.html#aggregate-snapshots) para os formatos de requisição e resposta.

## Opções de armazenamento por exchange {#storage-options-per-exchange}

Configure o armazenamento de cada exchange passando estes argumentos no `exchange.declare`:

| Argumento | O que faz |
|---|---|
| `x-storage-backend` | Backend de armazenamento (`fs_log`, `embedded_kv` ou `postgres`) para esta exchange (padrão: o modo configurado no broker) |
| `x-segment-max-bytes` | Tamanho máximo de cada arquivo de segmento do log (padrão: 64 MiB) |
| `x-compression-codec` | Codec de compressão (`none` por padrão, `lz4` ou `zstd`) aplicado aos novos lotes gravados |
| `x-cold-compression-codec` | Codec de compressão (`none` por padrão, `lz4` ou `zstd`) usado para recomprimir segmentos fechados em segundo plano antes do envio ao S3 |
| `x-partitions` | Divide a exchange em `N` logs independentes (veja [Partições](partitions.html)) |
| `x-retention-ms`, `x-retention-bytes` | Remove eventos antigos automaticamente por tempo ou volume (veja [Retenção](retention.html)) |

As configurações de codec e tamanho de segmento podem ser alteradas em tempo de execução, sem downtime, pelo endpoint `PATCH /admin/exchanges/{name}/config`. Eventos já gravados nunca são modificados: alterar o codec ativo (`x-compression-codec`) passa a valer para os próximos lotes, enquanto alterar o codec frio (`x-cold-compression-codec`) recodifica em segundo plano os segmentos fechados ainda presentes no disco local, mantendo os mesmos eventos em arquivos menores. Veja [Compressão](storage.html#compression) para mais detalhes.

Próximo: [filas e agregados](queues.html).
