<!-- source: 09d255c98305 -->
# Exchanges são logs {#exchanges-are-logs}

No RabbitMQ, uma exchange é um roteador: ela decide para onde uma mensagem vai e a esquece. No GuaraMQ, a exchange **é dona dos dados**. Toda exchange (direct, fanout, topic ou headers) tem um log append-only, e esse log é a fonte da verdade.

## O que acontece numa publicação {#what-happens-on-publish}

1. A exchange compara o `x-expected-version` com a versão atual do agregado (se você enviou um).
2. Ela confere se isto é um reenvio de algo já gravado (veja [Publicação idempotente](idempotency.html)).
3. Ela anexa o evento ao log, agrupando até 512 publicações por `fsync` (group commit).
4. Ela roteia: as filas que combinam recebem um ponteiro para o evento, o offset dele no log.
5. Só então o publicador recebe a confirmação.

Então, quando o seu `basic.publish` é confirmado, o evento está durável. Não "em memória, gravado depois". Em disco, ou confirmado pelo quórum do cluster.

## Declarando {#declaring}

Toda exchange é durável. Como ela guarda os eventos para os quais as filas apontam, ela nunca é removida num restart nem quando o seu último binding desaparece: `durable=false` e `auto_delete=true` são aceitos (muitos clientes os enviam por padrão) e ignorados. Remova uma exchange com `exchange.delete`. Isso apaga os eventos dela, inclusive os que ainda estão pendentes em filas. Declarada de novo com o mesmo nome, ela é uma exchange nova: os offsets começam em 1 e é preciso fazer o bind das filas outra vez.

Declarar uma exchange que já existe não faz nada quando ela combina, e falha com `PRECONDITION_FAILED` (406, "inequivalent ...") quando o tipo ou um argumento difere, por exemplo um `x-partitions` ou `x-storage-backend` diferente, ou faltando. Inteiros e booleanos são comparados pelo valor, qualquer que seja a codificação usada pelo cliente.

Os argumentos que você pode mudar em tempo de execução com `PATCH /admin/exchanges/{x}/config` (codecs, `x-segment-max-bytes`, `x-retention-*`) são a exceção: uma redeclaração com outro valor mantém o atual e registra um aviso no log, então uma aplicação que redeclara as suas exchanges ao iniciar continua funcionando depois que um operador as ajustou. Para mudá-los, use o `PATCH`.

## Offsets {#offsets}

Todo evento recebe um `global_offset`: 1, 2, 3, ... por exchange. Ele nunca muda e nunca é reutilizado, nem depois que a [retenção](retention.html) apaga eventos antigos. As entregas o trazem no header `x-global-offset`, e você pode usá-lo para:

- fazer replay do histórico numa fila nova: ligue com `x-replay-from: <offset>`;
- ler a exchange diretamente como um stream, a partir de qualquer offset ou momento (veja [Streams](streams.html));
- pular para um evento no [console web](console.html).

## Versões {#versions}

Eventos com um `x-aggregate-id` recebem uma versão por agregado: 1, 2, 3, ... A exchange é a única escritora do seu log, então as versões são sempre contíguas. Publique com `x-expected-version: N` e o broker só aceita o evento se o agregado estiver na versão N agora (ele passa para N+1). É concorrência otimista, no estilo Event Sourcing, sem um banco de dados extra.

```python
ch.basic_publish("accounts", "deposit", body,
    pika.BasicProperties(headers={"x-aggregate-id": "acc-7", "x-expected-version": 41}))
```

Se outro escritor chegou à versão 42 antes, esta publicação é recusada. Leia o agregado de novo e tente outra vez.

## Lendo um agregado {#reading-an-aggregate}

O broker mantém um índice dos eventos de cada agregado, então você pode reconstruir um sem varrer o log:

```bash
curl "localhost:8080/admin/exchanges/accounts/aggregates/acc-7?from_version=1&limit=100"
```

Agregados também podem ter um snapshot (`PUT /admin/exchanges/{x}/aggregates/{id}/snapshot`): a leitura devolve o snapshot mais recente mais os eventos depois dele. Snapshots são um cache: você sempre pode reconstruí-los a partir dos eventos. Formatos de requisição e resposta: [snapshots de agregado](admin-api.html#aggregate-snapshots).

## Opções de armazenamento por exchange {#storage-options-per-exchange}

Estes são argumentos da exchange (defina-os no `exchange.declare`):

| Argumento | O que faz |
|---|---|
| `x-storage-backend` | `fs_log`, `embedded_kv` ou `postgres` para esta exchange (padrão: o modo do broker) |
| `x-segment-max-bytes` | Tamanho de cada arquivo de segmento do log (padrão 64 MiB) |
| `x-compression-codec` | `none` (padrão), `lz4` ou `zstd` para os lotes novos |
| `x-cold-compression-codec` | `none` (padrão), `lz4` ou `zstd`: recomprime os segmentos fechados em segundo plano, antes de irem para o S3 |
| `x-partitions` | Divide a exchange em N logs (veja [Partições](partitions.html)) |
| `x-retention-ms`, `x-retention-bytes` | Apaga eventos antigos (veja [Retenção](retention.html)) |

As configurações de codec e de segmento podem mudar em tempo de execução, sem downtime, com `PATCH /admin/exchanges/{name}/config`. Os eventos nunca são reescritos: um codec quente novo vale para os lotes novos, e um codec frio novo recodifica os segmentos fechados ainda no disco local (mesmos eventos, arquivos menores). Veja [Compressão](storage.html#compression).

Próximo: [filas e agregados](queues.html).
