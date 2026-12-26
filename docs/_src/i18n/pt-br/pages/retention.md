<!-- source: 58c655f8e27e -->
# Retenção {#retention}

Os logs crescem para sempre, a menos que você diga o contrário. A retenção apaga eventos antigos, por tempo ou por tamanho.

```python
ch.exchange_declare("metrics", "direct", durable=True, arguments={
    "x-retention-ms": 7 * 24 * 3600 * 1000,      # keep a week
    "x-retention-bytes": 50 * 1024 ** 3,          # and at most ~50 GB
})
```

Você também pode mudá-la em tempo de execução:

```bash
curl -X PATCH localhost:8080/admin/exchanges/metrics/config \
     -H 'content-type: application/json' -d '{"x-retention-ms": 86400000}'
```

## Segura por padrão {#safe-by-default}

| Argumento | Efeito |
|---|---|
| `x-retention-ms` | Apaga eventos gravados há mais tempo que isto |
| `x-retention-bytes` | Mantém o log abaixo deste tamanho (segmentos fechados) |
| `x-retention-force` | `false` (padrão): nunca apaga o que alguma fila ainda precisa. `true`: apaga mesmo assim, como no Kafka, e as filas descartam os ponteiros |

Com o padrão, um evento que ainda está pendente, em voo, esperando atrás de uma quarentena, parado numa DLQ ou ainda não lido por um [replay](queues.html) nunca é apagado. Um consumidor lento segura o log em vez de perder dados. Com `x-retention-force: true`, o limite vence: o consumidor ainda pode confirmar um evento apagado enquanto estava com ele, mas, se o evento voltar para a fila (nack, reject, timeout, conexão perdida), ele é descartado, sem nova entrega nem DLQ.

## Detalhes que importam {#details-that-matter}

- A retenção roda a cada `--retention-interval-ms` (30 s) no líder e sempre mantém o evento mais novo, para os offsets continuarem contando a partir dele.
- No `fs_log`, ela apaga segmentos inteiros (inclusive a cópia deles no S3); no `embedded_kv` e no PostgreSQL, eventos.
- As versões dos eventos apagados continuam conhecidas: o controle de versão nunca reutiliza uma versão, e o reenvio de um evento apagado continua não sendo um evento novo.
- Nos modos Raft, o corte é replicado: todas as réplicas apagam o mesmo intervalo.
- Ler abaixo do início do log pula para ele. Apagado de propósito não é perda de dados.
- O console web mostra onde cada log começa.

!!! note "Nota"
    A retenção é por tempo ou tamanho. Retenção por agregado ("manter os últimos N eventos de cada agregado") e compactação por chave ainda não existem.

Próximo: [streams e grupos de consumidores](streams.html).
