<!-- source: 83fd1b4b8f2e -->
# Retenção {#retention}

Como as exchanges do GuaraMQ são logs append-only, elas crescem indefinidamente se você não definir uma política de retenção. A retenção remove eventos antigos automaticamente quando eles ultrapassam um limite de tempo, de tamanho ou ambos.

```python
ch.exchange_declare("metrics", "direct", durable=True, arguments={
    "x-retention-ms": 7 * 24 * 3600 * 1000,      # mantém 7 dias de eventos
    "x-retention-bytes": 50 * 1024 ** 3,          # e no máximo ~50 GB
})
```

Você também pode ajustar a retenção de uma exchange em tempo de execução pela API administrativa:

```bash
curl -X PATCH localhost:8080/admin/exchanges/metrics/config \
     -H 'content-type: application/json' -d '{"x-retention-ms": 86400000}'
```

## Segura por padrão {#safe-by-default}

| Argumento | Efeito |
|---|---|
| `x-retention-ms` | Remove eventos gravados há mais tempo que esta duração (em milissegundos) |
| `x-retention-bytes` | Mantém o log abaixo deste limite em bytes (medido sobre segmentos fechados) |
| `x-retention-force` | `false` (padrão): nunca remove eventos de que alguma fila ainda precisa. `true`: aplica o limite de qualquer forma, como no Kafka, e as filas afetadas descartam os ponteiros para os eventos removidos |

Com o comportamento padrão (`x-retention-force: false`), o GuaraMQ nunca remove um evento que ainda esteja pendente em uma fila, em processamento, aguardando atrás de uma quarentena ou parado em uma DLQ. Assim, um consumidor lento ou travado segura a limpeza do log em vez de perder dados silenciosamente. Já com `x-retention-force: true`, o limite de espaço ou tempo tem prioridade.

## Detalhes que importam {#details-that-matter}

- **Frequência e continuidade:** a retenção roda a cada `--retention-interval-ms` (30 s por padrão) no líder e sempre preserva o evento mais recente, garantindo que os offsets continuem avançando a partir dele.
- **Granularidade por storage:** no `fs_log`, a retenção apaga segmentos inteiros (incluindo a cópia deles no S3); no `embedded_kv` e no PostgreSQL, remove eventos individuais.
- **Histórico de versões preservado:** mesmo depois que eventos são apagados, suas versões continuam registradas — o controle de versão nunca reutiliza uma versão, e o reenvio de um evento já apagado continua não sendo tratado como um evento novo.
- **Poda do índice de agregados (`fs_log`):** no `fs_log`, o índice de agregados também descarta os eventos apagados, mantendo apenas a versão atual de cada agregado. Com isso, o tamanho do índice (e a fatia do page cache que ele ocupa) acompanha o log retido, e não todo o histórico já gravado. Cada execução toca apenas nos agregados presentes nos segmentos removidos. Ao subir com um diretório de dados vindo de uma versão do broker que ainda não fazia essa limpeza, o índice é higienizado uma única vez na próxima inicialização (e compactado caso bastante espaço seja liberado).
- **Consistência no cluster:** nos modos Raft, o ponto de corte é replicado para que todas as réplicas apaguem exatamente o mesmo intervalo.
- **Leituras anteriores ao início do log:** tentar ler abaixo do início atual do log avança automaticamente para o primeiro evento disponível. Remoção intencional por retenção não é tratada como perda de dados.
- **Visibilidade:** o console web exibe o offset inicial atual de cada log.

!!! note "Nota"
    A retenção hoje funciona por tempo ou tamanho. Retenção por agregado ("manter os últimos N eventos de cada agregado") e compactação por chave ainda não estão disponíveis.

Próximo: [streams e grupos de consumidores](streams.html).
