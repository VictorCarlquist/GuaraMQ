<!-- source: 3106bb5fcb91 -->
# Integridade do log {#log-integrity}

Discos falham, arquivos são apagados por engano, um bucket S3 perde um objeto. O GuaraMQ não finge que isso não aconteceu, e também não se recusa a iniciar: ele diz o que está faltando e continua servindo o que consegue.

## Resumos de segmento {#segment-summaries}

Todo segmento fechado do `fs_log` ganha um pequeno arquivo de resumo, `{base}.sum`: offsets, número de eventos, intervalo de tempo e, por agregado, a primeira e a última versão. Os resumos ficam no disco local e no S3, ao lado do seu segmento. A inicialização e as reconstruções de índice leem só os resumos, então um log enorme no S3 nunca é baixado só para iniciar.

## O que acontece quando algo está faltando {#what-happens-when-something-is-missing}

| Na inicialização | Comportamento |
|---|---|
| Resumo faltando ou corrompido | Regenerado em segundo plano (a partir do S3 ou do segmento) |
| Cópia local de um segmento do S3 perdida | Recriada a partir do objeto no S3 |
| Segmento perdido, resumo presente | `degraded`: as versões são preservadas pelo resumo, as escritas continuam; leituras no buraco respondem `DATA_LOSS` |
| Objeto faltando no bucket | Descoberto quando o segmento é lido: `degraded`, com `object_missing` no relatório; os eventos dele são pulados e o resto é entregue |
| Segmento e resumo perdidos | `degraded` se o índice de agregados cobre o buraco; senão `writes_blocked` até um operador decidir |

`writes_blocked` existe porque, sem as versões dos eventos que faltam, o broker não consegue garantir que não vai reutilizar uma versão. Ele para em vez de adivinhar.

## Verificando e decidindo {#checking-and-deciding}

```bash
curl localhost:8080/admin/exchanges/orders/storage
curl -X POST localhost:8080/admin/exchanges/orders/storage/accept-loss
```

O primeiro mostra o estado e os intervalos perdidos. O segundo é o operador dizendo "eu sei, pode seguir": as leituras pulam o intervalo e as escritas são desbloqueadas. O estado é salvo em `lost_ranges.json` e sobrevive a restarts. Filas posicionadas num buraco pulam os eventos que faltam com um erro no log, para não travar a inicialização nem o resto da entrega.

## Num cluster {#in-a-cluster}

Uma réplica com um buraco não precisa de nada disso: ela pede para ser removida, apaga a sua cópia e volta com um snapshot novo dos outros (veja [Membros e ressincronização](membership.html)). Um objeto faltando no S3 não dispara isso: com um bucket errado na configuração, todas as réplicas se apagariam.

Métricas: `broker_exchange_lost_ranges`, `broker_exchange_writes_blocked`, `broker_exchange_summaries_pending`.
