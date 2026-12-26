<!-- source: 8c59c0e8986d -->
# Integridade do log {#log-integrity}

Discos falham, arquivos podem ser apagados por engano e até buckets no S3 podem perder um objeto. Em vez de ignorar silenciosamente o problema — ou se recusar a iniciar o broker inteiro —, o GuaraMQ identifica exatamente o que está faltando, protege a integridade das versões quando necessário e continua atendendo tudo o que ainda está íntegro.

## Resumos de segmento {#segment-summaries}

Todo segmento fechado no `fs_log` recebe um arquivo compacto de resumo chamado `{base}.sum`. Esse arquivo registra o intervalo de offsets, a quantidade de eventos, a janela de tempo e, para cada agregado presente no segmento, a primeira e a última versão.

Os resumos ficam armazenados tanto no disco local quanto no S3, lado a lado com o respectivo segmento. Como a inicialização e as reconstruções de índice leem apenas esses resumos, um broker com um log extenso em tiering no S3 nunca precisa baixar segmentos históricos apenas para iniciar.

## O que acontece quando há perda de dados {#what-happens-when-something-is-missing}

Ao iniciar e detectar um arquivo ausente ou corrompido, o comportamento do broker depende de quais metadados permaneceram íntegros:

| Cenário na inicialização | Comportamento |
|---|---|
| Resumo ausente ou corrompido | Regenerado em segundo plano a partir do S3 ou do segmento local |
| Cópia local de um segmento do S3 perdida | Recriada automaticamente a partir do objeto no S3 |
| Segmento perdido, resumo presente | `degraded`: as versões dos agregados são preservadas pelo resumo e as escritas continuam; leituras dentro da lacuna retornam `DATA_LOSS` |
| Segmento e resumo perdidos | `degraded` se o índice de agregados cobrir a lacuna; caso contrário, `writes_blocked` até que um operador decida |
| Objeto ausente no bucket | Detectado quando o segmento é lido: `degraded`, com `object_missing` no relatório; os eventos dele são pulados e o restante é entregue |

O estado `writes_blocked` existe para garantir a monotonicidade das versões por agregado: sem o registro das versões dos eventos ausentes, o broker não pode assegurar que uma nova publicação não vá reutilizar uma versão anterior. Em vez de arriscar, ele interrompe as escritas nessa exchange até que um operador intervenha.

## Inspecionando e decidindo o próximo passo {#checking-and-deciding}

Use a API administrativa para inspecionar a integridade do armazenamento de uma exchange e, depois de avaliar o impacto, aceitar explicitamente a perda do intervalo:

```bash
curl localhost:8080/admin/exchanges/orders/storage
curl -X POST localhost:8080/admin/exchanges/orders/storage/accept-loss
```

- `GET /admin/exchanges/orders/storage` mostra o estado atual da exchange e lista os intervalos de offsets perdidos.
- `POST /admin/exchanges/orders/storage/accept-loss` informa ao broker que o operador está ciente da lacuna e deseja prosseguir: as leituras passam a ignorar o intervalo perdido e as escritas são desbloqueadas.

Essa decisão é gravada em `lost_ranges.json` e persiste entre reinicializações. Filas cujo cursor esteja posicionado dentro de uma lacuna registram um erro no log e pulam os eventos ausentes, evitando travar a inicialização ou o restante das entregas.

## Em um cluster {#in-a-cluster}

Em um cluster Raft ou Multi-Raft, uma réplica com uma lacuna no log não precisa dessa intervenção manual: ela solicita sua remoção do grupo, limpa a cópia local danificada e retorna ao cluster baixando um snapshot íntegro dos demais nós (veja [Membros e ressincronização](membership.html)). Um objeto ausente no S3 não dispara isso: com um bucket errado na configuração, todas as réplicas se apagariam.

Você pode monitorar a integridade do armazenamento no Prometheus pelas métricas `broker_exchange_lost_ranges`, `broker_exchange_writes_blocked` e `broker_exchange_summaries_pending`.
