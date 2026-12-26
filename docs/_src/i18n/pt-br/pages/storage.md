<!-- source: 2e84d4f46ea2 -->
# Backends de armazenamento {#storage-backends}

O GuaraMQ persiste dois tipos bem distintos de dados: logs imutáveis e sequenciais de eventos (um por exchange) e estado operacional mutável (ponteiros de fila, acks, posições de grupos de consumidores e topologia do cluster). Ambos ficam atrás de um conjunto enxuto de interfaces de armazenamento, com várias implementações intercambiáveis. Você escolhe o backend padrão do broker com `--storage-backend` e, se quiser, pode sobrescrevê-lo por exchange usando `x-storage-backend`.

| Modo | Logs | Estado das filas e topologia | Indicado para |
|---|---|---|---|
| `fs_log` (padrão) | Arquivos de segmento | Arquivos WAL locais | A maioria dos cenários: rápido, simples e com suporte a tiering no S3 |
| `embedded_kv` | Banco chave-valor embutido | Mesmo banco | Muitas exchanges pequenas e backup em um único arquivo |
| `hybrid` | Arquivos de segmento | Banco chave-valor embutido | Logs volumosos combinados com alta rotatividade de filas |
| `postgres` | PostgreSQL | PostgreSQL | Times que já operam PostgreSQL em alta disponibilidade (veja [Cluster](clustering.html)) |
| `raft` | Local, replicado pelo Raft | Local, replicado pelo Raft | Clusters de 3 a 5 nós, sem banco de dados externo (veja [Raft](raft.html)) |

## fs_log {#fs_log}

No modo `fs_log`, cada exchange tem seu próprio diretório de arquivos de segmento sequenciais (64 MiB por padrão, configurável via `x-segment-max-bytes`). As escritas são agrupadas em lotes protegidos por checksums CRC32 e acompanhadas por um índice de offsets. Sempre que um segmento enche e é fechado, o GuaraMQ grava um arquivo de resumo (`.sum`) compacto que acelera a inicialização e alimenta as [verificações de integridade](integrity.html).

- **Compressão**: desabilitada por padrão. `x-compression-codec` comprime lotes no momento da escrita, enquanto `x-cold-compression-codec` recomprime segmentos já fechados em segundo plano. Veja [Compressão](#compression).
- **Tiering no S3**: ao configurar `--s3-endpoint` e as credenciais correspondentes, os segmentos fechados são enviados para o S3 (com validação de checksum) e apenas os `--tiering-keep-local-segments` mais recentes permanecem no disco local. Os segmentos sobem exatamente como estão no disco — sem compressão, a menos que um codec esteja configurado. Veja [Tiering no S3](#s3-tiering).
- **Segurança contra quedas**: qualquer escrita incompleta no final do segmento ativo é truncada automaticamente na inicialização; nenhuma mensagem que já recebeu publisher confirm é perdida.

### Onde um segmento vive {#where-a-segment-lives}

Abaixo há uma visão de componentes [C4](https://c4model.com/) de uma exchange no `fs_log`, mostrando quais componentes gravam, comprimem, enviam e leem seus segmentos. Clique em qualquer caixa para ver seu papel, use os seletores para comparar a configuração padrão com um codec frio ou sem S3 e clique em **Ver a vida de um segmento** para acompanhar o ciclo completo de um segmento passo a passo.

<div class="arch" id="segments"><noscript>Este diagrama precisa de JavaScript. Os mesmos passos estão descritos em <a href="#compression">Compressão</a> e <a href="#s3-tiering">Tiering no S3</a> abaixo.</noscript></div>
<script src="assets/segments.js"></script>

Em resumo: as publicações chegam e são gravadas em lotes no segmento ativo, que fecha ao atingir `x-segment-max-bytes`. Tudo o que acontece depois roda na rodada periódica em segundo plano (`--cold-compaction-interval-ms`, 30 s por padrão): a recompressão depende de `x-cold-compression-codec`, e o tiering depende do S3. Quando algum leitor precisa de eventos de um segmento que já está no S3, o GuaraMQ busca os dados sob demanda sem recriar o arquivo `.log` local.

### Compressão {#compression}

Os dois codecs vêm configurados como `none` por padrão, ou seja, os lotes são gravados em disco — e enviados para o S3 — exatamente como foram publicados (envolvidos apenas por um pequeno frame com offsets e CRC32). Você pode ativar compressão em dois momentos distintos do ciclo de vida do segmento:

| Argumento | Quando roda | O que comprime | Padrão |
|---|---|---|---|
| `x-compression-codec` (quente) | Na hora em que o lote é gravado | O lote inteiro, desde que tenha pelo menos `x-compression-min-batch-bytes` | `none`, 4096 bytes |
| `x-cold-compression-codec` (frio) | Em segundo plano, depois que o segmento fecha | Cada lote do segmento fechado, recomprimido | `none` |
| `x-cold-compression-level` | Ambos | Nível de compressão do Zstd, de 1 a 19 (o codec frio sempre usa no mínimo 3) | 3 |

Os valores válidos para os codecs são `none`, `lz4` e `zstd`. Defina-os ao declarar a exchange:

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={
    "x-compression-codec": "lz4",        # rápido e leve no caminho de publicação
    "x-cold-compression-codec": "zstd",  # taxa maior, recomprimido em segundo plano
})
```

**Um lote é tudo o que a exchange confirma em um único `fsync`** — até 512 publicações combinadas via group commit. O tamanho de cada lote depende de como seus publicadores enviam mensagens, e não de uma flag do broker:

- Um publicador que aguarda cada confirmação antes de enviar a próxima mensagem gera lotes de um único evento. Abaixo de 4096 bytes, o codec quente pula a compressão: comprimir poucas centenas de bytes consome CPU sem trazer ganho real de espaço.
- Vários publicadores concorrentes — ou um único publicador enviando em pipeline e tratando confirmações de forma assíncrona — formam lotes grandes, onde a compressão faz toda a diferença.

Como o índice de offsets aponta diretamente para as fronteiras de cada lote, o codec frio preserva os lotes existentes e recomprime cada um separadamente. Por isso, lotes muito pequenos também aproveitam menos a compressão fria.

Medido com 12.000 eventos JSON de pedidos com cerca de 271 bytes cada (bytes armazenados por evento, incluindo o frame):

| Publicador | none | `lz4` quente | `zstd` quente | `zstd` frio |
|---|---|---|---|---|
| Espera cada confirmação (1 evento por lote) | 357 B | 357 B | 357 B | 292 B |
| Publica em pipeline (lotes grandes) | 336 B | 97 B | 60 B | 64 B |

A conclusão é direta:

- Com lotes de um único evento, apenas o codec frio economiza espaço — e de forma modesta.
- Com tráfego em pipeline e lotes grandes, o Zstd quente e o frio chegam a taxas parecidas. A escolha é onde você prefere gastar CPU: na hora da publicação (quente) ou de forma assíncrona em segundo plano (frio).

**O que `x-segment-max-bytes` mede.** Um segmento fecha quando o seu tamanho em disco *depois* do codec quente ultrapassaria `x-segment-max-bytes`. Com um codec quente ativo, o segmento continua fechando perto de 64 MiB em disco — apenas com mais eventos empacotados ali dentro. Somente o codec frio encolhe um segmento já fechado, reduzindo também o tamanho do objeto no S3 e de todos os downloads futuros.

**Trocando codecs em tempo de execução.** Cada lote grava o próprio codec no cabeçalho, então você pode alterar codecs sem reiniciar o broker via `PATCH /admin/exchanges/{x}/config` mantendo lotes antigos totalmente legíveis:

```bash
curl -X PATCH localhost:8080/admin/exchanges/orders/config \
  -H 'Content-Type: application/json' -d '{"x-cold-compression-codec": "zstd"}'
```

Um novo codec quente passa a valer imediatamente para os próximos lotes. Um novo codec frio se aplica aos segmentos fechados que ainda estão no disco local; segmentos que já subiram para o S3 permanecem como foram enviados.

### Tiering no S3 {#s3-tiering}

Para descarregar segmentos históricos em object storage, inicie o broker com `--s3-endpoint`, `--s3-bucket`, `--s3-access-key` e `--s3-secret-key`. A cada rodada em segundo plano (definida por `--cold-compaction-interval-ms`), o broker:

1. Recomprime segmentos fechados usando o codec frio, se a exchange tiver um configurado.
2. Envia os segmentos fechados mais antigos que os `--tiering-keep-local-segments` mais recentes (4 por padrão): o `.log`, o `.idx` e o `.sum`, conferindo tamanho e CRC32 após cada upload. Quando há codec frio configurado, o segmento aguarda a recompressão primeiro para que o S3 nunca receba a versão sem compressão.
3. Grava um marcador `.s3` local e só então remove o `.log` e o `.idx` do disco local. O `.sum` permanece local para que o broker consiga inicializar sem baixar nada do S3.

Com o tempo, o diretório de uma exchange com tiering fica assim:

```
data/exchanges/orders/segments/
  00000000000000000001.sum   # resumo, mantido localmente
  00000000000000000001.s3    # marcador: enviado ao S3 ("<crc32> <bytes> <key prefix>")
  00000000000000000001.cold  # recomprimido (apenas com codec frio)
  ...
  00000000000000214012.log   # segmentos fechados mais recentes, ainda locais
  00000000000000214012.idx
  00000000000000268544.log   # segmento ativo
```

**Cada rodada processa no máximo 4 segmentos por broker** (ou por grupo Raft no Multi-Raft), somando todas as exchanges. Recompressão e upload contam como etapas separadas. Com os padrões (segmentos de 64 MiB e rodadas de 30 s), os uploads acompanham cerca de 8 MiB/s de log novo — ou cerca de metade disso com codec frio, já que cada segmento exige duas etapas. Se o broker escreve acima dessa taxa, segmentos fechados vão se acumular no disco local; nesse caso, reduza `--cold-compaction-interval-ms`.

**Definir `--cold-compaction-interval-ms 0` desabilita toda a rodada**: não há recompressão fria nem uploads para o S3. Mesmo com o S3 configurado, todos os segmentos permanecem no disco local.

**Qualquer storage compatível com S3 funciona.** O cliente assina as requisições com AWS Signature V4 e usa URLs no formato path-style (`<endpoint>/<bucket>/<key>`), compatível com AWS S3, MinIO, Cloudflare R2 e similares. O broker cria o bucket se ele não existir. Para um bucket criado previamente, as credenciais precisam de `s3:GetObject`, `s3:PutObject` e `s3:DeleteObject` nos objetos dele. Inclua `s3:ListBucket` no bucket se puder: sem ela, a AWS responde 403 em vez de 404 para um objeto que não existe, e o broker não consegue diferenciar um objeto perdido de uma leitura recusada. No Google Cloud Storage, use a API XML com uma chave HMAC:

```bash
guaramq --s3-endpoint https://storage.googleapis.com --s3-region auto \
  --s3-bucket meu-bucket --s3-access-key GOOG1E... --s3-secret-key ...
```

Crie o bucket antes e conceda à service account da chave HMAC o papel `roles/storage.objectAdmin` nele. Atenção: a política de organização `constraints/storage.restrictAuthTypes` pode bloquear chaves HMAC.

**Brokers e nós Raft podem dividir um bucket.** Cada cópia de um log envia para o seu próprio prefixo, `{exchange}/{id do log}/`, em que o id é aleatório e fica no diretório de dados da exchange. Num cluster Raft, cada nó envia a sua própria cópia, então o S3 guarda uma por nó. Um segundo broker iniciado com uma cópia do diretório de dados repetiria os ids: use outro bucket para ele.

**Atualizando da 0.3.1 ou anterior.** Essas versões davam aos objetos o nome `{exchange}/{base}.log`, igual para todos os nós e brokers. Os segmentos que já estão no S3 continuam legíveis lá, e os novos usam os nomes novos. **Não é possível voltar depois que a versão nova enviou um segmento**: a 0.3.1 o procura pelo nome antigo. Para manter essa opção por um tempo, inicie a versão nova com `--cold-compaction-interval-ms 0`.

#### Quando o S3 está fora do ar {#when-s3-is-down}

- **A publicação continua.** Os segmentos fechados ficam no disco local até serem enviados.
- **As entregas esperam.** Um evento que só está no S3 é tentado de novo a cada poucos segundos. Isso não conta como tentativa de entrega, então nada vai para a [fila de dead letters](dead-letters.html) por causa disso. As outras filas não ficam presas, e os replays continuam de onde pararam.
- **O broker inicia.** Uma fila acumulada que está no S3 é lida quando o S3 volta. Até lá, a contagem de mensagens da fila é uma estimativa.
- **As exclusões ficam guardadas.** Os objetos que a retenção ou uma exchange apagada deixam para trás são listados em `exchanges/.s3-deletes/` e apagados depois, também após um restart.

Uma requisição que fica 10 segundos sem resposta (60 num upload) é abandonada, e o S3 não é chamado pelos 10 segundos seguintes.

### Lendo o histórico no S3 {#reading-tiered-history}

Entregas de fila, replays com `x-replay-from`, leituras de agregado e o console web consultam eventos por offset. Ler um segmento que está no S3 nunca o regrava no disco como arquivo `.log` permanente. Independentemente do volume de leitura, o disco local mantém apenas os `--tiering-keep-local-segments` segmentos mais recentes mais o cache frio abaixo (limitado a `--tiering-cache-bytes`). Para isso, o GuaraMQ escolhe uma de duas estratégias conforme o tamanho da leitura:

| Leitura | Exemplo | O que é buscado no S3 |
|---|---|---|
| Leitura pontual (16 eventos ou menos) | Uma entrega de fila (que lê um único evento pelo offset) ou uma consulta de agregado pela API ou pelo console | Apenas os lotes necessários, em um único range request. O `.idx` do segmento informa os offsets em bytes (baixado uma vez e mantido em memória, até 64 MiB no total) |
| Leitura maior | Páginas varridas por um replay com `x-replay-from`, backlog de fila paginado em disco ou backup | O segmento inteiro, baixado uma única vez para o cache frio |

**O cache frio** guarda segmentos inteiros baixados para que múltiplos leitores percorrendo o mesmo histórico não precisem baixá-lo repetidamente. Ele é compartilhado por todas as exchanges do broker e limitado por `--tiering-cache-bytes` (512 MiB por padrão), descartando primeiro os segmentos menos usados recentemente (LRU). Os segmentos em cache ficam em arquivos temporários desvinculados (unlinked) assim que são criados: o descritor aberto mantém o arquivo legível, o espaço em disco volta assim que o cache e o último leitor liberam o handle, e uma eventual queda não deixa arquivos órfãos para trás. Quando o uso do disco chega a 5 pontos percentuais de `--disk-circuit-breaker-pct`, o cache passa a reter apenas o último segmento baixado, reduzindo ao mínimo o consumo de disco durante leituras históricas.

**Leituras pontuais repetidas promovem o segmento para o cache frio.** Depois de 8 leituras pontuais no mesmo segmento no S3, a próxima leitura baixa o segmento inteiro para o cache. Isso evita que um consumidor percorrendo o histórico antigo evento por evento dispare uma requisição ao S3 para cada mensagem.

**Todo download tem integridade verificada.** Um segmento inteiro é baixado em range requests de 4 MiB e validado contra o CRC32 gravado no marcador `.s3` local. Já uma leitura pontual por range valida o CRC32 de cada lote retornado.

**`--replay-io-limit-mbps` também limita leituras do S3.** Além de controlar a velocidade de replays locais, essa opção limita a taxa total de download do S3 compartilhada entre todos os leitores simultâneos.

Para dar uma ideia prática: buscar os 3 eventos mais recentes de um agregado espalhado por segmentos antigos transfere apenas alguns KB por segmento onde esse agregado aparece. Já fazer replay de 10 GiB de histórico no S3 com os padrões baixa cada segmento de 64 MiB uma única vez e quase nunca ultrapassa 512 MiB em disco ao mesmo tempo.

Acompanhe o comportamento do cache pelas métricas `broker_tiering_*` (veja [Monitoramento](monitoring.html)). Ao reconstruir arquivos `.sum` ou o índice de agregados na inicialização, o GuaraMQ lê segmentos do S3 usando o mesmo mecanismo de arquivos temporários desvinculados, um segmento por vez, sem passar pelo cache frio.

A política de retenção remove segmentos inteiros expirados, apagando também suas cópias no S3 (veja [Retenção](retention.html)).

### Lotes em memória {#batches-in-memory}

Os logs das exchanges armazenam eventos em lotes — frequentemente centenas ou milhares de eventos por escrita sob carga — enquanto as filas entregam um evento por vez. Sem um cache em memória, cada entrega precisaria reler, validar e descomprimir do disco o lote inteiro repetidas vezes.

**Lotes recentes permanecem em memória, já descomprimidos.** Todo append guarda no cache o lote que acabou de gravar, permitindo que consumidores acompanhando o tráfego ao vivo nunca toquem o disco. Quando uma leitura precisa buscar um lote mais antigo no disco, ela também o coloca no cache para que as entregas seguintes daquele mesmo lote sejam atendidas direto da RAM. Todos os eventos de um lote compartilham o mesmo buffer: entregar um evento envia apenas um slice desse buffer direto para o socket, sem copiar o payload.

**`--batch-cache-bytes` (64 MiB por padrão) limita o cache no broker inteiro**, compartilhado por todas as exchanges com descarte dos lotes menos usados recentemente (LRU). Qualquer lote maior que um quarto do orçamento não entra no cache. Definir o valor como `0` desabilita o cache, fazendo com que toda leitura vá direto aos arquivos de log.

Como o log em disco é a fonte de verdade, perder o cache em uma reinicialização não afeta a durabilidade. Monitore a eficiência dele com as métricas `broker_batch_cache_*` (veja [Monitoramento](monitoring.html)): um número de hits muito abaixo do total de entregas indica que os consumidores estão lendo histórico antigo ou que o orçamento do cache está pequeno para as exchanges ativas.

### Escritas, leituras ao vivo e histórico {#writes-live-reads-and-history}

Um replay de histórico sem controle lê tão rápido quanto o disco e a CPU permitirem. Sem isolamento, algumas dezenas de replays simultâneos conseguem saturar a CPU e as threads de I/O de que a publicação ao vivo depende. Para proteger a latência de publicação, o GuaraMQ separa o trabalho de armazenamento em três faixas independentes:

| Faixa | O que roda nela | Limite de concorrência |
|---|---|---|
| Escritas | Appends e `fsync`s do log, WAL das filas, snapshots e truncamento (o log compartilhado do Raft tem sua própria thread de escrita) | Threads dedicadas criadas sob demanda, até `--io-write-threads` (512). Nunca compartilhadas com leituras |
| Leituras de ponta | Leituras no segmento ativo ou no segmento fechado mais recente: entregas de filas em dia, consultas de idempotência na publicação e leituras de agregado de até 16 eventos | Até `--io-tail-reads` (128) leituras simultâneas |
| Leituras históricas | Todo o restante: replays com `x-replay-from` e suas entregas, backlog de filas atrasadas, segmentos no S3 (incluindo downloads), leituras maiores de agregado e a rodada de compactação fria | Até `--io-historical-reads` (1 a cada 4 CPUs, mínimo 1) leituras simultâneas |

**Toda leitura obtém uma permissão na sua faixa** por ordem de chegada (FIFO) e a mantém durante aquela operação. Em uma tempestade de replays, as leituras históricas formam fila dentro da faixa histórica enquanto escritas e entregas ao vivo seguem normalmente. Os replays ficam mais lentos, mas a publicação continua responsiva. Definir qualquer faixa de leitura como `0` remove o seu limite.

**Os limites valem para o broker inteiro.** Todas as exchanges — e todos os grupos Raft em um nó Multi-Raft — compartilham os mesmos pools. A contagem de CPUs respeita o limite de CPU do contêiner: um pod limitado a 2 CPUs recebe por padrão 1 leitura histórica simultânea.

**`--replay-io-limit-mbps` continua atuando em conjunto com as faixas.** As faixas limitam a *concorrência* (quantas leituras históricas rodam ao mesmo tempo), enquanto o throttle limita a *vazão* (bytes por segundo). Combine ambos quando a largura de banda do disco for o gargalo.

Acompanhe a pressão em cada faixa com as métricas `broker_storage_*` (veja [Monitoramento](monitoring.html)). Ver `broker_storage_reads_waiting{lane="historical"}` acima de zero significa que os replays estão aguardando na fila — exatamente o papel da faixa. Já se o mesmo indicador subir na faixa `tail`, as entregas ao vivo estão esperando e vale aumentar `--io-tail-reads`.

Como referência prática, em um notebook de 12 threads publicando eventos de 1 KiB com confirmação, 64 consumidores fazendo replay de 550 mil eventos derrubavam a publicação de 82 mil para 5 mil eventos/s (com p99 em 250 ms) antes das faixas de I/O. Com as faixas e os padrões ativos (3 leituras históricas nessa máquina), a publicação se manteve em cerca de 47 mil eventos/s com p99 de 37 ms; reduzindo `--io-historical-reads` para `1`, subiu para 66 mil eventos/s. Os replays absorvem a diferença, entregando cerca de 1,2 mil eventos/s somados em vez de 4,5 mil (veja `bench/replay_storm.py`).

## Misturando backends {#mixing-backends}

No modo de nó único, você não precisa usar o mesmo backend em todo o broker — cada exchange pode escolher o seu:

```python
ch.exchange_declare("audit", "direct", durable=True, arguments={"x-storage-backend": "postgres"})
```

Usar `postgres` em uma exchange específica exige iniciar o broker com `--postgres-url`.

## Disco cheio {#disk-full}

Quando o uso do disco local ultrapassa `--disk-circuit-breaker-pct` (85% por padrão), o GuaraMQ recusa novas publicações até que haja espaço livre novamente. Melhor um erro explícito do que um log corrompido ;)
