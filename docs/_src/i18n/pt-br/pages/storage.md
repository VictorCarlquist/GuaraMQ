<!-- source: a10986b8fd6c -->
# Backends de armazenamento {#storage-backends}

Logs, estado das filas e topologia ficam atrás de um pequeno conjunto de interfaces de armazenamento, com várias implementações. Escolha uma para o broker inteiro com `--storage-backend` e, se quiser, sobrescreva por exchange com `x-storage-backend`.

| Modo | Logs | Estado das filas e topologia | Bom para |
|---|---|---|---|
| `fs_log` (padrão) | Arquivos de segmento | Arquivos de WAL locais | A maioria dos casos: rápido, simples, tiering no S3 |
| `embedded_kv` | Banco chave-valor embutido | O mesmo banco | Muitas exchanges pequenas, um arquivo para fazer backup |
| `hybrid` | Arquivos de segmento | Banco chave-valor embutido | Logs grandes com muita rotatividade de filas |
| `postgres` | PostgreSQL | PostgreSQL | Times que já rodam PostgreSQL em HA (veja [Cluster](clustering.html)) |
| `raft` | Local, replicado pelo Raft | Local, replicado pelo Raft | 3 a 5 nós, sem banco externo (veja [Raft](raft.html)) |

## fs_log {#fs_log}

Cada exchange ganha um diretório de arquivos de segmento (64 MiB por padrão, `x-segment-max-bytes`). As escritas são agrupadas em lotes com checksums CRC32 e um índice de offsets, e todo segmento fechado ganha um pequeno arquivo de resumo usado na inicialização e nas [verificações de integridade](integrity.html).

- **Compressão**: desligada por padrão. `x-compression-codec` comprime os lotes à medida que são gravados, `x-cold-compression-codec` recomprime os segmentos fechados em segundo plano. Veja [Compressão](#compression).
- **Tiering no S3**: com `--s3-endpoint` e companhia, os segmentos fechados vão para o S3 (com checksum verificado) e só os `--tiering-keep-local-segments` mais novos ficam no disco local. Os segmentos sobem como estão no disco: sem compressão, a menos que um codec esteja definido. Veja [Tiering no S3](#s3-tiering).
- **Segurança contra quedas**: uma escrita incompleta no fim do segmento ativo é truncada na inicialização; nada confirmado se perde.

### Onde um segmento vive {#where-a-segment-lives}

Uma visão de componentes [C4](https://c4model.com/) de uma exchange no `fs_log`: o que grava, comprime, envia e lê os seus segmentos. Clique numa caixa para ler sobre ela, use os seletores para comparar o padrão com um codec frio ou sem S3, e aperte **Ver a vida de um segmento** para a visão dinâmica: a vida de um segmento, passo a passo.

<div class="arch" id="segments"><noscript>Este diagrama precisa de JavaScript. Os mesmos passos estão descritos em <a href="#compression">Compressão</a> e <a href="#s3-tiering">Tiering no S3</a> abaixo.</noscript></div>
<script src="assets/segments.js"></script>

Em resumo: as publicações são gravadas em lotes no segmento ativo, que fecha em `x-segment-max-bytes`. Tudo depois disso acontece na rodada em segundo plano (`--cold-compaction-interval-ms`, 30 s por padrão): a recompressão precisa de `x-cold-compression-codec`, e os uploads precisam do S3. Leituras de segmentos que estão no S3 os buscam lá sob demanda, sem gravá-los de volta como arquivos de segmento.

### Compressão {#compression}

Os dois codecs são `none` por padrão: os lotes são gravados, e enviados ao S3, como foram publicados (mais um pequeno frame com offsets e um CRC32). Há dois codecs, aplicados em momentos diferentes:

| Argumento | Quando | O que comprime | Padrão |
|---|---|---|---|
| `x-compression-codec` (quente) | Quando o lote é gravado | O lote inteiro, se tiver pelo menos `x-compression-min-batch-bytes` | `none`, 4096 bytes |
| `x-cold-compression-codec` (frio) | Em segundo plano, depois que o segmento é fechado | Cada lote do segmento fechado, de novo | `none` |
| `x-cold-compression-level` | Os dois | O nível do Zstd, de 1 a 19 (o codec frio usa no mínimo 3) | 3 |

Cada codec é `none`, `lz4` ou `zstd`. Defina-os na declaração:

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={
    "x-compression-codec": "lz4",        # cheap, on the publish path
    "x-cold-compression-codec": "zstd",  # smaller, in the background
})
```

**Um lote é o que a exchange grava num `fsync`**: até 512 publicações (group commit). O tamanho dele depende dos seus publicadores, não de uma configuração:

- Um publicador que espera cada confirmação antes de enviar a próxima grava um evento por lote. Abaixo de 4096 bytes, o codec quente pula o lote: comprimir algumas centenas de bytes custa CPU e não economiza quase nada.
- Vários publicadores concorrentes, ou um que continua publicando e trata as confirmações de forma assíncrona, enchem os lotes.

O codec frio mantém os lotes como estão (o índice de offsets aponta para lotes), então ele também comprime cada lote separadamente: também ganha menos com lotes pequenos.

Medido com 12.000 eventos JSON de pedidos de cerca de 271 bytes cada (bytes guardados por evento, frames incluídos):

| Publicador | none | `lz4` quente | `zstd` quente | `zstd` frio |
|---|---|---|---|---|
| Espera cada confirmação (1 evento por lote) | 357 B | 357 B | 357 B | 292 B |
| Publica em pipeline (lotes grandes) | 336 B | 97 B | 60 B | 64 B |

Então:

- Com lotes de um evento, só o codec frio ajuda, e só um pouco.
- Com lotes grandes, o Zstd quente e o frio ficam próximos. O codec quente gasta CPU no caminho da publicação, o frio em segundo plano.

**O que `x-segment-max-bytes` mede.** Um segmento é fechado quando os seus bytes em disco, depois do codec quente, passariam de `x-segment-max-bytes`. Com um codec quente, um segmento continua fechando em cerca de 64 MiB, só que com mais eventos dentro. Só o codec frio deixa um segmento fechado menor, e com ele o objeto no S3 e cada download dele.

**Mudando os codecs.** Cada lote registra o próprio codec, então os codecs podem mudar em tempo de execução (`PATCH /admin/exchanges/{x}/config`) e os lotes antigos continuam legíveis:

```bash
curl -X PATCH localhost:8080/admin/exchanges/orders/config \
  -H 'Content-Type: application/json' -d '{"x-cold-compression-codec": "zstd"}'
```

Um codec quente novo vale para os lotes novos. Um codec frio novo vale para os segmentos fechados ainda no disco local; os segmentos que já estão no S3 ficam como foram enviados.

### Tiering no S3 {#s3-tiering}

Inicie o broker com `--s3-endpoint`, `--s3-bucket`, `--s3-access-key` e `--s3-secret-key`. Então cada rodada em segundo plano, a cada `--cold-compaction-interval-ms`:

1. Recomprime os segmentos fechados com o codec frio, se a exchange tiver um.
2. Envia os segmentos fechados mais antigos que os `--tiering-keep-local-segments` (4) mais novos: o `.log`, o seu `.idx` e o seu `.sum`, cada um conferido por tamanho e CRC32 depois do upload. Com um codec frio, um segmento espera até ser recomprimido, então o S3 nunca recebe a versão sem compressão.
3. Grava um marcador `.s3` e só então apaga o `.log` e o `.idx` locais. O `.sum` fica, então o broker inicia sem baixar nada.

Depois de um tempo, uma exchange com tiering fica assim no disco:

```
data/exchanges/orders/segments/
  00000000000000000001.sum   # summary, kept locally
  00000000000000000001.s3    # marker: uploaded ("<crc32> <bytes> <key prefix>")
  00000000000000000001.cold  # recompressed (cold codec only)
  ...
  00000000000000214012.log   # newest closed segments, still local
  00000000000000214012.idx
  00000000000000268544.log   # active segment
```

**Cada rodada processa no máximo 4 segmentos por broker** (por grupo Raft no Multi-Raft), somando todas as exchanges. Uma recompressão e um upload contam separadamente. Com os padrões (segmentos de 64 MiB, rodadas de 30 s), os uploads acompanham cerca de 8 MiB/s de log novo, e cerca de metade disso com um codec frio, já que cada segmento custa dois passos. Um broker que grava mais rápido acumula segmentos fechados no disco local; para ele, diminua `--cold-compaction-interval-ms`.

**`--cold-compaction-interval-ms 0` desliga a rodada inteira**: sem recompressão e sem uploads. Com o S3 configurado, os segmentos ficam então locais.

**Qualquer storage compatível com S3 funciona**: o cliente assina com AWS Signature V4 e usa URLs path-style (`<endpoint>/<bucket>/<chave>`), então AWS S3, MinIO, Cloudflare R2 e outros storages que aceitam os dois funcionam. O broker cria o bucket se ele estiver faltando. Para um bucket criado antes, a chave precisa de `s3:GetObject`, `s3:PutObject` e `s3:DeleteObject` nos objetos dele. Inclua `s3:ListBucket` no bucket se puder: sem ela, a AWS responde 403 em vez de 404 para um objeto que não existe, então o broker não consegue diferenciar um objeto perdido de uma leitura recusada. Para o Google Cloud Storage, use a API XML dele com uma chave HMAC:

```bash
guaramq --s3-endpoint https://storage.googleapis.com --s3-region auto \
  --s3-bucket meu-bucket --s3-access-key GOOG1E... --s3-secret-key ...
```

Crie o bucket antes e dê à service account da chave HMAC o papel `roles/storage.objectAdmin` nele. Uma política de organização `constraints/storage.restrictAuthTypes` pode bloquear chaves HMAC.

**Brokers e nós Raft podem dividir um bucket.** Cada cópia de um log envia para o seu próprio prefixo, `{exchange}/{id do log}/`, em que o id é aleatório e fica no diretório de dados da exchange. Num cluster Raft, cada nó envia a sua própria cópia, então o S3 guarda uma por nó. Um segundo broker iniciado com uma cópia do diretório de dados repetiria os ids: use outro bucket para ele.

**Atualizando da 0.3.1 ou anterior.** Essas versões davam aos objetos o nome `{exchange}/{base}.log`, igual para todos os nós e brokers. Os segmentos que já estão no S3 continuam legíveis lá, e os novos usam os nomes novos. **Não é possível voltar depois que a versão nova enviou um segmento**: a 0.3.1 o procura pelo nome antigo. Para manter essa opção por um tempo, inicie a versão nova com `--cold-compaction-interval-ms 0`.

#### Quando o S3 está fora do ar {#when-s3-is-down}

- **A publicação continua.** Os segmentos fechados ficam no disco local até serem enviados.
- **As entregas esperam.** Um evento que só está no S3 é tentado de novo a cada poucos segundos. Isso não conta como tentativa de entrega, então nada vai para a [fila de dead letters](dead-letters.html) por causa disso. As outras filas não ficam presas, e os replays continuam de onde pararam.
- **O broker inicia.** Uma fila acumulada que está no S3 é lida quando o S3 volta. Até lá, a contagem de mensagens da fila é uma estimativa.
- **As exclusões ficam guardadas.** Os objetos que a retenção ou uma exchange apagada deixam para trás são listados em `exchanges/.s3-deletes/` e apagados depois, também após um restart.

Uma requisição que fica 10 segundos sem resposta (60 num upload) é abandonada, e o S3 não é chamado pelos 10 segundos seguintes.

### Lendo o histórico no S3 {#reading-tiered-history}

A entrega das filas, `x-replay-from`, as leituras de agregado e o console leem eventos por offset. Num segmento que está no S3, uma leitura nunca grava o segmento de volta como arquivo `.log`. Seja qual for a leitura, o disco local guarda os `--tiering-keep-local-segments` segmentos mais novos mais o cache frio abaixo, no máximo `--tiering-cache-bytes`. Em vez disso, a leitura segue um de dois caminhos, conforme o tamanho:

| Leitura | Exemplo | O que vem do S3 |
|---|---|---|
| Leitura pontual: 16 eventos ou menos | Uma entrega de fila (cada uma lê o seu evento pelo offset), uma leitura de agregado pela API ou pelo console | Só os lotes de que ela precisa, com um range request. O `.idx` do segmento dá a posição deles (ele é baixado uma vez e mantido em memória, no máximo 64 MiB) |
| Leitura maior | As páginas lidas por um replay com `x-replay-from` ou pelo backlog de uma fila que saiu da memória, um backup | O segmento inteiro, uma vez, para o cache frio |

**O cache frio** guarda segmentos inteiros baixados, para que leitores passando pelo mesmo histórico não o baixem de novo. Ele é compartilhado por todas as exchanges do broker e limitado por `--tiering-cache-bytes` (512 MiB), saindo primeiro os segmentos usados há mais tempo. Os seus segmentos são arquivos temporários apagados assim que são criados: o descritor aberto os mantém legíveis, o espaço volta quando o cache e o último leitor os soltam, e uma queda não deixa nada para trás. Quando o disco chega a 5 pontos de `--disk-circuit-breaker-pct`, o cache mantém só o segmento que acabou de baixar, para que ler o histórico ocupe o mínimo de disco possível.

**Um segmento que continua recebendo leituras pontuais é baixado inteiro.** Depois de 8 leituras pontuais do mesmo segmento, a próxima leitura o baixa para o cache: um consumidor percorrendo um histórico antigo um evento por vez mandaria, senão, uma requisição por evento.

**Todo download é conferido.** Um segmento inteiro é buscado em range requests de 4 MiB e conferido contra o CRC32 do seu marcador `.s3`. Uma leitura por range confere o CRC32 de cada lote que recebe.

**`--replay-io-limit-mbps` também limita o S3.** Além de limitar os replays, ele limita os bytes que o broker baixa do S3 para leituras, compartilhados por todos os leitores.

Por exemplo, ler os 3 eventos mais recentes de um agregado cujo histórico está em segmentos antigos busca alguns KB por segmento onde o agregado aparece. Fazer replay de 10 GiB de histórico no S3 com os padrões baixa cada segmento de 64 MiB uma vez, e nunca tem muito mais que 512 MiB de downloads em disco ao mesmo tempo.

O cache é acompanhado pelas métricas `broker_tiering_*` (veja [Monitoramento](monitoring.html)). Reconstruir os resumos e o índice de agregados na inicialização lê os segmentos do S3 pelo mesmo tipo de arquivo temporário, um por vez, sem o cache.

A retenção apaga segmentos inteiros, inclusive a cópia deles no S3 (veja [Retenção](retention.html)).

## Misturando backends {#mixing-backends}

No modo de nó único, cada exchange pode escolher o próprio backend:

```python
ch.exchange_declare("audit", "direct", durable=True, arguments={"x-storage-backend": "postgres"})
```

`postgres` por exchange precisa de `--postgres-url`.

## Disco cheio {#disk-full}

Quando o uso do disco passa de `--disk-circuit-breaker-pct` (85%), as publicações são recusadas até haver espaço de novo. Melhor um erro claro do que um log corrompido ;)
