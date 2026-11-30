# Especificação Arquitetural: Message Broker "Exchange-as-a-Log" em Rust

Este documento consolida todas as definições arquiteturais, decisões de protocolo (**Dual-Protocol AMQP 0-9-1 e AMQP 1.0**), suporte completo às exchanges **Fanout, Direct, Topic e Headers**, estrutura de módulos em Rust, **camada de armazenamento desacoplada por *Storage Traits* (`EventLogStore` e `QueueStateStore`)** com conectores plugáveis (**Arquivos Locais** como motor principal desde a v0.1, além de **KV Embutido**, **PostgreSQL HA com Lease de Liderança** e **Modo Híbrido** em fases futuras), política de **segmentação em disco, Pool LRU de *file handles* e tuning de filesystem (`XFS`, `ulimit -n`, `vm.max_map_count`)**, gerenciamento de múltiplos consumidores por `AggregateId`, regras de **Dead Letter Queue (DLQ)**, proteções contra falhas catastróficas, **autoscaling de consumidores com KEDA**, **replicação distribuída (Multi-Raft vs. DB Lease)**, **compressão dinâmica em duas camadas (LZ4 e Zstd)**, a **matriz completa de avaliação de riscos e testes de caos por serviço, etapa e fase** e a **estratégia de entrega incremental com fronteiras inegociáveis e desenvolvimento assistido por IA** para a construção de um message broker próprio focado em **Event Sourcing**.

## 1. Visão Geral e Proposta de Valor

A arquitetura une cinco pilares:

1. **Flexibilidade de roteamento do RabbitMQ:** Suporte integral aos quatro tipos padrão de Exchanges (**Fanout**, **Direct**, **Topic** com *wildcards* `*` e `#`, e **Headers** com `x-match = all/any`) e consumo orientado a filas compatível com clientes AMQP 0-9-1 existentes (como o **Pika** em Python).

2. **Imutabilidade e Replay do Event Sourcing (estilo Kafka / EventStoreDB / NATS JetStream):** As *Exchanges* deixam de ser roteadores sem estado e passam a atuar como **logs append-only persistentes** (a fonte da verdade), com controle nativo de concorrência otimista por entidade (`AggregateId` + `expected_version`) em qualquer tipo de roteamento.

3. **Armazenamento Plugável (*Ports & Adapters* via *Storage Traits*):** O núcleo de roteamento, locks em voo e protocolos é 100% independente do mecanismo físico de persistência. Por meio das *traits* `EventLogStore` e `QueueStateStore`, o broker nasce operando sobre **Arquivos Locais segmentados (`64–256 MB` + LZ4/Zstd)** sem dependência de banco externo, e permite plugar futuramente **KV Embutido (`RocksDB` / `redb` / `fjall`)**, **Banco de Dados Externo (`PostgreSQL HA` via `sqlx`)** ou **Modo Híbrido (Log local + DB/KV + S3)** — inclusive configurável por Exchange.

4. **Interoperabilidade Dual-Protocol na mesma porta (`5672`):** Um núcleo 100% agnóstico de protocolo atendido por adaptadores finos de **AMQP 0-9-1** e **AMQP 1.0** (modelo similar ao RabbitMQ 4.0), permitindo que um serviço publique em AMQP 1.0 e outro consuma via Pika (0-9-1) — ou vice-versa — preservando ordenação por `AggregateId`, fencing tokens e suporte à DLQ.

5. **Alta Disponibilidade Adaptável ao Backend (Multi-Raft ou Lease de Liderança):** Em conectores locais (Arquivos / KV Embutido), o broker usa **Multi-Raft (`openraft`)** em clusters de 3 ou 5 nós com quórum e failover automático. Em conectores de banco externo com HA nativo (**PostgreSQL HA / RDS / Patroni**, fase futura), a replicação de dados é delegada ao banco e o broker coordena a liderança exclusiva das Exchanges/Filas via **Lease Distribuído (`lease_epoch`)**, eliminando a necessidade de Multi-Raft.

### Referências Técnicas

* **Apache Iggy (Rust):** Referência para motor de disco de alta performance (`.log` + `.index` sequenciais e segmentados).

* **SierraDB (Rust):** Referência para controle de versão otimista (`expected_version`) por stream/agregado.

* **NATS JetStream (Go):** Referência conceitual de roteamento por *wildcards* gravado em stream persistente.

* **RabbitMQ 4.0:** Referência de arquitetura *dual-protocol* (AMQP 0-9-1 e AMQP 1.0 coexistindo na porta `5672`) e *Quorum Queues* baseadas em Raft.

* **Apache Kafka / Redpanda:** Referência para lotes autodescritivos de compressão, rotação de segmentos grandes em disco e tuning de produção sobre **XFS**.

## 2. Conceitos Fundamentais

### 2.1 Exchange-as-a-Log (Zero Duplicação de Payload)

* **Master Log Imutável (Arquivo ou Banco):** Todo evento publicado em uma Exchange é persistido uma única vez no conector configurado em `EventLogStore` (nativamente no segmento ativo `exchange.log` de `64–256 MB`, ou futuramente no KV embutido / tabela `events` do PostgreSQL), recebendo um `global_offset` sequencial e imutável. O registro inclui `routing_key` e `headers` originais para permitir reavaliação futura em *replays*.

* **Filas por Ponteiros:** Quando a Exchange avalia os *bindings*, ela **não copia o payload** da mensagem para cada fila. Ela grava apenas o ponteiro `(global_offset: u64, aggregate_id, event_version)` no índice de cada fila compatível.

* **Replay Histórico:** Um novo microsserviço pode criar um *binding* (seja Fanout, Direct, Topic ou Headers) com o argumento `x-replay-from` e receber todo o histórico compatível lido via `EventLogStore::read_from` (usando Pool LRU de segmentos no conector local ou consultas paginadas no banco) e refiltrado diretamente, respeitando *I/O throttling* para não degradar produtores ativos.

### 2.2 `AggregateId` e Controle de Concorrência Otimista

* **`AggregateId`:** Identificador único da entidade principal de negócio no DDD/Event Sourcing (ex: `pedido-101`, `conta-8842`). Todos os eventos da mesma entidade compartilham o mesmo `AggregateId`.

* **`expected_version`:** Ao publicar um evento, o produtor informa a versão anterior esperada daquele agregado (`0` para um novo agregado, ou `N` para atualizar da versão `N` para `N+1`).

* **`x-message-id` (Idempotência na Publicação):** Identificador único opcional (UUID) enviado pelo produtor para desambiguar retentativas após quedas de rede ou failover de líder (detalhado na Seção 9.4).

* **Validação Atômica:** Antes de persistir no `EventLogStore` e antes de rotear para qualquer fila, o broker verifica a versão atual do `AggregateId` (via `VersionGuard` em memória/disco ou `UNIQUE` constraint ACID no PostgreSQL). Se não coincidir com `expected_version` (e não se tratar de um retry idempotente do mesmo `x-message-id`), a escrita é rejeitada imediatamente com erro de conflito, impedindo *race conditions* e eventos fora de sequência.

### 2.3 Tipos de Exchange Suportados e Compatibilidade com `AggregateId`

O roteamento da Exchange e a ordenação por `AggregateId` operam em **camadas independentes**, garantindo suporte nativo a `AggregateId` em todos os quatro modos padrão do RabbitMQ.

#### Os 4 Modos de Roteamento (`exchange/router.rs`)

| Tipo de Exchange | Regra de roteamento | Estrutura de dados em Rust | Complexidade | Uso típico em Event Sourcing | 
| ----- | ----- | ----- | ----- | ----- | 
| **Fanout** | Ignora `routing_key` e `headers`; envia o ponteiro para **todas** as filas vinculadas. | `HashSet<QueueId>` | $O(B)$ | Broadcast de eventos globais para múltiplas projeções CQRS completas. | 
| **Direct** | Comparação exata entre `routing_key` do evento e `binding_key` da fila. | `HashMap<String, HashSet<QueueId>>` | $O(1)$ | Roteamento explícito por tipo de evento (ex: `pedido.pago`). | 
| **Topic** | Padrões hierárquicos separados por `.` com wildcards `*` (exatamente 1 palavra) e `#` (0 ou mais palavras). | **Trie de segmentos** (nós por literal, `*` e `#`) | $O(L)$ | Assinaturas flexíveis por domínio (ex: `pedido.*.pago` ou `faturamento.#`). | 
| **Headers** | Ignora `routing_key`; avalia pares chave-valor dos `headers` com `x-match = "all"` (AND) ou `x-match = "any"` (OR). | `Vec<HeaderBinding>` (com índice invertido opcional) | $O(B \times H)$ | Roteamento por atributos ricos de negócio (ex: `regiao=br` e `prioridade=alta`). | 

*Legenda:* $B$ *= número de bindings,* $L$ *= quantidade de segmentos na chave,* $H$ *= quantidade de headers avaliados no binding.*

#### Regras Obrigatórias de Roteamento

1. **Deduplicação de Ponteiros (`HashSet<QueueId>`):** Em exchanges **Topic** e **Headers**, uma mesma fila pode possuir múltiplos bindings que casam simultaneamente com o mesmo evento (ex: `pedido.*` e `*.pago` para `pedido.pago`). O `router.rs` sempre retorna um `HashSet<QueueId>` deduplicado, impedindo que o mesmo `global_offset` seja inserido duas vezes na sub-fila de um `AggregateId`.

2. **Regra do Prefixo `x-` em Exchanges Headers:** Seguindo a especificação do RabbitMQ, qualquer chave iniciada com `x-` (`x-match`, `x-aggregate-id`, `x-expected-version`, `x-message-id`, `x-replay-from`) é tratada como metadado de controle do broker e **ignorada** na avaliação de matching. Os critérios de roteamento devem usar nomes de domínio (ex: `regiao`, `canal`, `moeda`).

3. **Persistência de `headers` no `EventLogStore`:** Para que o *replay* histórico (`x-replay-from`) funcione em exchanges **Headers** (e preserve metadados em todos os modos), o mapa de `headers` de negócio é persistido integralmente em cada registro (no `exchange.log` ou na coluna `JSONB` do PostgreSQL).

#### Como o `AggregateId` Opera nos 4 Modos

1. **Camada 1 — Escrita Contínua na Exchange:** Independentemente do tipo da Exchange (`fanout`, `direct`, `topic` ou `headers`), o `ExchangeActor` valida `x-aggregate-id` / `group_id` e `x-expected-version` / `group_sequence` **antes** do roteamento. A linha do tempo de `pedido-101` no log é sempre contínua (`v1`, `v2`, `v3`).

2. **Camada 2 — Lacunas de Versão (*Version Gaps*) e Validação Monotônica:**

   * Em **Fanout**, todas as filas recebem a sequência completa (`v1`, `v2`, `v3`).

   * Em **Direct**, **Topic** e **Headers**, o filtro descarta eventos que não casam com o *binding*. Assim, uma `fila.faturamento` ligada apenas a `pedido.pago` pode receber `v1` e depois `v3` (pulando `v2`).

   * A ordem relativa na fila continua garantida (`v1` sempre recebe `ACK` antes de `v3` ser liberado), porém a validação no banco do consumidor em filas filtradas deve ser **monotônica crescente** (`last_version < event_version`), e **não contígua** (`last_version + 1`), para aceitar saltos legítimos sem perder a proteção contra regressões e consumidores zumbis.

3. **Isolamento de Locks e Quarentena por Fila:** Quando uma Exchange (**Fanout**, **Topic** ou **Headers**) entrega o ponteiro de `pedido-101 (v1)` para múltiplas filas (ex: `fila.faturamento` e `fila.auditoria`), cada `QueueActor` mantém sua própria tabela `in_flight` e seu próprio conjunto `quarantined_aggregates`. Se `pedido-101` travar e entrar em quarentena/DLQ em `fila.faturamento`, `fila.auditoria` segue processando `pedido-101` sem nenhum bloqueio cruzado.

4. **Modo Estrito vs. Híbrido (`x-require-aggregate-id`):** Configurável na declaração da Exchange (e opcionalmente na fila):

   * **`x-require-aggregate-id: true` (Padrão / Event Sourcing Estrito):** Rejeita qualquer publicação sem `x-aggregate-id` / `group_id` com erro de protocolo.

   * **`x-require-aggregate-id: false` (Modo Híbrido):** Eventos publicados com `AggregateId` passam pelo `VersionGuard` e pelo lock ordenado na fila; eventos sem `AggregateId` pulam o `VersionGuard` e entram em uma raia sem lock (*lock-free lane*) no `QueueActor`, sendo despachados em paralelismo livre como uma fila convencional do RabbitMQ.

## 3. Arquitetura Interna em Rust

O broker adota um modelo híbrido: **I/O assíncrono na borda** (via `tokio`) para lidar com milhares de conexões simultâneas, combinado a um **núcleo de escrita sequencial baseado no padrão Actor** (via `mpsc::channel` + `oneshot`) totalmente independente do protocolo de rede e desacoplado do motor físico de persistência via **Storage Traits** (`Ports & Adapters`).

Esse desenho elimina *locks* complexos (`Arc<Mutex<File>>`) no disco e serializa a geração de `global_offset` em qualquer conector: apenas a *task* Actor da Exchange no nó Líder (seja o nó local na v0.1, ou o Líder eleito via Multi-Raft / Lease de Liderança nas fases futuras) grava novos eventos, garantindo ordem estrita do `global_offset` e atomicidade na checagem do `version_guard`.

### 3.1 Estrutura de Módulos (`src/`)

```text
meu-broker/
├── Cargo.toml
└── src/
    ├── main.rs                    # Bootstrap, seleção de conector/coordenação, recovery e Actors
    ├── core/
    │   └── command.rs             # CoreCommand (Publish, Consume, Ack, Nack, Reject, Cancel) agnóstico
    ├── server/
    │   ├── mod.rs                 # TcpListener (Tokio) na porta 5672 e limite máximo de conexões
    │   ├── sniffer.rs             # Protocol Sniffer: lê 8 bytes com timeout rígido (5 s) contra Slowloris
    │   └── connection.rs          # Ciclo de vida full-duplex (ReadHalf / WriteHalf com mpsc limitado) e Heartbeat
    ├── admin/
    │   ├── mod.rs                 # Servidor administrativo/observabilidade (porta 8080 / gRPC 9090)
    │   ├── http.rs                # Endpoints HTTP: GET /keda/queues/{nome}, /metrics, /redrive e config dinâmica
    │   └── keda_grpc.rs           # External Scaler gRPC (GetMetrics e StreamIsActive para push)
    ├── cluster/
    │   ├── mod.rs                 # Trait LeadershipCoordinator (Local na v0.1; DB Lease / Multi-Raft futuro)
    │   ├── local.rs               # Coordenador single-node (v0.1): persiste leader_epoch incremental em disco
    │   ├── metadata_group.rs      # Grupo 0 (Raft de topologia, codecs e mapa de líderes) ou tabela de metadados
    │   ├── raft_node.rs           # Instância openraft com Pre-Vote, group commit e eleição automática (Fase 3)
    │   ├── raft_storage.rs        # Adaptadores RaftLogStorage / RaftStateMachine sobre conectores locais (Fase 3)
    │   ├── lease.rs               # Coordenação por Lease Distribuído (PostgreSQL / etcd) e lease_epoch (Fase 2)
    │   └── proxy.rs               # Proxy transparente nó-a-nó (gRPC/TCP interno) para clientes em Seguidores
    ├── protocol/
    │   ├── mod.rs                 # Trait ProtocolAdapter comum entre protocolos
    │   ├── amqp091/               # Adaptador AMQP 0-9-1 (compatível com Pika, amqplib, lapin) — v0.1
    │   └── amqp10/                # Adaptador AMQP 1.0 (Links, Sessions, Outcomes e $management) — Fase 2
    ├── exchange/
    │   ├── mod.rs                 # ExchangeActor (usa Arc<dyn EventLogStore>) + circuit breaker de disco
    │   ├── router.rs              # ExchangeRouter: Fanout, Direct, Topic (Trie * e #) e Headers (all/any)
    │   ├── version_guard.rs       # Cache LRU limitado de AggregateId -> versão atual (u64) com fallback no Store
    │   └── idempotency.rs         # Cache de x-message-id recentes por AggregateId (escritas ambíguas)
    ├── storage/
    │   ├── mod.rs                 # Factory de conectores, monitoramento de disco e I/O throttling de replay
    │   ├── traits.rs              # Ports: EventLogStore e QueueStateStore (contratos assíncronos)
    │   ├── compression.rs         # Codecs (None 0x00, LZ4 0x01, Zstd 0x02), teto RawSize (16 MB) e Adaptive Bypass
    │   ├── cold_compactor.rs      # Worker assíncrono (baixa prioridade) para Zstd em segmentos fechados + tiering S3
    │   └── connectors/
    │       ├── mod.rs             # Registro dos conectores plugáveis configuráveis globalmente ou por Exchange
    │       ├── fs_log/            # Conector Arquivos Locais (padrão desde a v0.1 — máxima velocidade / I/O sequencial)
    │       │   ├── segment_manager.rs # Rotação (64–256 MB), busca por offset e Pool LRU de file handles
    │       │   ├── master_log.rs  # Leitura/escrita append-only com cabeçalho autodescritivo e CRC32
    │       │   ├── offset_index.rs# Índice fixo não comprimido (8 bytes/entrada): base_offset -> byte_pos
    │       │   └── queue_wal.rs   # Write-Ahead Log local por fila (ACKs, retries, quarentena, DrainingDLQ)
    │       ├── embedded_kv.rs     # Conector KV Embutido (RocksDB / redb / fjall) — Fase 2
    │       ├── postgres.rs        # Conector PostgreSQL HA via sqlx (events + queue_state + ACID) — Fase 2
    │       └── hybrid.rs          # Conector Híbrido (fs_log no hot path + KV/Postgres para índices/WAL + S3) — Fase 2
    ├── index/
    │   ├── aggregate_idx.rs       # Índice particionado em disco (fs_log) ou delegado ao conector KV/SQL
    │   └── binding_idx.rs         # Ponteiros pendentes (u64) por fila/binding
    └── queue/
        ├── mod.rs                 # QueueActor (usa Arc<dyn QueueStateStore>): sub-filas, lock-free, Dinâmico/Sticky
        ├── in_flight.rs           # Tabela efêmera de locks em voo + gerador de Fencing Token (leader_epoch)
        ├── sweeper.rs             # Varredura periódica de ack_timeout e revogação de locks expirados
        ├── dlq.rs                 # Gestão de quarentena persistente, cascata e redrive seguro
        └── metrics.rs             # Cálculo O(1) de active_aggregates, profundidade hot-key e push para KEDA
```

### 3.2 Crates Base (`Cargo.toml`)

| Crate | Responsabilidade | Fase de Entrada |
| ----- | ----- | ----- |
| **`tokio`** | Runtime assíncrono, `TcpListener`, `stream.into_split()`, timers do *sweeper* e canais (`mpsc`, `oneshot`). | Fase 1A (v0.1) |
| **`async-trait`** | Definição ergonômica das *Storage Traits* assíncronas (`EventLogStore`, `QueueStateStore` e `LeadershipCoordinator`). | Fase 1A (v0.1) |
| **`amq-protocol`** | Parser e serializador de frames **AMQP 0-9-1** (mantida pelo ecossistema `lapin`). | Fase 1A (v0.1) |
| **`lru`** | Controle de capacidade limitada para o **Pool LRU de *file handles* abertos** (`segment_manager.rs`) e para o cache em RAM do `VersionGuard`. | Fase 1A (v0.1) |
| **`axum`** | Servidor HTTP leve para `/keda/queues/{nome}`, `/metrics` (Prometheus) e API de administração/redrive/toggle de codec. | Fase 1A (v0.1) |
| **`bytes`** | Buffers zero-copy (`Bytes` / `BytesMut`) para leitura e escrita no socket. | Fase 1A (v0.1) |
| **`crc32fast`** | Cálculo rápido de checksum CRC32 (SIMD) para integridade dos lotes do `exchange.log` e do `queue_state.wal`. | Fase 1A (v0.1) |
| **`thiserror`** | Modelagem limpa de erros de domínio (`VersionConflict`, `MissingAggregateId`, `NotLeader`, `LeaseExpired`, `CorruptedLog`, `UnknownCodec`, `BatchTooLarge`, `DiskFull`, `NoAckNotAllowed`, `QueueNotFound`). | Fase 1A (v0.1) |
| **`tracing`** | Logs estruturados e telemetria por operação. | Fase 1A (v0.1) |
| **`lz4_flex`** | Compressão/descompressão **LZ4** em Rust puro (sem dependência C) para a camada quente (*hot path* e replicação). | Fase 1B (v0.2) |
| **`zstd`** | Bindings oficiais do **Zstandard** para recompactação de segmentos frios fechados e arquivamento histórico (com suporte opcional a dicionários). | Fase 1B (v0.2) |
| **`sqlx`** | Driver assíncrono em Rust puro com pool de conexões e checagem de queries para o conector **PostgreSQL HA**. | Fase 2 |
| **`rocksdb` / `redb` / `fjall`** | Motores KV embutidos (LSM-Tree ou B-Tree em Rust puro) para o conector **`embedded_kv`** ou para índices/estado no modo **`hybrid`**. | Fase 2 |
| **`fe2o3-amqp-types`** | Framing, tipos binários, *Links* e *Outcomes* do protocolo **AMQP 1.0**. | Fase 2 |
| **`tonic`** | Servidor/cliente gRPC para **KEDA External Scaler**, RPCs internos do Raft (`AppendEntries`, `Vote`, `InstallSnapshot`) e *forwarding* proxy entre nós. | Fase 2 / Fase 3 |
| **`openraft`** | Motor de consenso **Multi-Raft** 100% assíncrono sobre Tokio com suporte à extensão **Pre-Vote** (usado nos conectores locais `fs_log`, `embedded_kv` e `hybrid`). | Fase 3 |

### 3.3 Storage Plugável: *Ports & Adapters* (`storage/traits.rs` e `storage/connectors/`)

Para começar com **arquivos locais de altíssima velocidade na v0.1** sem fechar a porta para bancos de dados no futuro, toda a persistência do broker é isolada atrás de **duas *traits* principais** em `src/storage/traits.rs`:

```rust
#[async_trait]
pub trait EventLogStore: Send + Sync {
    /// Valida expected_version (e x-message-id) atomicamente e persiste o evento/lote
    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError>;

    /// Lê eventos a partir de um global_offset (consumo e replay via x-replay-from)
    async fn read_from(
        &self,
        exchange: &str,
        from_offset: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError>;

    /// Consulta rápida da versão atual para aquecimento/fallback do VersionGuard
    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError>;

    /// Recupera o maior global_offset gravado para inicializar o ExchangeActor no boot/failover
    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError>;
}

#[async_trait]
pub trait QueueStateStore: Send + Sync {
    async fn commit_ack(&self, queue: &str, offset: u64, agg_id: &str) -> Result<(), StorageError>;
    async fn record_retry(&self, queue: &str, offset: u64, count: u32) -> Result<(), StorageError>;
    async fn set_aggregate_state(
        &self,
        queue: &str,
        agg_id: &str,
        state: AggregateQueueState,
    ) -> Result<(), StorageError>;
    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError>;
}
```

#### Comparativo dos Conectores Suportados (`x-storage-backend`)

| Conector (`x-storage-backend`) | Fase | Latência de Escrita | Vazão (Throughput) | Coordenação / HA | Melhor Cenário de Uso | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| **`fs_log`** *(Arquivos Locais — Padrão)* | **Fase 1A (v0.1)** | Sub-milissegundo | Máxima (I/O sequencial) | Local (v0.1) $\rightarrow$ **Multi-Raft (`openraft`)** (Fase 3) | Altíssima escala, latência mínima, zero dependência externa e retenção infinita barata. | 
| **`postgres`** *(PostgreSQL HA via `sqlx`)* | **Fase 2** | Média ($2\text{–}10\text{ ms}$, hop de rede) | Moderada a Alta (com *batching*) | **Lease de Liderança no DB** (ou `etcd`) — **SEM Multi-Raft** | Equipes que já operam Postgres/RDS/Patroni, querem backup pronto, auditoria via SQL e HA sem operar Raft. | 
| **`embedded_kv`** *(RocksDB / redb / fjall)* | **Fase 2** | Baixa ($\approx 1\text{ ms}$) | Muito Alta | **Multi-Raft (`openraft`)** replicando mutações do KV | Eliminar manutenção manual de índices (`.idx`, `aggregate_idx` e `queue_state`) mantendo disco local veloz. | 
| **`hybrid`** *(Log Local + KV/DB + S3)* | **Fase 2 / 3** | Sub-milissegundo no *hot path* | Máxima | **Multi-Raft** (*hot path*) + Tiering assíncrono S3 | `exchange.log` em NVMe para velocidade, `aggregate_idx` e `queue_state` em RocksDB/Postgres e segmentos frios Zstd no S3. | 

#### Requisitos Obrigatórios do Conector PostgreSQL HA (`storage/connectors/postgres.rs` — Fase 2)

Quando o conector de banco relacional externo for plugado na Fase 2, ele implementará três garantias críticas para preservar o Event Sourcing e a ordenação estrita por `AggregateId`:

1. **`VersionGuard` e Idempotência como *Constraints* ACID:** A atomicidade de `x-expected-version` e `x-message-id` é reforçada diretamente pelo motor do PostgreSQL:

```sql
CREATE TABLE events (
    exchange_name   TEXT        NOT NULL,
    global_offset   BIGINT      NOT NULL,
    aggregate_id    TEXT,                           -- NULL apenas se x-require-aggregate-id = false
    version         BIGINT,
    message_id      UUID,
    routing_key     TEXT        NOT NULL,
    headers         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    payload         BYTEA       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange_name, global_offset),
    UNIQUE (exchange_name, aggregate_id, version),        -- VersionGuard atômico ACID
    UNIQUE (exchange_name, aggregate_id, message_id)      -- Idempotência em failover
);

CREATE INDEX idx_events_aggregate ON events (exchange_name, aggregate_id, version);

CREATE TABLE queue_state (
    queue_name      TEXT        NOT NULL,
    aggregate_id    TEXT        NOT NULL,
    last_ack_offset BIGINT      NOT NULL DEFAULT 0,
    retry_count     INT         NOT NULL DEFAULT 0,
    state           TEXT        NOT NULL DEFAULT 'Active', -- Active | Quarantined | DrainingDLQ
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_name, aggregate_id)
);

CREATE TABLE leadership_leases (
    resource_key    TEXT        PRIMARY KEY,              -- ex: "exchange:pedidos.log" ou "queue:fila.faturamento"
    owner_node_id   TEXT        NOT NULL,
    lease_epoch     BIGINT      NOT NULL,                 -- Monotônico crescente a cada posse (fencing)
    expires_at      TIMESTAMPTZ NOT NULL
);
```

2. **Proibição de `BIGSERIAL` concorrente (Prevenção de Lacunas de Visibilidade):** Nunca se deve gerar `global_offset` via `BIGSERIAL` com transações paralelas no PostgreSQL. Se a Transação A recebe `offset 101` e a Transação B recebe `offset 102`, mas B faz `COMMIT` antes de A, um leitor que busca `global_offset > 100` lê `102`, avança seu cursor e **pula `101` permanentemente**. No broker, o `ExchangeActor` líder (protegido pelo seu *lease* ativo) mantém o contador `global_offset` serializado em memória (inicializado por `SELECT COALESCE(MAX(global_offset), 0)`) e executa `INSERT`s em lotes ordenados em conexão serializada — garantindo que os offsets fiquem visíveis em ordem estrita sem buracos.

3. **Liderança por Lease no lugar do Multi-Raft:** Embora o PostgreSQL HA cuide da replicação dos dados em disco, múltiplas instâncias do broker Rust não podem despachar a mesma fila simultaneamente (senão duas tabelas `in_flight` independentes entregariam `v1` e `v2` em paralelo). Cada Exchange/Fila adquire um registro exclusivo em `leadership_leases` com renovação periódica e incremento atômico de `lease_epoch` (detalhado na Seção 9.7).

### 3.4 Motor de Armazenamento Local (`fs_log`) e Crash Recovery (Padrão desde a v0.1)

No conector padrão **`fs_log`** (e na camada quente do **`hybrid`**):

* **`{base_offset}.log` (Master Log em Lotes Autodescritivos):** Cada segmento armazena lotes sequenciais precedidos por um **cabeçalho fixo de 21 bytes nunca comprimido** (`Codec`, `CRC32`, `BaseOffset`, `RawSize`, `StoredSize`, detalhado na Seção 10.2). Na v0.1, todos os lotes gravam com `Codec = 0x00 (None)`, deixando o formato binário pronto para ligar **LZ4 (`0x01`)** e **Zstd (`0x02`)** na Fase 1B sem migração de dados. Dentro de cada lote, os registros contêm `global_offset`, `timestamp`, `version`, `aggregate_id` (opcional se `x-require-aggregate-id: false`), `message_id` (opcional), `routing_key`, `headers` (serializados para suportar *replay* em exchanges **Headers**) e `payload`.

* **`{base_offset}.idx` (Offset Index — Nunca Comprimido):** Arquivo binário de registros fixos de 8 bytes mapeando o `BaseOffset` do lote para sua posição exata em bytes no segmento `.log`. Como nunca é comprimido, localizar qualquer offset ou lote continua sendo uma operação de busca direta com `seek` em $O(1)$ (ou busca binária sobre lotes), independente de a compressão estar ligada ou desligada.

* **`aggregate_idx` em Disco e Cache LRU no `VersionGuard`:** Para evitar explosão de RAM e tempos longos de inicialização quando o Event Store acumular milhões de agregados históricos, o índice `aggregate_idx` é particionado em disco por segmento (ou mantido em RocksDB/redb no modo `hybrid`), e o `VersionGuard` opera com cache LRU de tamanho limitado na RAM e fallback no `EventLogStore`.

* **`queue_state.wal` (WAL por Fila):** Implementação local de `QueueStateStore` em log *append-only* persistindo transições críticas de cada fila (`ACK` confirmado, incremento de `retry_count`, `lock_epoch` monotônico, entrada/saída de `quarantined_aggregates` e estado `DrainingDLQ`).

* **Proteção de Disco (*Circuit Breaker*):** O módulo `storage/mod.rs` monitora a ocupação de espaço e de inodes do volume de dados. Ao atingir `85%` (`x-disk-circuit-breaker-pct`), o broker bloqueia novas publicações retornando erro explícito antes que o disco atinja `100%` e corrompa o `fsync`.

* **Recuperação no Startup (`main.rs`):**

  1. No conector `fs_log`: valida apenas o **último segmento ativo** de cada Exchange calculando `CRC32` sobre os `StoredSize` bytes gravados em disco (verificando também `RawSize <= x-max-batch-raw-bytes` antes de acionar qualquer descompressor), trunca bytes parciais decorrentes de queda abrupta de energia e ressincroniza o final do `.idx` correspondente.

  2. Carrega metadados dos segmentos fechados sem abrir seus descritores (abertura sob demanda via Pool LRU) e aquece o `version_guard`, o cache `idempotency.rs` (`x-message-id` recentes) e o `aggregate_idx`.

  3. Reconstrói o estado das filas chamando `QueueStateStore::load_recovered_state` (reexecutando `queue_state.wal` no modo local ou consultando `queue_state` no PostgreSQL/KV) para restaurar cursors confirmados, `retry_count`, último `lock_epoch`, `quarantined_aggregates` e agregados em `DrainingDLQ`.

  4. Incrementa/sincroniza a coordenação de liderança (`cluster/local.rs` na v0.1, `leadership_leases` na Fase 2 ou grupos Multi-Raft na Fase 3).

  5. Somente após essa sincronização abre as portas TCP (`5672` para AMQP e `8080`/`9090` para métricas/KEDA).

### 3.5 Segmentação em Disco, Pool LRU de *File Handles*, Diretórios e Tuning de Filesystem/OS (`fs_log` / `hybrid`)

#### Política de Tamanho de Segmento (`64 MB` a `256 MB`)

O armazenamento em múltiplos arquivos nos conectores locais é adotado estritamente sob o modelo de **segmentação controlada** (gerenciado pelo `segment_manager.rs`), sendo **proibido** o antipadrão de criar 1 arquivo por `AggregateId`:

* **Tamanho configurável por Exchange (`x-segment-max-bytes`):**

  * **`64 MB` (Padrão):** Ideal para Exchanges de baixo e médio volume — permite rotação ágil para recompactação fria (Zstd) e *tiering* para S3 sem reter arquivos abertos por semanas.

  * **`128 MB` a `256 MB` (até `512 MB` em altíssimo volume):** Recomendado para Exchanges de alto throughput. Um histórico de $1\text{ TB}$ em segmentos de $256\text{ MB}$ gera apenas $\approx 4.096$ pares de arquivos (`.log` + `.idx`), volume trivial para o sistema de arquivos.

* **Por que nunca criar 1 arquivo por `AggregateId`:**

  * **Fim do I/O sequencial:** Gravações concorrentes em milhares de arquivos degradam o disco para I/O aleatório.

  * **Fragmentação interna de blocos:** Cada arquivo consome no mínimo 1 bloco do sistema de arquivos ($4\text{ KiB}$); eventos pequenos de $300\text{ B}$ em arquivos individuais desperdiçam mais de $90\%$ do disco.

  * **Exaustão de inodes e *dentry cache*:** Milhões de arquivos pequenos inflam o *dentry cache* do kernel (expulsando dados úteis do *Page Cache*) e podem disparar `ENOSPC` em volumes `ext4` mesmo com mais de $70\%$ de espaço livre.

#### Pool LRU de *File Handles* Abertos (`segment_manager.rs`)

No Linux, cada arquivo aberto e cada conexão TCP AMQP consome 1 descritor de arquivo (`RLIMIT_NOFILE`). Para impedir o erro fatal `EMFILE (Too many open files)` e o estouro de `vm.max_map_count` quando o histórico acumular milhares de segmentos fechados:

* **Segmento ativo permanente:** Apenas o segmento corrente de escrita de cada Exchange (1 `.log` + 1 `.idx`) permanece permanentemente aberto.

* **Cache LRU limitado para segmentos fechados (`x-max-open-segments-per-exchange`, padrão `128`):** Leituras históricas (*replay* via `x-replay-from` ou consumidores atrasados) abrem o par `.log`/`.idx` sob demanda e inserem o *handle* em um cache LRU por Exchange. Ao atingir o teto, o segmento menos recentemente usado é fechado (e desmapeado, se usar `mmap`) automaticamente.

* **Mapa em memória leve:** O `segment_manager.rs` mantém apenas um `BTreeMap<u64, SegmentMeta>` (`base_offset -> caminho + status local/S3`) para resolver em $O(\log S)$ qual segmento contém o offset solicitado antes de consultar o Pool LRU.

#### Hierarquia de Diretórios em Disco (Conectores Locais)

```text
/data/
├── cluster/
│   ├── local_epoch.meta                   # Coordenador local v0.1 (leader_epoch monotônico)
│   └── metadata/                          # Grupo 0 (Raft de topologia, codecs e mapa de líderes — Fase 3)
├── exchanges/
│   └── {exchange_name}/
│       ├── segments/                      # Pares imutáveis + segmento ativo (64–256 MB)
│       │   ├── 00000000000000000000.log
│       │   ├── 00000000000000000000.idx
│       │   ├── 00000000000000104857.log
│       │   └── 00000000000000104857.idx
│       └── aggregate_idx/                 # Índices particionados em disco ou store RocksDB/redb
└── queues/
    └── {queue_name}/
        ├── wal/                           # queue_state.wal (ACKs, retries, quarentena, DrainingDLQ)
        └── snapshots/                     # Checkpoints periódicos para compactação do WAL da fila
```

#### Recomendações de Filesystem e Kernel Linux (Produção / Kubernetes)

| Camada | Configuração Recomendada | Justificativa Técnica | 
| ----- | ----- | ----- | 
| **Filesystem (Produção)** | **XFS** *(Recomendado)* | Alocação **dinâmica de inodes** (limite teórico de $2^{64}$), B+Trees eficientes para diretórios grandes e excelente paralelismo de I/O (padrão de produção em Kafka e Redpanda). | 
| **Filesystem (Alternativa)** | **`ext4`** *(com ressalva)* | Possui tabela de **inodes fixa na formatação** (padrão: 1 inode por $16\text{ KiB}$ — ex.: $\approx 6{,}5\text{ milhões}$ em $100\text{ GB}$). Aceitável apenas com segmentos de `64–256 MB`; monitorar uso de inodes (`df -i`) no *circuit breaker*. Evitar Btrfs/ZFS sem tuning específico de *Copy-on-Write* (`nocow`). | 
| **Descritores de Arquivo** | **`ulimit -n 1048576`** (`RLIMIT_NOFILE`) | Compartilhado entre sockets TCP (clientes Pika/AMQP 1.0 + proxy interno + pool DB) e segmentos abertos no Pool LRU. O padrão de containers (`1024`–`65536`) esgota rapidamente sob alta concorrência gerando `EMFILE`. | 
| **Mapeamentos de Memória** | **`vm.max_map_count = 262144`** | O limite padrão do kernel Linux (`65530`) causa falha `ENOMEM` ao mapear índices `.idx` via `mmap` mesmo com RAM livre. Configurar via `sysctl` nos nós Kubernetes sempre que `mmap` estiver habilitado. | 

## 4. Suporte Dual-Protocol: AMQP 0-9-1 e AMQP 1.0

Embora AMQP 0-9-1 e AMQP 1.0 **não sejam compatíveis no nível de rede (*wire-level*)** — o 0-9-1 é orientado ao broker (*Exchanges*, *Queues*, *Bindings*) e o 1.0 é *peer-to-peer* (*Nodes*, *Links*, *Sessions*, *Outcomes*) — ambos coexistem transparentemente sobre o mesmo núcleo de Event Sourcing, independentemente do conector de armazenamento selecionado.

### 4.1 Detecção Automática na Porta `5672` (`server/sniffer.rs`)

Todo cliente AMQP envia um cabeçalho mágico de **8 bytes** ao abrir o socket TCP. Antes de iniciar o loop de sessão, o *Protocol Sniffer* inspeciona esses 8 bytes sob um **timeout rígido (`x-sniffer-timeout-ms`, padrão `5000 ms`)** para neutralizar ataques *Slowloris* e encaminha o socket ao adaptador correto:

```text
Socket TCP (porta 5672) [Limite máximo de conexões + Timeout de 5 s]
  └── Lê os primeiros 8 bytes (Protocol Header):
        ├── b"AMQP\x00\x00\x09\x01"  ->  Amqp091Handler (Pika, amqplib, lapin) [v0.1]
        ├── b"AMQP\x00\x01\x00\x00"  ->  Amqp10Handler  (AMQP 1.0 puro)       [Fase 2]
        └── b"AMQP\x03\x01\x00\x00"  ->  Amqp10Handler  (AMQP 1.0 com SASL)   [Fase 2]
```

Caso o cliente envie um cabeçalho inválido, não suportado (ou AMQP 1.0 durante a v0.1 antes da ativação do adaptador 1.0) ou estoure o timeout inicial, o broker devolve o cabeçalho esperado (quando aplicável) e encerra a conexão educadamente.

### 4.2 Ciclo de Vida da Conexão Full-Duplex

Após o despacho pelo `sniffer.rs`, cada conexão TCP aceita pelo Tokio é dividida com `stream.into_split()`:

1. **Handshake específico do protocolo:**

   * **AMQP 0-9-1:** Negocia `Connection.Start` $\rightarrow$ `StartOk` $\rightarrow$ `Tune` (exigindo `heartbeat > 0`) $\rightarrow$ `TuneOk` $\rightarrow$ `Open` $\rightarrow$ `OpenOk` e `Channel.Open` $\rightarrow$ `OpenOk`.

   * **AMQP 1.0:** Negocia SASL (se aplicável), `Open` (com `idle-time-out` obrigatório) $\rightarrow$ `Begin` (Session) $\rightarrow$ `Attach` (Links *Sender*/*Receiver*).

2. **Task `ReadHalf`:** Lê frames do socket e traduz para `CoreCommand`. No AMQP 0-9-1, remonta os 3 frames consecutivos (`Method Frame` + `Content Header Frame` + `Content Body Frame`); no AMQP 1.0, decodifica frames `Transfer`, `Flow` e `Disposition`.

3. **Task `WriteHalf`:** Ouve um canal `mpsc` **estritamente limitado** (aplicando *backpressure* contra OOM em consumidores lentos) exclusivo da conexão para enviar confirmações, entregas de eventos (*push*) e frames de `Heartbeat`. Se o buffer atingir o teto, o despacho é pausado ou a sessão lenta é encerrada.

4. **Heartbeat Obrigatório:** Detecta conexões *half-open* (queda silenciosa de rede ou servidor sem energia), encerra a sessão e aciona imediatamente a revogação dos locks presos àquele consumidor.

### 4.3 Mapeamento Semântico Unificado (`CoreCommand`)

Os dois adaptadores convertem seus frames para os mesmos comandos internos. No AMQP 1.0, as propriedades nativas **`group_id`**, **`group_sequence`** e **`message_id`** mapeiam diretamente para `AggregateId`, `expected_version` e `x-message-id`:

| Operação no Núcleo | AMQP 0-9-1 (Pika) | AMQP 1.0 | Comportamento no Broker | 
| ----- | ----- | ----- | ----- | 
| **Destino de publicação** | `exchange` no `Basic.Publish` | Link *Sender* para `/exchanges/{nome}` | Encaminha ao `ExchangeActor` (ou ao Líder via `cluster/proxy.rs`). | 
| **Chave de roteamento (Direct/Topic)** | `routing_key` no `Basic.Publish` | Propriedade nativa **`subject`** | Avaliada por `Direct` ou `TopicTrie` no `router.rs`. | 
| **Atributos de roteamento (Headers)** | `BasicProperties.headers` (sem prefixo `x-`) | **`application_properties`** (sem prefixo `x-`) | Avaliados por `Headers` (`x-match=all/any`) e persistidos no `EventLogStore`. | 
| **Origem de consumo** | `queue` no `Basic.Consume` (`no_ack=false`) | Link *Receiver* a partir de `/queues/{nome}` (`rcv-settle-mode: second`) | Registra assinante no `QueueActor` do Líder com despacho ordenado. | 
| **Pausa para Shutdown** | `Basic.Cancel` | `Flow(link-credit = 0)` ou `Detach` | Interrompe novas entregas ao consumidor mantendo a conexão aberta para drenar `ACK`s pendentes. | 
| **`AggregateId`** | Header `x-aggregate-id` | Propriedade nativa **`group_id`** (ou `application_properties`) | Chave do `VersionGuard`, da sub-fila e da tabela `in_flight`. | 
| **`expected_version`** | Header `x-expected-version` | Propriedade nativa **`group_sequence`** (ou `application_properties`) | Validado atomicamente antes de gravar no `EventLogStore`. | 
| **Idempotência de escrita** | Header `x-message-id` (ou `BasicProperties.message_id`) | Propriedade nativa **`message_id`** | Desambigua retries após queda de rede ou failover de líder. | 
| **Fencing Token (Entrega)** | Header `x-lock-epoch` (injetado pelo broker) | `application_properties["x-lock-epoch"]` | Token monotônico derivado de `leader_epoch` (local, `lease_epoch` ou `raft_term`) contra consumidor zumbi. | 
| **Sucesso na publicação** | `Basic.Ack` (*Publisher Confirm*) | Outcome **`Accepted`** | Confirma persistência no `EventLogStore` (após `fsync` local, quórum Raft ou `COMMIT` no DB). | 
| **Conflito de versão / Falta de ID** | `Basic.Nack` (*Publisher Confirm*) | Outcome **`Rejected`** (`VersionConflict` / `MissingAggregateId`) | Rejeita escrita sem alterar o log. | 
| **Sucesso no consumo** | `Basic.Ack` | Outcome **`Accepted`** | Persiste no `QueueStateStore`, libera lock e avança ponteiro. | 
| **Falha recuperável** | `Basic.Nack(requeue=true)` | Outcome **`Released`** ou **`Modified`** (`delivery-failed`) | Mantém evento no topo da sub-fila e persiste `retry_count` no `QueueStateStore`. | 
| **Falha definitiva (DLQ)** | `Basic.Reject(requeue=false)` | Outcome **`Rejected`** | Persiste quarentena no `QueueStateStore` e move evento (e cascata) para a DLQ. | 
| **Controle de fluxo** | `Basic.Qos(prefetch_count)` | **`link-credit`** no frame `Flow` | Limita quantos `AggregateId` ficam em voo por consumidor. | 

### 4.4 Gestão de Topologia no AMQP 1.0

Como o AMQP 1.0 não possui comandos nativos `Exchange.Declare` ou `Queue.Bind`, o broker suporta três estratégias complementares:

1. **Topologia compartilhada via 0-9-1 ou Admin HTTP:** Exchanges (`fanout`, `direct`, `topic`, `headers`), conector de armazenamento (`x-storage-backend`), filas, bindings, políticas de DLQ, tamanho de segmento e codecs de compressão são declarados/alterados por clientes 0-9-1, arquivo declarativo ou API administrativa. Clientes AMQP 1.0 conectam diretamente em `/exchanges/{nome}` e `/queues/{nome}`.

2. **Auto-criação no `Attach`:** Ao anexar um link em `/queues/{nome}` com flag `dynamic` ou propriedades extras, o broker declara a fila automaticamente com as configurações padrão.

3. **Nó reservado `$management` (padrão OASIS / RabbitMQ 4.0):** Clientes AMQP 1.0 enviam mensagens de controle ao endereço `$management` (ex: `operation: "PUT"`, `type: "queue"` ou `"exchange"`) para gerenciar topologia e configurações dinâmicas sem sair do protocolo 1.0.

### 4.5 Interoperabilidade Cross-Protocol

Como ambos os adaptadores gravam e leem o mesmo contrato de `EventLogStore` e operam sobre o mesmo `QueueActor`:

* Um microsserviço moderno (Rust, Java, .NET) pode publicar eventos via **AMQP 1.0** usando `group_id`, `group_sequence`, `message_id`, `subject` e `application_properties` no endereço `/exchanges/pedidos.log`.

* Um worker Python usando **Pika (AMQP 0-9-1)** consome esses mesmos eventos da fila — seja via binding *Fanout*, *Direct*, *Topic* ou *Headers* — recebendo `x-aggregate-id`, `x-event-version` e `x-lock-epoch` nos `headers` com ordenação garantida.

* Eventos rejeitados por um consumidor Pika (`Basic.Reject`) e movidos para a DLQ podem ser inspecionados ou reprocessados por um serviço de auditoria conectado via **AMQP 1.0** em `/queues/fila.faturamento.dlq`.

### 4.6 Mapeamento Completo dos Comandos do Pika (AMQP 0-9-1)

| Comando Pika | Frame AMQP 0-9-1 | Comportamento no Broker | 
| ----- | ----- | ----- | 
| `exchange_declare(..., exchange_type, arguments)` | `Exchange.Declare` | Registra a Exchange com o conector selecionado (`x-storage-backend`: `fs_log` padrão, ou `embedded_kv`, `postgres`, `hybrid` na Fase 2), roteador (`fanout`, `direct`, `topic` ou `headers`), `x-require-aggregate-id` (padrão `true`), tamanho de segmento e política inicial de compressão. | 
| `queue_declare(..., arguments)` | `Queue.Declare` | Cria o `QueueActor`, inicializa seu `QueueStateStore`, define modo de despacho (`dynamic`/`sticky`), retentativas e parâmetros de DLQ. | 
| `queue_bind(queue, exchange, key, arguments)` | `Queue.Bind` | Registra o filtro no `router.rs` (usando `key` para Direct/Topic ou `x-match` + atributos de negócio para Headers). Se `x-replay-from` for informado, popula ponteiros a partir do `EventLogStore` com *I/O throttling*. | 
| `confirm_delivery()` | `Confirm.Select` | Ativa *Publisher Confirms* para sinalizar ao produtor se a versão otimista foi aceita (e persistida) ou rejeitada. | 
| `basic_publish(..., properties)` | `Basic.Publish` | Extrai `x-aggregate-id`, `x-expected-version` e `x-message-id` de `properties.headers`, valida `VersionGuard` / idempotência, grava via `EventLogStore::append` e responde `Basic.Ack` ou `Basic.Nack`. | 
| `basic_qos(prefetch_count=N)` | `Basic.Qos` | Define quantos `AggregateId` distintos o consumidor pode processar em paralelo. | 
| `basic_consume(queue, callback, auto_ack=False)` | `Basic.Consume` | Inscreve o consumidor na fila para receber entregas ordenadas (`Basic.Deliver`) contendo `x-lock-epoch`. Rejeita `auto_ack=True`. | 
| `basic_cancel(consumer_tag)` | `Basic.Cancel` | Para o despacho de novos eventos para aquele consumidor (essencial no *graceful shutdown* do KEDA), permitindo concluir os `ACK`s em voo. | 
| `basic_ack(delivery_tag)` | `Basic.Ack` | Persiste avanço via `QueueStateStore::commit_ack` e **libera o lock** do `AggregateId` para o próximo evento. | 
| `basic_nack` / `basic_reject` | `Basic.Nack` / `Reject` | Aciona a lógica de retentativa (persistida no `QueueStateStore`) ou envio imediato para a **Dead Letter Queue**. | 

### 4.7 Exemplo de Uso com Pika (Python) — `fs_log` Padrão, Topic, Headers e `x-message-id`

```python
import uuid
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters("meu-broker-service", 5672, heartbeat=15)
)
channel = connection.channel()

# 1. Exchange principal em Arquivos Locais (fs_log padrão, Topic + LZ4/Zstd)
channel.exchange_declare(
    exchange="pedidos.log",
    exchange_type="topic",  # Também suporta "fanout", "direct" e "headers"
    durable=True,
    arguments={
        "x-storage-backend": "fs_log",             # Padrão v0.1 ("postgres", "embedded_kv", "hybrid" na Fase 2)
        "x-require-aggregate-id": True,
        "x-segment-max-bytes": 134217728,          # 128 MB por segmento
        "x-compression-codec": "lz4",              # "none" na v0.1; "lz4" ou "zstd" na v0.2 (alterável em runtime)
        "x-compression-min-batch-bytes": 4096,     # Bypass automático para lotes < 4 KB
        "x-cold-compression-codec": "zstd",        # Recompactação em background ao fechar segmento
    },
)
# Exemplo de Exchange Headers (opcionalmente usando PostgreSQL HA a partir da Fase 2)
channel.exchange_declare(
    exchange="auditoria.headers.log",
    exchange_type="headers",
    durable=True,
    arguments={
        "x-storage-backend": "fs_log",             # Pode ser trocado para "postgres" na Fase 2 sem mudar o cliente
        "x-require-aggregate-id": True,
    },
)
channel.exchange_declare(exchange="pedidos.dlx", exchange_type="direct", durable=True)

# 2. Fila de Dead Letter (mensagens travadas)
channel.queue_declare(queue="fila.faturamento.dlq", durable=True)
channel.queue_bind(
    queue="fila.faturamento.dlq",
    exchange="pedidos.dlx",
    routing_key="faturamento.travadas",
)

# 3. Fila principal com gerenciamento automático de AggregateId, DLQ e resiliência
channel.queue_declare(
    queue="fila.faturamento",
    durable=True,
    arguments={
        "x-dispatch-mode": "dynamic",              # "dynamic" (in-flight) ou "sticky" (hash)
        "x-dead-letter-exchange": "pedidos.dlx",
        "x-dead-letter-routing-key": "faturamento.travadas",
        "x-max-retries": 3,
        "x-ack-timeout-ms": 30000,
        "x-dlq-policy": "cascade-aggregate",       # ou "message-only"
    },
)
channel.queue_bind(
    queue="fila.faturamento",
    exchange="pedidos.log",
    routing_key="pedido.*.pago",
    arguments={"x-replay-from": 0},
)

# Exemplo de binding em Exchange Headers (chaves x- são ignoradas no matching)
channel.queue_declare(queue="fila.vip.br", durable=True)
channel.queue_bind(
    queue="fila.vip.br",
    exchange="auditoria.headers.log",
    routing_key="",
    arguments={
        "x-match": "all",                          # "all" (AND) ou "any" (OR)
        "x-replay-from": 0,
        "regiao": "br",
        "prioridade": "alta",
    },
)

# 4. Publicação com versão otimista + x-message-id (idempotente em failover de líder)
channel.confirm_delivery()
msg_id = str(uuid.uuid4())
channel.basic_publish(
    exchange="pedidos.log",
    routing_key="pedido.br.pago",
    body=b'{"valor": 150.00}',
    properties=pika.BasicProperties(
        message_id=msg_id,
        headers={
            "x-aggregate-id": "pedido-101",
            "x-expected-version": 1,
            "x-message-id": msg_id,
            "regiao": "br",
            "prioridade": "alta",
        },
    ),
)

# 5. Consumo com paralelismo entre agregados distintos (auto_ack=False obrigatório)
channel.basic_qos(prefetch_count=5)
channel.basic_consume(
    queue="fila.faturamento",
    on_message_callback=processar_evento,
    auto_ack=False,
)
```

## 5. Gerenciamento Automático de `AggregateId` e Múltiplos Consumidores (`QueueActor`)

Múltiplos consumidores podem conectar na **mesma fila** para escalar o processamento em paralelo, com a garantia estrita de que **dois consumidores nunca processam eventos do mesmo `AggregateId` simultaneamente**. Quando uma mesma Exchange (**Fanout**, **Topic** ou **Headers**) roteia o evento para várias filas, cada `QueueActor` opera seus locks de forma totalmente isolada.

### 5.1 Estruturas Internas da Fila

O `QueueActor` mantém em memória (com respaldo durável no `QueueStateStore` — nativamente `queue_state.wal` em disco na v0.1, ou futuramente RocksDB / tabela `queue_state` no PostgreSQL):

1. **Sub-filas particionadas por entidade:**
   `HashMap<AggregateId, VecDeque<QueueEntry>>`, onde cada `QueueEntry` guarda `global_offset`, `event_version` e `retry_count`.

2. **Raia sem lock (*Lock-Free Lane*, apenas no modo híbrido `x-require-aggregate-id: false`):**
   `VecDeque<QueueEntry>` para eventos publicados sem `AggregateId`, entregues em paralelismo livre sem bloqueio por entidade.

3. **Tabela de Locks em Voo (`in_flight` — Efêmera no Líder):**
   `HashMap<AggregateId, InFlightLock>`, registrando `(consumer_tag, delivery_tag, global_offset, lock_epoch, dispatched_at, deadline)`. Isolada por fila e reconstruída vazia no reinício ou no novo Líder após failover (Raft ou Lease).

4. **Estado de Quarentena e Redrive:**
   `HashMap<AggregateId, AggregateQueueState>` (`Active`, `Quarantined`, `DrainingDLQ`). Isolado por fila e persistido no `QueueStateStore`.

### 5.2 Estratégias de Distribuição (`x-dispatch-mode`)

O broker suporta dois modos configuráveis por fila para distribuir `AggregateId`s entre os consumidores conectados:

| Modo (`x-dispatch-mode`) | Como os `AggregateId`s são distribuídos | Melhor caso de uso | Regra de segurança | 
| ----- | ----- | ----- | ----- | 
| **`dynamic`** *(Padrão)* | Lock dinâmico por evento: após o `ACK` de `pedido-101 (v1)`, o lock é solto e o próximo evento de `pedido-101` vai para **qualquer consumidor livre** respeitando seu `prefetch_count`. | Serviços *stateless* que leem e gravam no banco de dados a cada evento. | Máximo balanceamento sem dependência de afinidade. | 
| **`sticky`** | Afinidade fixa por *Consistent Hash* (`hash(AggregateId)`): todos os eventos de `pedido-101` vão sempre para o mesmo consumidor enquanto ele permanecer conectado. | Serviços com cache local em RAM por agregado para reduzir leituras ao banco. | **Precedência do Lock:** durante rebalanceamento (entrada/saída de consumidor), `in_flight` tem precedência absoluta — o evento seguinte só migra após o lock ativo encerrar. | 

### 5.3 Paralelismo e Controle de Fluxo

* **`prefetch_count = 1`:** Cada consumidor processa 1 `AggregateId` por vez.

* **`prefetch_count = N` ($N > 1$):** O consumidor recebe até $N$ eventos simultâneos, sempre de $N$ **`AggregateId`s distintos**.

* **Limite natural de paralelismo:** O paralelismo máximo efetivo é o mínimo entre a quantidade de consumidores (multiplicada pelo `prefetch`) e a quantidade de `AggregateId`s distintos com eventos pendentes. Eventos de um mesmo agregado permanecem estritamente seriais; métricas de profundidade máxima por agregado (*hot key*) devem ser monitoradas em `queue/metrics.rs`.

## 6. Mensagens Travadas e Dead Letter Queue (DLQ)

Em filas ordenadas por `AggregateId`, uma mensagem com erro permanente (*Poison Pill*) pode prender um agregado indefinidamente (*Head-of-Line Blocking* daquela entidade). O broker resolve esse cenário movendo automaticamente as mensagens travadas para uma **Dead Letter Queue (DLQ)** sem afetar os demais agregados nem outras filas ligadas à mesma Exchange.

### 6.1 Quando uma Mensagem é Considerada "Travada"

Uma entrada na fila dispara o encaminhamento para a DLQ em **três situações**:

1. **Excesso de Retentativas (`x-max-retries`):**
   Cada `Basic.Nack(requeue=True)` / `Basic.Reject(requeue=True)` (AMQP 0-9-1), outcome `Released` / `Modified` (AMQP 1.0), desconexão abrupta do consumidor ou expiração de timeout incrementa `retry_count` (persistido no `QueueStateStore`). Ao atingir `retry_count >= x-max-retries`, o broker interrompe as retentativas e move a mensagem para a DLQ.

2. **Rejeição Explícita sem Requeue:**
   Quando o consumidor envia `Basic.Nack(requeue=False)` / `Basic.Reject(requeue=False)` (0-9-1) ou o outcome **`Rejected`** (1.0), o envio para a DLQ é imediato.

3. **Timeout de Processamento (`x-ack-timeout-ms`):**
   Se um consumidor receber um evento e travar sem desconectar e sem confirmar dentro do prazo configurado (ex: `30000 ms`), o `sweeper.rs` revoga o lock, invalida o `delivery_tag` antigo, persiste o incremento de `retry_count` no `QueueStateStore` e reencaminha o evento. Caso estoure `x-max-retries`, segue para a DLQ.

### 6.2 Quarentena Persistente e Preservação da Ordem (`x-dlq-policy`)

Como o Event Sourcing depende da sequência causal (`v1 -> v2 -> v3` ou, em filas filtradas, `v1 -> v3 -> v5`), o broker oferece duas políticas configuráveis por fila:

| Política (`x-dlq-policy`) | Comportamento quando `pedido-101 (v1)` vai para a DLQ | Quando usar | 
| ----- | ----- | ----- | 
| **`cascade-aggregate`** *(Padrão / Recomendado)* | Persiste `pedido-101` como `Quarantined` no `QueueStateStore` **apenas daquela fila**. Move `v1` e todos os eventos subsequentes daquele agregado já na fila — **e qualquer novo evento futuro** que chegue da Exchange enquanto o agregado estiver em quarentena — em ordem para a DLQ com motivo `preceding_event_dead_lettered`. Outros agregados (`pedido-205`) e outras filas da mesma Exchange seguem normalmente. | **Event Sourcing estrito** (onde aplicar um evento posterior sem o anterior corromperia o estado da projeção). | 
| **`message-only`** | Move apenas o evento falho para a DLQ, libera o lock de `pedido-101` e despacha o próximo evento normalmente para o consumidor. | Eventos independentes ou *fat events* (cada evento contém o estado completo da entidade). | 

### 6.3 Persistência e Metadados na DLQ

* **Imutabilidade preservada:** O envio para a DLQ **nunca apaga** o evento do `EventLogStore`. A DLQ recebe o ponteiro (`global_offset`) do evento travado (ou uma cópia roteada para a `x-dead-letter-exchange` configurada).

* **Headers / `application_properties` de Diagnóstico:** Ao entregar a mensagem na DLQ, o broker injeta:

  * `x-aggregate-id` / `group_id`: ID do agregado afetado (ex: `pedido-101`).

  * `x-event-version` / `group_sequence`: Versão do evento no agregado.

  * `x-global-offset`: Posição original no `EventLogStore`.

  * `x-original-queue`: Nome da fila de origem (ex: `fila.faturamento`).

  * `x-dlq-reason`: Motivo (`max_retries_exceeded`, `rejected_no_requeue`, `ack_timeout` ou `preceding_event_dead_lettered`).

  * `x-retry-count`: Quantidade de tentativas executadas antes do desvio.

  * `x-failed-at`: Timestamp UTC do encaminhamento à DLQ.

### 6.4 Reprocessamento Seguro (*Redrive* com Estado `DrainingDLQ`)

Para impedir que novos eventos da Exchange furem a frente durante o reprocessamento da DLQ:

1. O operador (ou ferramenta administrativa) aciona o *redrive* para um `AggregateId` (ou para toda a DLQ).

2. O `QueueActor` grava no `QueueStateStore` a transição do agregado de `Quarantined` para **`DrainingDLQ`** e injeta os ponteiros da DLQ na frente da sub-fila na ordem exata de versão, zerando o `retry_count`.

3. Enquanto o agregado estiver em `DrainingDLQ`, **novos eventos vindos da Exchange para aquele `AggregateId` são estacionados em um buffer posterior** (nunca intercalados com o replay da DLQ).

4. Somente quando todos os eventos oriundos da DLQ receberem `ACK` confirmado é que o `QueueActor` transiciona o agregado para `Active` no `QueueStateStore` e libera o buffer de eventos novos na sequência correta.

## 7. Resiliência, Proteções contra Catástrofes e Contrato de Consistência

Em sistemas distribuídos, o broker controla o lock em memória, mas não controla pausas de *Garbage Collector*, partições de rede, quedas de energia nem o banco de dados do consumidor. Esta seção define os mecanismos centrais no **Broker** e o contrato obrigatório no **Consumidor** para evitar corrupção silenciosa de estado.

### 7.1 Fencing Token (`x-lock-epoch`) contra Consumidor Zumbi (*Split-Brain*)

* **Cenário de falha:** O Consumidor A adquire o lock de `pedido-101 (v1)` e congela por 40s (pausa de GC ou travamento de CPU), ou permanece conectado a um Líder recém-particionado (Raft ou Lease vencido). O `ack_timeout` estoura (ou ocorre reinício/troca de Líder); o broker entrega `v1` e depois `v2` ao Consumidor B, que grava `v2` no banco. Em seguida, o Consumidor A acorda e dispara o `UPDATE` atrasado de `v1`, sobrescrevendo `v2`.

* **Defesa no Broker (`queue/in_flight.rs`):** O token combina o mandato atual de liderança (`leader_epoch`) nos 32 bits mais significativos com um sequencial local nos 32 bits inferiores:

```text
x-lock-epoch = (leader_epoch << 32) | sequencial_local
  onde leader_epoch = local_boot_epoch (single-node v0.1)
    ou leader_epoch = lease_epoch      (PostgreSQL HA com DB Lease — Fase 2)
    ou leader_epoch = raft_term        (Multi-Raft em conectores locais — Fase 3)
```

A cada aquisição de lock (incluindo reentregas após timeout, reinício ou failover de líder), o `QueueActor` injeta esse valor no header/propriedade **`x-lock-epoch`** (junto com `x-event-version`). Assim, qualquer token emitido após um reinício ou troca de Líder é matematicamente maior que qualquer token emitido anteriormente. Qualquer `Basic.Ack` tardio de lock revogado é descartado.

* **Defesa no Consumidor:** Toda mutação no banco de dados da projeção valida atomicamente a ordem monotônica de versão e/ou o fencing token (`WHERE aggregate_id = $1 AND last_version < $2 AND last_lock_epoch <= $3`). Se `0` linhas forem afetadas por epoch/versão obsoleta, a escrita zumbi é rejeitada sem corromper o estado.

### 7.2 Persistência de Estado da Fila (`QueueStateStore`) contra Crash do Broker

* **Cenário de falha:** Se o processo Rust sofrer `OOM kill` ou falta de energia enquanto `in_flight`, `retry_count` e `quarantined_aggregates` existirem apenas na RAM, um `ACK` recém-enviado pode ser perdido, o `retry_count` de uma *poison pill* volta para `0` em loop infinito após cada crash, ou um agregado em quarentena volta a aceitar novos eventos após o reinício.

* **Defesa no Broker:** Toda mudança durável da fila (`AckCommitted`, `RetryIncremented`, `LockEpochAdvanced`, `AggregateQuarantined`, `AggregateDrainingDlq`, `AggregateActivated`) é persistida no `QueueStateStore` antes de avançar a máquina de estados — nativamente via `queue_state.wal` com `CRC32` (replicado por quórum no Multi-Raft na Fase 3) ou via transação `COMMIT` em `queue_state` (no conector PostgreSQL HA na Fase 2).

### 7.3 Sweeper de Timeout e Heartbeat Obrigatório (`queue/sweeper.rs`)

* **Cenário de falha (*Lock Leak*):** Um pod consumidor perde energia abruptamente sem enviar TCP `FIN`/`RST`. Sem detecção ativa, o lock de `pedido-101` ficaria preso na RAM indefinidamente, bloqueando o agregado sem acionar a DLQ.

* **Defesa no Broker:**

  1. **Heartbeat obrigatório:** O handshake AMQP rejeita `heartbeat = 0` (0-9-1) ou `idle-time-out = 0` (1.0), impondo um teto máximo de silêncio (ex: `x-min-heartbeat-sec`, padrão `15s`). Conexões sem batimento por $2\times$ o intervalo são encerradas e todos os seus locks são revogados imediatamente.

  2. **Sweeper periódico:** Uma *task* de timer no `QueueActor` varre periodicamente (ex: a cada `500 ms` via *min-heap* de deadlines) locks em `in_flight` cujo tempo excedeu `x-ack-timeout-ms`, revogando o lock, invalidando o `delivery_tag` anterior, persistindo o incremento de `retry_count` no `QueueStateStore` e reentregando ou enviando à DLQ.

### 7.4 Proibição de `auto_ack` e Proteção de Rebalanceamento (*Sticky*)

* **Rejeição de `no_ack=true`:** Em filas com ordenação por `AggregateId`, o broker **rejeita** qualquer comando `Basic.Consume(no_ack=true)` (AMQP 0-9-1) ou entrega pré-liquidada (`settled=true` no AMQP 1.0) com erro de protocolo (`PreconditionFailed`), impedindo perda silenciosa de eventos antes do `COMMIT` no consumidor.

* **Precedência de Lock no Rebalanceamento (`sticky`):** Quando um novo consumidor entra ou sai da fila no modo `sticky`, o anel de *Consistent Hash* é recalculado apenas para novos despachos. Se `pedido-101 (v1)` ainda possui um lock ativo com o Consumidor A, o `QueueActor` bloqueia a migração do evento seguinte de `pedido-101` para o Consumidor C até que o lock de A seja concluído ou revogado.

### 7.5 Contrato de Idempotência e Defesa no Consumidor

Como o broker oferece garantia **At-Least-Once** ordenada por `AggregateId`, todo serviço consumidor deve cumprir cinco regras de contrato:

1. **Idempotência Transacional (Crash antes do `ACK`):**
   Se o consumidor fizer `COMMIT` no banco e morrer antes de o `Basic.Ack` sair pela placa de rede, o broker reentregará o evento. O consumidor deve registrar `(aggregate_id, event_version)` ou `global_offset` em uma tabela `processed_events` **dentro da mesma transação SQL** da atualização de negócio. Em caso de violação de chave primária (evento duplicado), o consumidor descarta o reprocessamento e envia `ACK` normalmente.

2. **Validação Monotônica de Versão e Fencing Token (Compatível com Lacunas de Versão):**
   Na mesma transação SQL, o consumidor verifica `last_lock_epoch <= x-lock-epoch` (bloqueando consumidor zumbi e líder particionado) e valida **`last_version < event_version`** (ordem estritamente crescente). Em exchanges filtradas (**Direct**, **Topic** e **Headers**), lacunas legítimas de versão (ex: salto de `v1` para `v3` porque `v2` não casou com o binding) são aceitas normalmente enquanto qualquer regressão (`v3` $\rightarrow$ `v1`) é bloqueada. A checagem contígua (`event_version == last_version + 1`) só deve ser aplicada em consumidores de exchanges **Fanout** (sem filtragem) que consomem desde a versão inicial.

3. **ACK somente pós-COMMIT:**
   O `basic_ack` (ou `Accepted`) só é enviado após a confirmação do `COMMIT` no banco de dados — nunca antes nem em *thread* paralela sem sincronização.

4. **Isolamento de Efeitos Colaterais Externos:**
   Chamadas HTTP/RPC externas (ex: gateway de pagamento, envio de e-mail) devem enviar `Idempotency-Key: {aggregate_id}:{event_version}` ou ser despachadas via padrão *Transactional Outbox* do próprio consumidor, evitando cobranças duplicadas durante retentativas antes da DLQ.

5. **Integridade de Cache Local (Modo `sticky`):**
   Consumidores que mantêm estado em RAM devem aplicar mutações em cópias imutáveis ou **invalidar imediatamente o cache do `AggregateId`** em qualquer exceção antes de responder `NACK`/`Reject`, impedindo que um erro de banco deixe memória corrompida para a próxima tentativa.

> **Recomendação de Produto (Middleware Auxiliar):** Como a consistência ponta a ponta depende de o serviço consumidor cumprir corretamente as regras 1 a 3 acima, é altamente recomendável fornecer uma biblioteca/middleware leve para **Python/Pika** (sem exigir SDK proprietário de protocolo) que encapsule automaticamente a validação de `x-lock-epoch`, a tabela `processed_events` e o *graceful shutdown* (`SIGTERM` + `Basic.Cancel`).

## 8. Autoscaling de Consumidores com KEDA (Kubernetes)

O **KEDA** (*Kubernetes Event-driven Autoscaling*) escala os PODs consumidores de `0` para `1` diretamente via controller e de `1` para `N` alimentando o HPA (*Horizontal Pod Autoscaler*) a partir de métricas expostas pelo broker.

### 8.1 Regra Crítica: Nunca Escalar pelo Total de Mensagens

Em filas ordenadas por `AggregateId`, escalar pela profundidade bruta da fila (`total_messages`) causa superprovisionamento e desperdício de recursos:

* **Exemplo:** Se entrarem $10.000$ eventos na fila, mas todos pertencerem ao mesmo `pedido-101`, o paralelismo máximo real é $1$. Escalar para 50 PODs deixaria 49 PODs completamente ociosos aguardando o lock em voo de `pedido-101`.

### 8.2 Métrica Exata: `active_aggregates` (`queue/metrics.rs`)

O `QueueActor` calcula o paralelismo real da fila em tempo $O(1)$ usando a união de agregados com trabalho pendente ou em andamento:

$$
\text{active\_aggregates} = \left| \left( \{ a \in \text{subfilas} \mid \text{len}(a) > 0 \} \cup \text{in\_flight} \right) \setminus \text{quarantined\_aggregates} \right|
$$

*(Em filas no modo híbrido com `x-require-aggregate-id: false`, a métrica soma adicionalmente a contagem de mensagens na raia sem lock).*

* **Inclusão de `in_flight`:** Obrigatória para evitar *scale-down* prematuro quando todos os agregados ativos já foram despachados para os PODs e as sub-filas pendentes ficaram momentaneamente vazias.

* **Exclusão de `quarantined_aggregates`:** Obrigatória para impedir que uma *poison pill* estacionada na quarentena mantenha PODs ligados indefinidamente sem trabalho real.

* **Alinhamento de réplicas:** O valor alvo (`targetValue`) no KEDA deve corresponder ao `prefetch_count` (AMQP 0-9-1) ou `link-credit` (AMQP 1.0) configurado em cada POD. Com `targetValue = 5` e $40$ `active_aggregates`, o KEDA calcula $\lceil 40 / 5 \rceil = 8$ PODs.

* **Resiliência durante failover (Raft ou DB Lease):** Durante a janela transitória de eleição de líder ou expiração/troca de *lease*, o endpoint `/keda/queues/{nome}` retorna HTTP `503 Service Unavailable` (ou erro gRPC `Unavailable`), nunca `0`. O KEDA trata erros transitórios de coleta preservando o número atual de réplicas sem acionar *scale-down* indevido.

### 8.3 Endpoints HTTP e gRPC para Integração com o KEDA (`admin/`)

O broker expõe a métrica `active_aggregates` através de interfaces complementares na camada administrativa:

| Scaler do KEDA | Interface no Broker (Rust) | Contrato / Detalhes | Quando usar | 
| ----- | ----- | ----- | ----- | 
| **`metrics-api`** *(Padrão v0.1)* | `admin/http.rs` (Axum `:8080`) | `GET /keda/queues/{nome}` retorna JSON: `{"queue": "...", "active_aggregates": 42, "in_flight": 15, "quarantined": 1}`. | **Mais simples para a v0.1** — dispensa Prometheus ou geração de stubs gRPC. | 
| **`external` / `external-push`** | `admin/keda_grpc.rs` (Tonic `:9090`) | Implementa o serviço gRPC oficial `externalscaler.ExternalScaler` (`IsActive`, `GetMetricSpec`, `GetMetrics` e `StreamIsActive`). | **Scale-from-zero instantâneo** — o `QueueActor` notifica o KEDA por push assim que o primeiro evento entra na fila, sem esperar o `pollingInterval`. | 
| **`prometheus`** | `admin/http.rs` (Axum `:8080`) | `GET /metrics` expõe os gauges `broker_queue_active_aggregates{queue="..."}`, `broker_queue_quarantined_aggregates{queue="..."}` e `broker_queue_max_aggregate_depth{queue="..."}`. | Clusters que já centralizam telemetria e alertas em Prometheus/Grafana. | 
| **`rabbitmq`** *(Opcional)* | `admin/http.rs` (Axum `:8080`) | Emula `GET /api/queues/{vhost}/{nome}` populando `messages_ready` com o valor de `active_aggregates`. | Compatibilidade imediata com manifestos KEDA legados de equipes vindas do RabbitMQ. | 

### 8.4 Exemplo de Manifesto `ScaledObject` (Kubernetes)

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: faturamento-consumer-scaler
spec:
  scaleTargetRef:
    name: faturamento-worker
  pollingInterval: 10            # Consulta o broker a cada 10s (ou 0ms via external-push gRPC)
  cooldownPeriod: 180            # Aguarda 3 min em 0 antes de reduzir para 0 réplicas
  minReplicaCount: 0             # Permite scale-to-zero (use 1 para latência mínima)
  maxReplicaCount: 20
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleDown:
          stabilizationWindowSeconds: 300  # Evita efeito sanfona (especialmente no modo sticky)
  triggers:
    - type: metrics-api
      metadata:
        targetValue: "5"                   # Alinhado ao prefetch_count / link-credit do POD
        activationTargetValue: "1"
        url: "http://meu-broker-service:8080/keda/queues/fila.faturamento"
        valueLocation: "active_aggregates"
```

### 8.5 Regras de Scale-Down Seguro e Graceful Shutdown

Reduzir PODs abruptamente sem drenar os eventos em voo causa revogação desnecessária de locks, disparos de `ack_timeout`, reprocessamentos e invalidação de cache. Para manter consistência total durante o *scale-down*:

1. **Sequência Obrigatória de `SIGTERM` no Consumidor:**
   Ao receber `SIGTERM` do Kubernetes, o serviço consumidor deve:

   * **Parar de aceitar novos agregados:** Enviar `Basic.Cancel` (AMQP 0-9-1 / Pika) ou reduzir `link-credit` para `0` via frame `Flow` (AMQP 1.0). O `QueueActor` remove o consumidor da rotação de novos despachos sem derrubar o canal.

   * **Drenar eventos em voo:** Finalizar as transações SQL dos eventos já recebidos em memória e enviar todos os `Basic.Ack` / `Accepted` pendentes.

   * **Encerrar limpo:** Fechar o canal e a conexão TCP ordenadamente antes de encerrar o processo (`exit 0`).

2. **Alinhamento de `terminationGracePeriodSeconds` com `x-ack-timeout-ms`:**
   No `Deployment` do Kubernetes, configure `terminationGracePeriodSeconds` **estritamente maior** que `x-ack-timeout-ms` (ex: se `x-ack-timeout-ms = 30000`, defina `terminationGracePeriodSeconds: 45`). Isso impede o Kubernetes de enviar `SIGKILL` antes da conclusão dos `ACK`s em voo e evita *split-brain* ou incremento falso de `retry_count`.

3. **Estabilização no Modo `sticky` (*Consistent Hash*):**
   Cada POD adicionado ou removido no modo `sticky` remapeia parte do anel de hash e aquece/descarta caches em RAM. Configure `scaleDown.stabilizationWindowSeconds` elevado (ex: `300s`) no `ScaledObject` para evitar *thrashing* de rebalanceamento, confiando na precedência da tabela `in_flight` no broker para impedir concorrência durante a migração.

## 9. Alta Disponibilidade, Replicação e Failover (Multi-Raft vs. DB Lease)

A estratégia de alta disponibilidade adapta-se automaticamente ao conector de armazenamento escolhido via trait `LeadershipCoordinator`:

* **Modo Single-Node (v0.1 sobre `fs_log`):** Usa `cluster/local.rs`, que persiste e incrementa um `local_boot_epoch` no disco a cada reinício do broker, mantendo o contrato de `x-lock-epoch` idêntico desde o Dia 1.

* **Conector Externo com HA (`postgres` — Fase 2):** Delega replicação, durabilidade e backup ao PostgreSQL HA (ex.: RDS Multi-AZ / Patroni) e usa **Lease de Liderança (`cluster/lease.rs`)** para garantir escritor/despachante único por Exchange/Fila sem precisar de Multi-Raft.

* **Conectores Locais Distribuídos (`fs_log`, `embedded_kv`, `hybrid` — Fase 3):** Usam consenso **Multi-Raft (`openraft`)** em clusters de 3 ou 5 nós para replicar dados e eleger líderes.

### 9.1 Arquitetura Multi-Raft e Separação de Estado (Conectores Locais — Fase 3)

Para evitar o gargalo de um único Líder global processando todo o cluster, o broker particiona o consenso em grupos independentes:

* **Grupo 0 (`metadata_group.rs`):** Grupo Raft leve e dedicado que armazena a topologia (exchanges, filas, bindings, políticas de DLQ, tamanho de segmento e configuração ativa de compressão por exchange) e o mapa de roteamento indicando qual nó lidera cada grupo de dados.

* **Grupos de Dados (1 por Exchange/Partição):** Cada Exchange (e suas filas associadas, ou partições por hash de `AggregateId`) forma seu próprio grupo Raft de 3 ou 5 réplicas. Assim, o Nó 1 lidera `pedidos.log`, o Nó 2 lidera `pagamentos.log` e o Nó 3 lidera `estoque.log`, distribuindo CPU, rede e I/O pelo cluster.

| Dado / Estrutura | Replicado via Raft? | Justificativa Técnica | 
| ----- | ----- | ----- | 
| **`exchange.log` / KV (Eventos)** | **Sim** | Fonte da verdade do Event Sourcing; todos os nós constroem deterministicamente o mesmo `VersionGuard` e o cache `x-message-id`. Lotes comprimidos com LZ4 reduzem tráfego de `AppendEntries`. | 
| **`queue_state.wal` (Estado da Fila)** | **Sim** | Preserva `ACK`s confirmados, `retry_count`, `quarantined_aggregates`, `DrainingDLQ` e ponteiros da DLQ após a queda de qualquer nó. | 
| **Topologia e Codecs (Grupo 0)** | **Sim** | Garante que todos os nós compartilhem exatamente as mesmas Exchanges, Filas, Bindings, políticas de compressão e mapa de líderes. | 
| **Conexões TCP e tabela `in_flight`** | **Não (Efêmero)** | Locks em voo pertencem às sessões TCP ativas do Líder. Quando o Líder cai, as sessões encerram juntas e o novo Líder assume com `in_flight` limpo, reentregando apenas o que ainda não teve `ACK` commitado no Raft. | 

* **Compactação diferenciada no `raft_storage.rs`:** O grupo Raft do `queue_state.wal` executa **snapshots periódicos** (`InstallSnapshot`) para descartar `ACK`s antigos e limitar o uso de disco. Já o `exchange.log` preserva os segmentos históricos imutáveis exigidos pelo Event Sourcing — segmentos fechados (`64–256 MB`) são recompactados com Zstd e sincronizados para nós que retornam de longas indisponibilidades via *object storage* (S3) com controle de banda, evitando tempestades de `InstallSnapshot` sobre o Líder.

### 9.2 Fluxo de Escrita por Quórum e Proxy Transparente (`cluster/proxy.rs`)

Diferente do Kafka (em que o cliente descobre e conecta diretamente ao líder da partição), clientes **Pika (AMQP 0-9-1)** e **AMQP 1.0** conectam em um único endereço (*Load Balancer* ou *Kubernetes Service*) e podem cair em um nó **Seguidor** (tanto no modo Multi-Raft quanto no modo DB Lease).

1. **Proxy Transparente:** Se um cliente conecta no Nó 2 (não-líder) para publicar ou consumir de um recurso liderado pelo Nó 1, o `cluster/proxy.rs` consulta o mapa de líderes (Grupo 0 ou `leadership_leases`) e encaminha o `CoreCommand` internamente para o Nó 1 sobre a malha gRPC/TCP privada entre brokers. Os líderes são balanceados uniformemente entre os nós para limitar a taxa de *forwarding*.

2. **Validação no Líder:** O Líder verifica `x-expected-version` no `VersionGuard` e checa o cache `idempotency.rs` (`x-message-id`). Conflitos reais são rejeitados imediatamente antes da replicação.

3. **Replicação em Lote (`AppendEntries` + *Group Commit* + LZ4):** No modo Multi-Raft, o Líder agrupa escritas concorrentes em um lote único por milissegundo, comprime o lote (quando `x-compression-codec` estiver ativo e o lote ultrapassar o limiar do *Adaptive Bypass*), grava no seu segmento local e dispara `AppendEntries` já comprimido em paralelo aos Seguidores — economizando banda *cross-AZ* e I/O de disco simultaneamente.

4. **Commit por Quórum e Confirmação:** Assim que a maioria simples ($\lfloor N/2 \rfloor + 1$ nós) conclui o `fsync` em disco e confirma ao Líder, a entrada é marcada como *committed*, aplicada na máquina de estados e só então o broker responde `Basic.Ack` (*Publisher Confirm*) ou `Accepted` (AMQP 1.0) ao cliente.

### 9.3 Failover Automático do Líder e Recuperação dos Componentes (Multi-Raft)

Quando o Líder de um grupo cai ou perde conectividade, o cluster se recupera automaticamente (pausa típica de $200\text{ ms}$ a $1\text{ s}$) com **zero perda de eventos confirmados**:

1. **Detecção por silêncio:** Os Seguidores param de receber os *heartbeats* periódicos do Líder (ex: `raft_heartbeat_ms = 50`).

2. **Timeout aleatório:** Cada Seguidor aguarda um `raft_election_timeout_ms` sorteado (ex: $150\text{ ms}$ a $300\text{ ms}$) para evitar empates simultâneos.

3. **Votação com garantia de integridade do log:** O candidato incrementa o `raft_term` e solicita votos (`RequestVote`). Um nó só vota em candidatos cujo log esteja **pelo menos tão atualizado quanto o seu**, garantindo matematicamente que o novo Líder detém todos os eventos e `ACK`s que atingiram quórum.

4. **Assunção, elevação do `x-lock-epoch` e atualização do Grupo 0:** Eleito por maioria, o novo Líder atualiza o Grupo 0, inicializa `in_flight` vazio e passa a emitir `x-lock-epoch = (raft_term << 32) | sequencial_local` no novo termo — invalidando qualquer escrita atrasada oriunda do antigo Líder zumbi.

| Componente | Estado no instante da queda do Líder | Recuperação automática | 
| ----- | ----- | ----- | 
| **Eventos confirmados (`Basic.Ack`)** | Já persistidos na maioria dos nós (ou commitados no PostgreSQL HA). | **Intactos.** Novo Líder herda o histórico completo, `VersionGuard` e `x-message-id` idênticos. | 
| **Escrita em trânsito (ambígua)** | Produtor desconecta sem receber `Ack` nem `Nack`. | Produtor reconecta e reenvia com o mesmo `x-expected-version` e `x-message-id` (Seção 9.4). | 
| **Consumidores e `in_flight`** | Locks em RAM do antigo Líder desaparecem; sessões diretas caem. | Novo Líder lê o `QueueStateStore`, gera `x-lock-epoch` no novo `leader_epoch` e reentrega eventos sem `ACK` confirmado. | 
| **Proxy (clientes em nó não-líder)** | Canal interno com o antigo Líder retorna erro. | Atualiza destino via Grupo 0 / `leadership_leases` ou fecha o canal AMQP com erro recuperável para reconexão limpa do Pika. | 
| **KEDA (autoscaling)** | Endpoint `/keda/queues/{nome}` pode responder HTTP `503` durante a transição. | KEDA ignora erro transitório e mantém a contagem atual de PODs sem acionar *scale-down* falso. | 

### 9.4 Tratamento de Escrita Ambígua no Produtor (`x-message-id`)

* **Cenário de falha:** O produtor envia `pedido-101 (expected_version = 1)`. O Líder consegue persistir/replicar o evento, mas cai um milissegundo antes de enviar o frame `Basic.Ack` de volta ao produtor. Ao reconectar e tentar reenviar o mesmo evento, o produtor receberia um falso `VersionConflict` sem saber se o evento já foi gravado por ele mesmo ou por outro serviço concorrente.

* **Defesa no Broker (`exchange/idempotency.rs` e `UNIQUE` no DB):** O produtor envia um UUID único no header **`x-message-id`** (ou propriedade nativa `message_id` no AMQP 1.0) junto com `x-expected-version`. O `ExchangeActor` persiste esse `message_id` no `EventLogStore` e mantém um cache em memória com os últimos IDs confirmados por `AggregateId`.

* **Regra de desambiguação no retry:**

  * Se `expected_version` estiver desatualizada, mas **`x-message-id` corresponder ao evento já gravado** para aquela transição do agregado, o broker reconhece o retry seguro e devolve **`Basic.Ack` / `Accepted` idempotente** sem duplicar o evento.

  * Se `x-message-id` for diferente (ou omitido), o broker devolve **`VersionConflict`**, sinalizando conflito real de concorrência com outro produtor.

### 9.5 Retorno de Nó Particionado e Extensão Pre-Vote (Multi-Raft)

* **Comportamento de Líder particionado (Zumbi):** Se o Nó 1 não travou, mas ficou isolado da rede, ele não consegue formar quórum e falha ao tentar commitar novas escritas. Ao restabelecer a rede e receber *heartbeat* do novo Líder com `raft_term` superior, o Nó 1 abdica imediatamente da liderança (*step down*), trunca qualquer entrada local que não atingiu quórum e replica o delta perdido.

* **Extensão Pre-Vote (`raft_pre_vote = true` no `openraft`):** Sem Pre-Vote, um nó isolado da rede incrementa seu `raft_term` repetidamente tentando virar candidato; quando a rede volta, esse termo inflado forçaria o Líder saudável a renunciar e causaria uma eleição desnecessária. Com o **Pre-Vote habilitado**, o nó primeiro consulta silenciosamente os pares sem incrementar seu termo — só inicia uma eleição real se confirmar que a maioria concorda que não há um Líder ativo saudável.

### 9.6 Tolerância a Falhas e Dimensionamento de Cluster Multi-Raft (3 vs. 5 Nós)

Por usar consenso Raft, o cluster em conectores locais prioriza **consistência forte sobre disponibilidade (sistema CP)**: se o número de nós online cair abaixo do quórum, o grupo bloqueia novas escritas e `ACK`s para impedir *split-brain* ou perda de eventos até que o quórum seja restabelecido.

| Tamanho do Cluster ($N$) | Quórum Necessário ($\lfloor N/2 \rfloor + 1$) | Falhas Simultâneas Toleradas | Cenário Recomendado e Comportamento Acima do Limite | 
| ----- | ----- | ----- | ----- | 
| **3 nós** | 2 nós | **1 nó** | **Padrão de produção inicial.** Suporta queda de 1 nó sem perda nem parada. Se 2 nós caírem (ex: 1 em manutenção + 1 falha), o único sobrevivente bloqueia escritas até pelo menos 1 nó retornar. | 
| **5 nós** | 3 nós | **2 nós** | **Alta criticidade (distribuídos em 3 AZs).** Permite manter 1 nó em manutenção planejada (upgrade/restart) e ainda tolerar 1 falha inesperada simultânea sem indisponibilidade. | 

> **Regra de paridade:** Evite clusters Multi-Raft com número par de nós (como 2 ou 4). Um cluster de 4 nós exige quórum de 3 e tolera apenas **1 falha** — exatamente a mesma tolerância de 3 nós, porém com maior latência de replicação e maior custo operacional.

### 9.7 Coordenação por Lease de Liderança (`cluster/lease.rs` — Modo PostgreSQL HA, Fase 2)

Quando o broker opera com o conector **`postgres`** (introduzido na Fase 2), o armazenamento e a replicação já são resolvidos pelo banco (PostgreSQL HA / RDS Multi-AZ / Patroni), dispensando o `openraft`. Para rodar $N$ instâncias *stateless* do broker Rust em paralelo com garantia de ordenação por `AggregateId`:

1. **Aquisição e Renovação Atômica:** Cada instância tenta adquirir ou renovar o registro em `leadership_leases` com `x-lease-ttl-ms` (padrão `10000 ms`) e renovação a cada `x-lease-renew-ms` (padrão `3000 ms`, ou seja, $1/3$ do TTL), utilizando sempre o relógio do servidor de banco (`now()` no PostgreSQL) para eliminar vulnerabilidades de *clock skew* entre nós do broker.

2. **Incremento de `lease_epoch` na Troca de Líder:** Somente quando um lease expira (`expires_at < now()`) outro nó assume o recurso executando `UPDATE ... SET owner_node_id = $1, lease_epoch = lease_epoch + 1, expires_at = now() + interval ... WHERE resource_key = $2 AND expires_at < now()`.

3. **Fencing na Escrita e na Entrega:**

   * **Na escrita do `ExchangeActor`:** Todo lote gravado no PostgreSQL valida o `lease_epoch` vigente na mesma transação SQL (impedindo que um broker zumbi com lease vencido insira novos offsets).

   * **Na entrega do `QueueActor`:** O `x-lock-epoch` é composto com `(lease_epoch << 32) | sequencial_local`, bloqueando escritas zumbis nos bancos de projeção dos consumidores exatamente da mesma forma que no Multi-Raft.

4. **Auto-Demissão (*Self-Fencing*):** Se a *task* de renovação de um broker não conseguir renovar o lease antes de uma margem de segurança (ex: restando $25\%$ do TTL), o nó abdica localmente da liderança, encerra os despachos do `QueueActor` e rejeita novas escritas sem aguardar a expiração completa.

## 10. Compressão Dinâmica em Duas Camadas (LZ4 e Zstd)

A compressão em disco não é obrigatória na v0.1 (`Codec = 0x00 None`), mas acelera significativamente escrita, leitura (*Page Cache* mais denso) e replicação Multi-Raft em discos de nuvem (como EBS) e redes *cross-AZ* quando aplicada em **lotes (*batches*)** — desde que o tempo de CPU para comprimir seja menor que o tempo economizado em I/O. *(Nos conectores `fs_log` e `hybrid`, opera no nível de lote de segmento; no conector `postgres`, a compressão de payloads grandes pode complementar a compressão nativa TOAST do PostgreSQL).*

### 10.1 Estratégia em Duas Camadas por Temperatura do Dado

Em vez de forçar um único algoritmo para todo o ciclo de vida do evento, o motor `storage/` separa a compressão em duas camadas:

| Camada | Escopo | Algoritmo / Crate | Perfil de Performance (`lzbench` 1 core) | Objetivo Principal | 
| ----- | ----- | ----- | ----- | ----- | 
| **Índices Fixos** | `{base_offset}.idx` (`offset_index.rs`) | **Nunca comprimido** | Acesso direto `seek` $O(1)$ | Preservar entradas de 8 bytes para saltos instantâneos em disco. | 
| **Camada Quente (*Hot Path*)** | Segmento ativo do `exchange.log` + *group commit* Multi-Raft | **LZ4 (`-1`)** via `lz4_flex` (ou `None` se desativada) | Compressão $\approx 780\text{ MB/s}$, descompressão $\approx 5{,}06\text{ GB/s}$, taxa $\approx 2{,}11\times$ | Menor latência possível na escrita, leitura quase gratuita em CPU (acompanha SSD NVMe) e menor banda no `AppendEntries`. | 
| **Camada Fria (*Cold Segments*)** | Segmentos fechados (`64–256 MB`, somente leitura) via `cold_compactor.rs` | **Zstd (nível `3–6`)** via `zstd` | Compressão $\approx 512\text{ MB/s}$ (nível 1), descompressão $\approx 1{,}57\text{ GB/s}$, taxa $\ge 2{,}90\times$ | Máxima redução de armazenamento para retenção infinita do Event Sourcing e arquivamento em *object storage* (S3), sem impactar a latência dos produtores ativos. | 

*(Opcional para evolução: em exchanges com schemas JSON altamente repetitivos, a camada fria com Zstd suporta dicionários treinados por Exchange, elevando ainda mais a taxa de compressão).*

### 10.2 Cabeçalho Autodescritivo de Lote no `exchange.log`

Para permitir **ativar, trocar (LZ4 $\leftrightarrow$ Zstd) e desativar a compressão em tempo real, sem *downtime* e sem reescrever o histórico antigo**, cada lote gravado nos segmentos `.log` inicia desde a v0.1 com um cabeçalho fixo de **21 bytes nunca comprimido**:

```text
+---------------+-------------+------------------+---------------+------------------+-----------------------+
| Codec (1 B)   | CRC32 (4 B) | BaseOffset (8 B) | RawSize (4 B) | StoredSize (4 B) | Payload (StoredSize B)|
+---------------+-------------+------------------+---------------+------------------+-----------------------+
| 0x00 = None   | Checksum do | Primeiro offset  | Tamanho real  | Tamanho gravado  | Bytes crus (se 0x00)  |
| 0x01 = LZ4    | payload em  | do lote no log   | descomprimido | em disco         | ou comprimidos        |
| 0x02 = Zstd   | disco       | (u64)            | (u32)         | (u32)            | (se 0x01 ou 0x02)     |
+---------------+-------------+------------------+---------------+------------------+-----------------------+
```

#### Desacoplamento Total entre Escrita e Leitura (Toggle Sem Downtime)

* **Na escrita (toggle dinâmico):** Alterar `x-compression-codec` via API administrativa (`PATCH /admin/exchanges/{nome}/config`) ou `$management` (replicado pelo Grupo 0 ou tabela de metadados) afeta **exclusivamente os novos lotes** a partir daquele instante. Ao desativar (`"none"`), o `ExchangeActor` simplesmente passa a gravar os próximos lotes com `Codec = 0x00` sem interromper conexões nem reescrever blocos anteriores.

* **Na leitura (consumo, *replay* e *recovery*):** O leitor do `master_log.rs` ignora a configuração atual da Exchange. Ele lê os 21 bytes de cabeçalho, valida o `CRC32` sobre os `StoredSize` bytes gravados em disco, verifica o teto de segurança de `RawSize` (`x-max-batch-raw-bytes`, padrão `16 MB`, contra bomba de descompressão) e despacha o decodificador exclusivamente a partir do byte `Codec` daquele lote. Um mesmo segmento de `64–256 MB` pode conter lotes mistos (`0x00` $\rightarrow$ `0x01` $\rightarrow$ `0x02` $\rightarrow$ `0x00`) de forma transparente.

* **Preservação do histórico ao desativar:** Desligar a compressão **não descomprime** o histórico já gravado, evitando tempestades de I/O e explosão súbita de disco. Os decodificadores (`lz4_flex` e `zstd`) permanecem sempre compilados no binário do broker para leitura e *replay* de segmentos legados. No *tiering* para S3, o `cold_compactor.rs` **nunca remove** a cópia local antes de validar o upload e o checksum remoto.

### 10.3 Bypass Adaptativo (*Adaptive Bypass*)

Mesmo com a compressão ativada na Exchange (`lz4` ou `zstd`), o módulo `storage/compression.rs` aplica duas proteções automáticas por lote para impedir degradação de CPU ou expansão de dados:

1. **Limiar mínimo de tamanho (`x-compression-min-batch-bytes`, padrão `4096` bytes):** Lotes pequenos (ex: eventos isolados de $200\text{ B}$ em momentos de baixo tráfego) pulam o compressor e são gravados diretamente com `Codec = 0x00 (None)`, preservando latência $p99$ mínima.

2. **Proteção contra alta entropia (dados incompressíveis):** Se o buffer comprimido resultante tiver tamanho maior ou igual ao tamanho original ($\text{compressed\_len} \ge \text{raw\_len}$, típico de payloads já criptografados, imagens ou binários compactados), o escritor descarta o resultado comprimido e grava os bytes originais com `Codec = 0x00 (None)`.

## 11. Avaliação Completa de Riscos de Catástrofes, Mitigações e Testes de Caos

As catástrofes em um broker distribuído de Event Sourcing concentram-se em **quatro eixos estruturais**: (1) perda de eventos confirmados, (2) quebra da linha do tempo do `AggregateId`, (3) corrupção por escrita zumbi (*split-brain*) e (4) indisponibilidade em cascata (OOM, disco cheio, exaustão de descritores/inodes, saturação de pool SQL ou perda de quórum). Esta seção consolida a matriz completa por **serviço e etapa**, as **barreiras obrigatórias por fase** e o **plano de Chaos Engineering**.

### 11.1 Matriz de Riscos por Serviço e Etapa

#### Etapa 1 — Produtor e Borda Dual-Protocol (`sniffer.rs`, `protocol/`)

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Escrita ambígua no failover** | Conexão cai após `Publish` sem retornar `Ack`/`Nack`; retry gera falso `VersionConflict` ou duplicata se a versão não foi travada. | Crítico $\rightarrow$ Baixo | Header `x-message-id` (UUID) com cache idempotente (ou `UNIQUE` no DB), somado a `x-expected-version`. | Kill do Líder exatamente após persistência/quórum e antes do envio do frame `Basic.Ack`. | 
| **Exaustão de sockets (*Slowloris*)** | Clientes abrem milhares de conexões TCP sem concluir os 8 bytes do header ou sem enviar heartbeats, esgotando descritores e RAM. | Alto $\rightarrow$ Médio | Timeout rígido no `sniffer.rs` (`5 s`), limite máximo de conexões por IP/vhost, *heartbeat* obrigatório e `ulimit -n` elevado (`1048576`). | Teste de stress abrindo milhares de conexões parciais sem finalizar o header. | 
| **OOM por *Backpressure* na `WriteHalf`** | Consumidor lento para de ler do socket enquanto o broker acumula eventos em memória na fila de saída da conexão. | Crítico $\rightarrow$ Médio | Canal `mpsc` limitado por conexão + respeito estrito ao `prefetch_count` / `link-credit`; ao atingir o teto, pausar despacho ou encerrar sessão. | Consumidor travado sem consumir buffer TCP sob alta taxa de publicação. | 
| **Vazamento de tradução *Cross-Protocol*** | Metadados internos (`x-aggregate-id`, `x-match`) vazam como headers de negócio ou se perdem entre AMQP 0-9-1 e 1.0. | Médio $\rightarrow$ Baixo | Normalização única em `CoreCommand`, filtro ignorando chaves `x-` no roteamento **Headers** e suíte *cross-protocol*. | Testes ponta a ponta publicando em AMQP 1.0 e consumindo via Pika (e vice-versa). | 

#### Etapa 2 — Exchange-as-a-Log, Roteamento e Conectores de Armazenamento (`exchange/`, `storage/`)

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Corrupção parcial do `exchange.log` (`fs_log`)** | Queda de energia ou `SIGKILL` durante gravação deixa bytes truncados no final do segmento ativo ou `.idx` dessincronizado. | Crítico $\rightarrow$ Baixo | Cabeçalho fixo de 21 bytes com `CRC32` sobre `StoredSize`; no boot, validar/truncar blocos incompletos do último segmento e reconstruir o final do `.idx`. | Chaos test disparando `SIGKILL` repetidamente durante escrita intensa. | 
| **Exaustão de descritores (`EMFILE`), inodes (`ENOSPC`) ou `vm.max_map_count`** | Milhares de segmentos abertos simultaneamente ou proliferação de arquivos pequenos derrubam o broker com `EMFILE`/`ENOMEM` ou esgotam inodes do `ext4`. | Crítico $\rightarrow$ Baixo | Segmentos de `64–256 MB` (nunca 1 arquivo por `AggregateId`), **Pool LRU de *file handles*** (`128`/Exchange), volumes **XFS**, `ulimit -n 1048576` e `vm.max_map_count 262144`. | Teste de stress rotacionando 2.000 segmentos e executando replays concorrentes sob `ulimit` restrito. | 
| **Lacuna de visibilidade no PostgreSQL (`BIGSERIAL` — Fase 2)** | Transações paralelas com `BIGSERIAL` fazem `COMMIT` fora de ordem, fazendo leitores de cursor pularem offsets permanentemente. | Crítico $\rightarrow$ Baixo | Proibir `BIGSERIAL`; alocar `global_offset` serialmente no `ExchangeActor` líder protegido por `lease_epoch` e gravar lotes ordenados. | Teste de concorrência publicando milhares de eventos e validando leitura contínua sem saltos de offset. | 
| **Saturação de pool de conexões SQL (`postgres` — Fase 2)** | Replays históricos e escritas disputam o mesmo pool `sqlx`, travando *heartbeats* de lease e causando falsos failovers. | Alto $\rightarrow$ Baixo | Pools `sqlx` separados (pool dedicado prioritário para `leadership_leases` + escritas *hot path* e pool limitado para *replays*). | Disparo de múltiplos `x-replay-from: 0` durante carga de escrita monitorando renovação de lease. | 
| **Explosão de RAM (`VersionGuard` e `aggregate_idx`)** | Carregar milhões de `AggregateId`s e seus offsets integralmente em `HashMap` na RAM derruba o broker por OOM e atrasa o startup. | Crítico $\rightarrow$ Baixo | Persistir `aggregate_idx` em disco por segmento (ou delegar ao KV/PostgreSQL) e usar cache LRU limitado no `VersionGuard` com fallback no `EventLogStore`. | Benchmark de carga com $10$ milhões de `AggregateId`s distintos e medição de RSS/boot. | 
| **Disco cheio e perda no *Tiering* S3** | Volume atinge `100%` (espaço ou inodes) falhando o `fsync`; ou segmento local é removido antes de confirmar persistência no S3. | Crítico $\rightarrow$ Baixo | *Circuit breaker* de escrita em `85%`, rotação (`64–256 MB`), Zstd frio e validação de upload + checksum no S3 antes de apagar cópia local. | Simulação de volume em `90%` e queda de rede durante upload de segmento frio. | 
| **Bomba de descompressão ou codec órfão** | Lote corrompido declara `RawSize` de gigabytes causando OOM; ou atualização do binário remove decodificador antigo (`0x01`/`0x02`). | Alto $\rightarrow$ Baixo | Validar `CRC32` antes de descomprimir, impor teto `x-max-batch-raw-bytes` (`16 MB`) antes de alocar e manter todos os codecs compilados. | *Fuzzing* de cabeçalhos binários malformados no `master_log.rs`. | 
| **Duplicação de ponteiro em Topic/Headers** | Dois bindings da mesma fila casam com o mesmo evento e enfileiram o mesmo `global_offset` duas vezes na sub-fila. | Alto $\rightarrow$ Baixo | Deduplicação obrigatória via `HashSet<QueueId>` no retorno do `router.rs`. | Teste unitário com múltiplos bindings sobrepostos na mesma fila. | 
| **Tempestade de I/O em Replay e Zstd** | Múltiplos serviços disparam `x-replay-from: 0` e `cold_compactor` compete por IOPS, degradando latência $p99$ do *hot path*. | Alto $\rightarrow$ Médio | *I/O throttling* configurável (`x-replay-io-limit-mbps`) em leitores históricos e prioridade reduzida no `cold_compactor.rs`. | Replay simultâneo de 5 filas durante carga máxima de escrita de produtores. | 

#### Etapa 3 — Fila (`QueueActor`), Locks e DLQ (`queue/`)

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Perda de `ACK`, `retry_count` ou quarentena em crash** | Estado mantido apenas na RAM faz *poison pills* zerarem tentativas em loop infinito após cada reinício do broker. | Crítico $\rightarrow$ Baixo | Persistir `Ack`, `RetryIncrement`, `Quarantine` e `DrainingDLQ` no `QueueStateStore` (`queue_state.wal` com snapshots ou tabela `queue_state`). | Restart forçado (`SIGKILL`) com eventos em quarentena e retries parciais. | 
| **Lock preso silenciosamente (*Lock Leak*)** | Consumidor perde energia sem enviar `TCP FIN`/`RST`; o lock do `AggregateId` fica retido na RAM indefinidamente. | Crítico $\rightarrow$ Baixo | Exigir `heartbeat` AMQP e rodar `sweeper.rs` periódico revogando locks vencidos acima de `x-ack-timeout-ms`. | Drop silencioso de pacotes via `iptables` simulando perda de energia do consumidor. | 
| **Furo na quarentena e *redrive* fora de ordem** | Chega `v3` da Exchange enquanto `v1` e `v2` estão na DLQ (ou durante reprocessamento manual), furando a sequência do agregado. | Crítico $\rightarrow$ Baixo | Checagem síncrona de `quarantined_aggregates` na entrada da fila e estado `DrainingDLQ` com buffer separado durante o *redrive*. | Publicação concorrente de `v3` durante cascata de `v1`/`v2` e durante *redrive*. | 
| **Colisão no rebalanceamento *Sticky Hash*** | Entrada ou saída de consumidor altera o dono no anel de hash enquanto o antigo ainda processa `v1`, liberando `v2` em paralelo. | Alto $\rightarrow$ Baixo | Tabela `in_flight` tem precedência absoluta sobre o hash: a migração do `AggregateId` só ocorre após o lock ativo encerrar. | Escalonamento dinâmico de consumidores sob tráfego contínuo por agregado. | 
| **Congestionamento por *Hot Key*** | Um único `AggregateId` concentra grande parte do volume; como é serial, sua sub-fila cresce sem limite pressionando RAM. | Médio $\rightarrow$ Médio | Expor métrica `broker_queue_max_aggregate_depth`, alertas operacionais e revisão de granularidade do agregado no domínio. | Teste de carga enviesada (distribuição Zipf) monitorando memória e latência. | 

#### Etapa 4 — Serviço Consumidor, Banco de Projeção e Integrações

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Consumidor Zumbi (*Split-Brain* de escrita)** | Consumidor A congela (GC/rede), perde o lock por timeout e grava `v1` no banco depois que o Consumidor B já gravou `v2`. | Crítico $\rightarrow$ Baixo | Validar `x-lock-epoch` (*fencing token*) e versão com `UPDATE` condicional atômico (`last_version < v AND last_lock_epoch <= epoch`). | Pausa forçada de consumidor com `SIGSTOP`/`SIGCONT` acima de `x-ack-timeout-ms`. | 
| **Falsa falha por lacuna de versão (*Version Gaps*)** | Exchanges Direct, Topic e Headers pulam versões intermediárias (`v1` $\rightarrow$ `v3`); consumidor que exige sequência contígua joga eventos válidos na DLQ. | Alto $\rightarrow$ Baixo | Adotar validação **monotônica crescente** (`last_version < v`) em filas filtradas; usar contígua apenas em Fanout. | Teste de integração com binding Topic filtrando `v2` de uma sequência `v1/v2/v3`. | 
| **Crash pós-`COMMIT`/pré-`ACK` ou `auto_ack`** | Reentrega aplica efeito duas vezes (débito duplicado); `auto_ack=true` perde eventos definitivamente em quedas. | Crítico $\rightarrow$ Baixo | Tabela `processed_events` na mesma transação SQL e proibição de `no_ack=true` no broker (`PreconditionFailed`). | Injeção de falha no processo consumidor imediatamente após o `COMMIT` SQL. | 
| **Efeito colateral parcial e cache envenenado** | Chamada HTTP externa executa 3 vezes antes da DLQ; no modo *Sticky*, erro após mutação em RAM corrompe o estado local. | Alto $\rightarrow$ Baixo | `Idempotency-Key: {aggregate_id}:{version}` (ou *Transactional Outbox*) e invalidação imediata do cache local em erro. | Simulação de falha no banco após chamada HTTP bem-sucedida em modo *Sticky*. | 

#### Etapa 5 — Coordenação Distribuída, Multi-Raft e DB Lease (`cluster/`)

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Duplo Líder por expiração de Lease / *Clock Skew* (`postgres` — Fase 2)** | Broker 1 sofre pausa longa, lease expira no Postgres, Broker 2 assume; ao acordar, Broker 1 tenta escrever ou entregar eventos antigos. | Crítico $\rightarrow$ Baixo | Usar relógio único do banco (`now()`), *self-fencing* em $25\%$ do TTL, checar `lease_epoch` na transação SQL de escrita e emitir `x-lock-epoch` com `lease_epoch`. | Pausa `SIGSTOP` do Broker Líder acima de `x-lease-ttl-ms` validando rejeição das operações antigas. | 
| **Perturbação por nó particionado (eleições em loop no Raft — Fase 3)** | Nó isolado incrementa `raft_term` repetidamente e, ao reconectar, derruba o Líder saudável interrompendo o cluster. | Alto $\rightarrow$ Baixo | Habilitar extensão **Pre-Vote** (`raft_pre_vote = true`) no `openraft` antes de incrementar o termo. | Partição assimétrica de rede isolando 1 nó e reconectando após minutos. | 
| **Perda de quórum e parada total (sistema CP no Raft — Fase 3)** | Em cluster de 3 nós, 1 nó em manutenção + 1 falha inesperada (2 de 3 fora) bloqueia todas as escritas e `ACK`s. | Crítico $\rightarrow$ Médio | Adotar clusters de **5 nós em 3 AZs** para cargas críticas, tolerando até 2 falhas simultâneas. | Simulação de manutenção planejada somada à queda abrupta de 1 nó adicional. | 
| **Split-Brain de `x-lock-epoch` pós-failover** | Novo Líder reinicia contador sequencial em 1, emitindo tokens menores que os do Líder anterior. | Crítico $\rightarrow$ Baixo | Compor o token como `(leader_epoch << 32) \| sequencial_local` (local, `lease_epoch` ou `raft_term`), garantindo monotonicidade estrita. | Failover forçado de Líder validando que o novo `x-lock-epoch` rejeita escritas do mandato anterior. | 
| **Tempestade de `InstallSnapshot` no retorno de nó** | Seguidor offline por horas satura rede e disco do Líder ao replicar gigabytes de eventos históricos. | Alto $\rightarrow$ Baixo | Snapshots Raft apenas para `queue_state.wal`; sincronizar segmentos fechados do `exchange.log` via S3 com controle de banda. | Desligar 1 seguidor por período prolongado sob carga e medir impacto no retorno. | 
| **Sobrecarga do Proxy Transparente** | Maioria dos clientes Pika cai em nós não-líderes, dobrando latência e tráfego interno entre brokers. | Médio $\rightarrow$ Baixo | Distribuir líderes (grupos Raft ou leases) uniformemente entre os nós e monitorar taxa de *forwarding*. | Benchmark comparando tráfego direto no Líder vs. via Load Balancer balanceado. | 

#### Etapa 6 — Autoscaling KEDA e Kubernetes (`admin/`, K8s)

| Risco de Catástrofe | Causa e Impacto | Risco (Bruto $\rightarrow$ Residual) | Mitigação Obrigatória | Validação / Teste de Caos | 
| ----- | ----- | ----- | ----- | ----- | 
| **Morte abrupta no Scale-Down (`SIGKILL`)** | Kubernetes mata POD antes de drenar `ACK`s em voo, disparando timeouts, reentregas e risco de consumidor zumbi. | Crítico $\rightarrow$ Baixo | Tratar `SIGTERM` com `Basic.Cancel` (ou `link-credit = 0`), drenar transações e configurar `terminationGracePeriodSeconds > x-ack-timeout-ms`. | Scale-down forçado no K8s monitorando zero `ack_timeout` e zero reentrega indevida. | 
| **Escala falsa por volume bruto ou quarentena** | Escalar por total de mensagens (de um único agregado) ou contar DLQ sobe PODs ociosos indefinidamente. | Alto $\rightarrow$ Baixo | Escalar exclusivamente por `active_aggregates` (sub-filas ativas $\cup$ `in_flight` $\setminus$ `quarantined_aggregates`). | Injeção de 10.000 eventos de 1 agregado + 100 agregados em quarentena verificando escala $= 1$. | 
| **Scale-down falso durante failover (Raft / Lease)** | Endpoint de métricas responde `0` durante a ausência de líder e faz o KEDA remover PODs sob carga. | Alto $\rightarrow$ Baixo | Retornar HTTP `503` (ou gRPC `Unavailable`) durante eleições/troca de lease; o KEDA preserva a contagem atual diante de erros transitórios. | Failover forçado de líder simultâneo ao ciclo de polling do KEDA. | 
| **Efeito sanfona (*Thrashing*) no modo *Sticky*** | Oscilação rápida de réplicas invalida continuamente o cache local em RAM dos consumidores. | Médio $\rightarrow$ Baixo | Configurar `stabilizationWindowSeconds: 300` no *scale-down* e `cooldownPeriod` conservador no `ScaledObject`. | Carga em rajadas (*bursts*) verificando estabilidade da contagem de réplicas. | 

### 11.2 Riscos Dominantes e Barreiras Inegociáveis por Fase

Cada fase do roadmap introduz uma classe distinta de falha. Nenhuma fase deve avançar para produção sem satisfazer suas barreiras obrigatórias (*Exit Gates*):

1. **Fase 1 — MVP em Arquivos Locais com *Storage Traits* (v0.1 $\rightarrow$ v0.2) (Ameaça dominante: SPOF de disco, corrupção local em crash e falhas de lock):**

   * *Barreiras obrigatórias:* as 4 fronteiras inegociáveis definidas na Seção 13.1 implementadas desde o primeiro commit; abstração `EventLogStore` e `QueueStateStore`; conector local **`fs_log`** (rotação `64–256 MB`, Pool LRU de *file handles*, cabeçalho de 21 bytes com `CRC32` + truncamento seguro do último segmento, `.idx` não comprimido); `queue_state.wal` durável (`ACK`, `retry_count`, `quarantined_aggregates`, `DrainingDLQ`); `local_boot_epoch` monotônico no `x-lock-epoch`; proibição de `no_ack=true`; *heartbeat* obrigatório + `sweeper.rs`; timeout no `sniffer.rs` + *backpressure* na `WriteHalf`; deduplicação por `HashSet` no roteador; *Adaptive Bypass* (`< 4 KB`) e teto `RawSize` (`16 MB`) ao ligar LZ4/Zstd na v0.2.

2. **Fase 2 — Conectores de Banco (`PostgreSQL HA`, `embedded_kv`, `hybrid`), AMQP 1.0 e Operação em Escala (Ameaça dominante: OOM sob carga, lacunas de offset/pools SQL, picos $p99$ e colisão em rebalanceamento):**

   * *Barreiras obrigatórias:* conector **`postgres` HA** (alocação serializada de `global_offset` sem `BIGSERIAL`, `UNIQUE` constraints, pools `sqlx` segregados) + **`cluster/lease.rs`** (relógio do DB, `lease_epoch` e *self-fencing*); conectores **`embedded_kv`** e **`hybrid`**; `aggregate_idx` fora da RAM + cache LRU no `VersionGuard`; provisionamento em **XFS** com tuning `ulimit -n 1048576` e `vm.max_map_count 262144` nos conectores locais; *I/O throttling* no replay e prioridade reduzida no `cold_compactor.rs`; precedência absoluta de `in_flight` no *Sticky Hash*; *graceful shutdown* (`SIGTERM` + `Basic.Cancel`) validado com KEDA.

3. **Fase 3 — Cluster Multi-Raft e Tiering S3 (Ameaça dominante: *split-brain*, perda de quórum e divergência disco/S3):**

   * *Barreiras obrigatórias:* `openraft` com **Pre-Vote** habilitado para conectores locais; `x-lock-epoch` ancorado em `raft_term`; `x-message-id` validado contra escrita ambígua; topologia de **5 nós em 3 AZs** para cargas críticas; *circuit breaker* de disco (`85%` de espaço e inodes) e protocolo de *tiering* seguro (upload + checksum confirmados no S3 antes de remover segmento local); HTTP `503` / gRPC `Unavailable` no KEDA durante eleições.

### 11.3 Suíte Mínima de Testes de Caos (*Chaos Engineering*)

Antes da liberação de cada fase, o pipeline de validação deve executar os seguintes cenários automatizados:

* **Caos de Disco Local, Compressão e Processo (Fase 1):** Loop de `SIGKILL` durante publicação e consumo intensos validando integridade de `exchange.log`, `.idx` e `queue_state.wal` no boot; rotação de centenas de segmentos + replays concorrentes sob `ulimit -n` baixo provando eficácia do Pool LRU; *fuzzing* de cabeçalhos corrompidos (`CRC32` e `RawSize`); queda silenciosa via `iptables DROP` para validar `heartbeat` e `sweeper.rs`; pausa `SIGSTOP`/`SIGCONT` em consumidor acima de `x-ack-timeout-ms`.

* **Caos de Conectores Externos, DB Lease e Kubernetes (Fase 2):** Mesma suíte de conformidade (*conformance suite*) das *Storage Traits* passando identicamente sobre `fs_log`, `postgres` e `embedded_kv`; teste de concorrência no PostgreSQL comprovando ausência de lacunas de `global_offset`; pausa `SIGSTOP` em broker líder acima de `x-lease-ttl-ms` provando bloqueio de escrita zumbi via `lease_epoch`; scale-down forçado no Kubernetes comprovando drenagem sem `SIGKILL`.

* **Caos Distribuído Multi-Raft e S3 (Fase 3):** Partição assimétrica de rede (isolamento e reconexão de nó provando ausência de eleição espúria com Pre-Vote); kill do Líder entre quórum e `Basic.Ack` validando idempotência via `x-message-id`; simulação de disco em `90%` + falha no upload para S3 comprovando atuação do *circuit breaker* sem perda de segmento.

## 12. Resumo das Configurações, Propriedades e Tuning de OS

| Chave / Propriedade | AMQP 0-9-1 | AMQP 1.0 / KEDA / Admin / Cluster / OS | Tipo | Descrição | 
| ----- | ----- | ----- | ----- | ----- | 
| `x-storage-backend` | `exchange_declare` (argument) | `$management` / Broker config | `String` | Conector plugável da Exchange: `"fs_log"` (padrão desde v0.1), ou `"postgres"`, `"embedded_kv"`, `"hybrid"` (Fase 2). | 
| `x-require-aggregate-id` | `exchange_declare` (argument) | `$management` / config | `bool` | `true` (padrão, Event Sourcing estrito) ou `false` (modo híbrido com raia sem lock). | 
| `x-segment-max-bytes` | `exchange_declare` (argument) | `$management` / HTTP Admin | `u64` | Tamanho alvo para rotação de segmentos (`fs_log` / `hybrid`): `67108864` (`64 MB`, padrão) a `268435456` (`256 MB`, até `512 MB`). | 
| `x-max-open-segments-per-exchange` | — | Broker storage config | `usize` | Capacidade do Pool LRU de segmentos fechados abertos por Exchange (padrão `128`), prevenindo `EMFILE`. | 
| `x-compression-codec` | `exchange_declare` (argument) | `$management` / HTTP Admin | `String` | Codec ativo para novos lotes na camada quente: `"none"` (`0x00`, v0.1), `"lz4"` (`0x01`) ou `"zstd"` (`0x02`, v0.2+). Alterável sem *downtime*. | 
| `x-compression-min-batch-bytes` | `exchange_declare` (argument) | `$management` / HTTP Admin | `u32` | Limiar do *Adaptive Bypass* (padrão `4096` bytes): lotes menores gravam em `0x00 (None)`. | 
| `x-cold-compression-codec` | `exchange_declare` (argument) | `$management` / HTTP Admin | `String` | Codec de recompactação em segundo plano para segmentos fechados (`64–256 MB`: `"none"` ou `"zstd"`, nível `3–6`). | 
| `x-max-batch-raw-bytes` | — | Broker storage config | `u32` | Teto máximo de `RawSize` aceito antes de descomprimir (padrão `16777216` / `16 MB`) contra bomba de descompressão. | 
| `x-disk-circuit-breaker-pct` | — | Broker storage config | `u8` | Percentual de ocupação de disco ou inodes (padrão `85%`) que aciona bloqueio preventivo de novas publicações. | 
| `x-replay-io-limit-mbps` | — | Broker storage config | `u32` | Limite de banda de leitura (MB/s) para *replays* históricos (`x-replay-from`) protegendo o *hot path*. | 
| `x-sniffer-timeout-ms` | — | Broker server config | `u64` | Timeout máximo (padrão `5000 ms`) para envio dos 8 bytes iniciais na porta `5672` contra *Slowloris*. | 
| `x-match` | `queue_bind` (argument, Headers) | `$management` / `Attach` filter | `String` | `"all"` (AND) ou `"any"` (OR) para avaliação de atributos em Exchanges **Headers**. | 
| `x-aggregate-id` | `basic_publish` (header) | `group_id` (ou `application_properties`) | `String` | Identificador da entidade para versionamento e ordenação em todos os tipos de Exchange. | 
| `x-expected-version` | `basic_publish` (header) | `group_sequence` (ou `application_properties`) | `u64` | Versão esperada para concorrência otimista (`0` para criação). | 
| `x-message-id` | `basic_publish` (header ou `message_id`) | `message_id` (propriedade nativa) | `String` | UUID opcional para tornar retries do produtor idempotentes após queda do líder. | 
| `x-lock-epoch` | `basic_deliver` (header, read-only) | `application_properties` (read-only) | `u64` | *Fencing token* monotônico (`(leader_epoch << 32) \| seq`) contra consumidor zumbi e failover. | 
| `x-dispatch-mode` | `queue_declare` (argument) | `$management` / config | `String` | `"dynamic"` (lock *in-flight*) ou `"sticky"` (*Consistent Hash* por consumidor). | 
| `x-replay-from` | `queue_bind` (argument) | `Attach` filter / `$management` | `u64` | `global_offset` inicial para reprocessar histórico da Exchange (inclui reavaliação de headers). | 
| `x-dead-letter-exchange` | `queue_declare` (argument) | `$management` / config | `String` | Exchange de destino para mensagens travadas. | 
| `x-dead-letter-routing-key` | `queue_declare` (argument) | `$management` / config | `String` | Routing key usada ao encaminhar mensagens à DLQ. | 
| `x-max-retries` | `queue_declare` (argument) | `$management` / config | `u32` | Número máximo de tentativas (persistidas no `QueueStateStore`) antes da DLQ (ex: `3`). | 
| `x-ack-timeout-ms` | `queue_declare` (argument) | `$management` / config | `u64` | Tempo limite para confirmação antes de o `sweeper.rs` revogar o lock. | 
| `x-dlq-policy` | `queue_declare` (argument) | `$management` / config | `String` | `"cascade-aggregate"` (quarentena persistente isolada por fila) ou `"message-only"`. | 
| `x-min-heartbeat-sec` | Broker config / `Connection.Tune` | Broker config / `Open.idle-time-out` | `u16` | Intervalo máximo obrigatório de silêncio antes de derrubar sockets mortos. | 
| `active_aggregates` | `GET /keda/queues/{nome}` | gRPC `ExternalScaler` / `/metrics` | `u64` | Métrica de paralelismo real usada pelo KEDA (`(pendentes U in_flight) \ quarentena`). | 
| `x-lease-ttl-ms` / `x-lease-renew-ms` | — | Broker cluster config (`lease.rs`, Fase 2) | `u64` | TTL (padrão `10000 ms`) e intervalo de renovação (`3000 ms`) do Lease de Liderança no PostgreSQL HA. | 
| `db_pool_max_connections` | — | Broker connector config (`postgres`, Fase 2) | `u32` | Limite de conexões `sqlx` (com pools segregados para *leases*/*hot path* vs. *replays* históricos). | 
| `raft_heartbeat_ms` | — | Broker cluster config (`openraft`, Fase 3) | `u64` | Intervalo de heartbeat do Líder Raft para os Seguidores (ex: `50 ms`). | 
| `raft_election_timeout_ms` | — | Broker cluster config (`openraft`, Fase 3) | `u64` | Faixa aleatória para início de eleição após silêncio do Líder (ex: `150–300 ms`). | 
| `raft_pre_vote` | — | Broker cluster config (`openraft`, Fase 3) | `bool` | `true` (obrigatório) para impedir que nós isolados perturbem líderes saudáveis ao voltar. | 
| `ulimit -n` (`RLIMIT_NOFILE`) | — | Linux / Container limits | `u64` | Recomendado `1048576` para suportar conexões AMQP + Pool LRU de segmentos sem erro `EMFILE`. | 
| `vm.max_map_count` | — | Linux `sysctl` (nós K8s) | `u64` | Recomendado `262144` caso `mmap` seja habilitado na leitura dos índices `.idx`. | 

## 13. Estratégia de Implementação Incremental (v0.1), Fronteiras Inegociáveis e Desenvolvimento com IA

A especificação completa deste broker cobre um conjunto extenso de capacidades distribuídas (Dual-Protocol, 4 tipos de Exchange, motor de disco próprio com LZ4/Zstd, conectores de banco como PostgreSQL HA, Multi-Raft e KEDA). Para evitar o **"efeito segundo sistema"** sem cair em dívida técnica que trave a evolução futura, a execução segue um princípio rigoroso: **cortar implementações na v0.1, mas nunca cortar fronteiras arquiteturais**.

### 13.1 As 4 Fronteiras Arquiteturais Inegociáveis (Desde o Commit 1)

O que prende um projeto em um beco sem saída não é adiar um conector ou protocolo, mas deixar detalhes de infraestrutura (`fs::File`, `amq-protocol`, SQL ou Raft) vazarem para o núcleo. Mantendo estas quatro fronteiras limpas desde o primeiro commit (custo estrutural de poucas centenas de linhas), todas as evoluções futuras entram como *plug-ins*, sem reescrita do núcleo:

| Fronteira | Contrato Travado no Dia 1 | Comportamento na v0.1 | Ganho na Evolução | 
| ----- | ----- | ----- | ----- | 
| **1. Protocolo** (`sniffer.rs` + `CoreCommand`) | Leitor de 8 bytes na porta `5672` traduzindo frames para um `enum CoreCommand` 100% neutro. | Atende AMQP 0-9-1 (Pika); recusa conexões AMQP 1.0 educadamente. `ExchangeActor` e `QueueActor` **nunca** importam `amq-protocol`. | Adicionar AMQP 1.0 (Fase 2) vira apenas criar `protocol/amqp10/` emitindo o mesmo `CoreCommand`. | 
| **2. Armazenamento** (`EventLogStore` + `QueueStateStore`) | Toda leitura/escrita de eventos e estado de fila passa pelas *Storage Traits*, com o modelo interno já carregando `routing_key`, `headers` e `message_id`. | Implementa apenas o conector local **`fs_log`** (segmentos `.log`/`.idx` + `queue_state.wal`) atrás das *traits*, sem acoplar detalhes de arquivo no roteador nem na fila. | Plugar **PostgreSQL HA** (Fase 2), `embedded_kv` ou `hybrid` exige apenas injetar a nova implementação da *trait*. | 
| **3. Liderança** (`LeadershipCoordinator`) | Atores recebem apenas um `leader_epoch: u64` monotônico para compor `x-lock-epoch`. | `cluster/local.rs` persiste e incrementa um `local_boot_epoch` em disco a cada inicialização do broker. | Migrar para **DB Lease (`lease_epoch`)** no PostgreSQL (Fase 2) ou **Multi-Raft (`raft_term`)** (Fase 3) apenas troca a origem do `u64` — o `QueueActor` nem percebe a mudança. | 
| **4. Roteamento** (`ExchangeRouter`) | Assinatura única `route(routing_key: &str, headers: &HeaderMap) -> HashSet<QueueId>`. | Implementa `Direct` e `Fanout` retornando `HashSet<QueueId>` deduplicado. | Plugar `TopicTrie` e `Headers` (`x-match`) na v0.2 não altera a assinatura nem o fluxo de entrega da Exchange. | 

### 13.2 Recorte Recomendado para a v0.1 (Armazenamento em Arquivos Primeiro)

Para colocar um binário Rust autossuficiente e ultrarrápido no ar sem depender de infraestrutura externa, validando a proposta de valor com microsserviços Python/Pika reais:

1. **Borda:** Apenas **AMQP 0-9-1 (Pika)** atrás do `sniffer.rs` + `CoreCommand`.

2. **Persistência Local (`fs_log`):** Apenas o conector **Arquivos Locais** atrás das *Storage Traits* — `segment_manager.rs` (`64–256 MB` + Pool LRU), cabeçalho autodescritivo de 21 bytes com `Codec = 0x00 (None)` e `CRC32`, `.idx` não comprimido e `queue_state.wal` — entregando latência sub-milissegundo e zero dependência de banco externo desde o Dia 1. Conectores de banco (**PostgreSQL HA + DB Lease**), compressão LZ4/Zstd e Multi-Raft entram nas fases seguintes sem refatoração do núcleo.

3. **Roteamento e Fila:** Apenas **`Direct` e `Fanout`** + **`QueueActor`** completo (`in_flight`, `x-lock-epoch`, `sweeper.rs` e DLQ com `cascade-aggregate` + `DrainingDLQ`) + endpoint HTTP **`GET /keda/queues/{nome}`**.

### 13.3 Diretrizes para Desenvolvimento Assistido por IA

Mesmo com desenvolvimento integralmente assistido por IA, fatiar a entrega atrás dessas quatro fronteiras continua sendo obrigatório — e na prática torna-se **ainda mais crítico**:

* **O gargalo muda de escrita para prova:** A IA elimina o gargalo de digitar milhares de linhas de Rust, mas não elimina o gargalo de **depurar e provar correção em sistemas distribuídos**. Gerar protocolo, disco, `in_flight` e Multi-Raft em uma única tacada torna quase impossível isolar a causa raiz de uma *race condition* ou perda de evento.

* **Onde a IA brilha:** Implementando **um módulo isolado por vez** a partir de um contrato fechado (uma *trait* ou `enum`), acompanhado de suítes abrangentes de testes unitários e de conformidade (ex: *"implementar `storage/connectors/fs_log/master_log.rs` com CRC32 e 15 testes de truncamento"* ou *"implementar `TopicTrie` com casos de borda `*` e `#`"*).

* **Onde a IA tropeça (pontos de auditoria obrigatória em Rust/Tokio):** Acoplamento simultâneo de múltiplas camadas assíncronas, `Mutex` mantido através de pontos `.await` (causando *deadlocks* silenciosos), cálculos incorretos de slice em `CRC32`/offsets binários e não-determinismo em máquinas de estado Raft.

* **Fluxo operacional recomendado:**

  1. Travar os contratos da fatia (tipos, `CoreCommand`, *traits*).

  2. Gerar **uma única fatia isolada** com a IA + sua suíte de testes unitários/integração e *conformance tests*.

  3. Validar a fatia ponta a ponta (incluindo testes de falha/caos daquela camada) e congelá-la com testes automatizados verdes.

  4. Só então avançar para a próxima fatia (plugando `Topic`/`Headers` + LZ4/Zstd na v0.2, `PostgreSQL HA` + AMQP 1.0 na Fase 2 e Multi-Raft na Fase 3, um de cada vez).

## 14. Roteiro de Evolução (Roadmap)

1. **Fase 1A — v0.1 Fatia Vertical Enxuta (Fronteiras Travadas + Pika + `fs_log` em Arquivos + DLQ + KEDA HTTP):**

   * Estabelecimento das **4 fronteiras inegociáveis** desde o primeiro commit (`sniffer.rs` + `CoreCommand`, `EventLogStore`/`QueueStateStore`, `LeadershipCoordinator` via `cluster/local.rs` e `ExchangeRouter::route -> HashSet<QueueId>`).

   * Adaptador **AMQP 0-9-1** mínimo compatível com Pika (`amq-protocol` + `tokio`), exigindo `heartbeat > 0`, aplicando *backpressure* na `WriteHalf`, rejeitando `no_ack=true` e suportando `Basic.Cancel` para *graceful shutdown*.

   * Conector local **`fs_log`** (zero dependência externa): `segment_manager.rs` com segmentos `64–256 MB`, Pool LRU de *file handles*, cabeçalho autodescritivo de 21 bytes (`Codec = 0x00 None` reservando `0x01`/`0x02`) com `CRC32` + truncamento seguro no boot, persistência de `headers` + `message_id`, `.idx` não comprimido e `queue_state.wal`.

   * Roteadores **`Direct`** e **`Fanout`**, `QueueActor` com sub-filas isoladas por `AggregateId`, modo `dynamic`, tabela `in_flight` com **fencing token (`x-lock-epoch`)**, `sweeper.rs` de `ack_timeout`, DLQ com quarentena persistente (`cascade-aggregate` + `DrainingDLQ`) e `GET /keda/queues/{nome}` (`axum`).

   * **Exit Gate de Caos (v0.1):** suíte de conformidade das *Storage Traits* rodando sobre `fs_log`, loop de `SIGKILL` durante escrita/consumo local validando integridade de `exchange.log`, `.idx` e `queue_state.wal`, rotação de segmentos sob `ulimit -n` restrito, queda silenciosa (`iptables DROP`), `SIGSTOP` em consumidor, furo na quarentena e *redrive* concorrente.

2. **Fase 1B — v0.2 Completude de Roteamento e Compressão Dinâmica (`Topic`/`Headers` + LZ4/Zstd):**

   * Extensão de `exchange/router.rs` com **`TopicTrie`** (`*` e `#`) e **`Headers`** (`x-match=all/any` ignorando chaves `x-`), cache `idempotency.rs` (`x-message-id`) e flag `x-require-aggregate-id` (modo híbrido com raia *lock-free*).

   * Ativação da compressão dinâmica sobre o cabeçalho de 21 bytes já reservado na v0.1 (`storage/compression.rs` + `cold_compactor.rs`): **LZ4** (`lz4_flex`) na camada quente com **Adaptive Bypass** (`< 4 KB` e alta entropia), teto `RawSize` (`16 MB`), recompactação assíncrona com **Zstd** nos segmentos fechados (`64–256 MB`) e toggle em tempo real sem *downtime*.

   * Middleware auxiliar leve (opcional) para consumidores Python/Pika encapsulando validação de `x-lock-epoch`, tabela `processed_events` e drenagem em `SIGTERM`.

   * **Exit Gate de Caos (v0.2):** *fuzzing* de cabeçalhos comprimidos (`CRC32` e `RawSize`), leitura mista de segmentos (`0x00`/`0x01`/`0x02`), múltiplos bindings sobrepostos e lacunas de versão.

3. **Fase 2 — Conectores de Banco (`PostgreSQL HA` + `embedded_kv` + `hybrid`), AMQP 1.0, KEDA Push e Modo Sticky:**

   * Conector **`postgres` HA** (`sqlx` com pools segregados, `UNIQUE` VersionGuard, alocação serializada de `global_offset` sem `BIGSERIAL`) + **`cluster/lease.rs`** (Lease de Liderança com `lease_epoch`, relógio do DB e *self-fencing*), além dos conectores **`embedded_kv`** (`RocksDB`/`redb`/`fjall`) e **`hybrid`** (`fs_log` no *hot path* + KV/DB para `aggregate_idx` e `queue_state`) + proxy transparente (`cluster/proxy.rs`) para clusters multi-nó.

   * Adaptador **AMQP 1.0** (`fe2o3-amqp-types`) plugado ao `sniffer.rs` e ao `CoreCommand` com mapeamento de `group_id`, `group_sequence`, `message_id`, `subject`, `application_properties`, `x-lock-epoch`, *Outcomes*, `link-credit` (incluindo drenagem com `link-credit = 0`) e nó `$management`, coberto por suíte *cross-protocol*.

   * Escalabilidade de índices, disco e OS: `aggregate_idx` fora da RAM, cache LRU no `VersionGuard`, *I/O throttling* para *replays* históricos, *circuit breaker* de disco/inodes (`85%`) e manifests com **XFS**, `ulimit -n 1048576` e `vm.max_map_count 262144`.

   * **KEDA External Scaler gRPC** (`tonic` com `StreamIsActive`) para *scale-from-zero* instantâneo, `/metrics` Prometheus (incluindo `broker_queue_max_aggregate_depth`) e modo `sticky` (*Consistent Hash*) com precedência de `in_flight`, **Snapshots** por `AggregateId` e consulta direta `ReadAggregate`.

   * **Exit Gate de Caos (Fase 2):** mesma suíte de conformidade das *Storage Traits* passando identicamente em `fs_log`, `postgres` e `embedded_kv`, teste de concorrência sem lacunas de offset no PostgreSQL, `SIGSTOP` em líder acima de `x-lease-ttl-ms`, teste de carga com $10$ milhões de agregados, replay concorrente sob escrita intensa e *scale-down* forçado no Kubernetes.

4. **Fase 3 — Cluster Multi-Raft para Conectores Locais e Tiering S3 (3 e 5 Nós):**

   * Integração do **`openraft`** com **Pre-Vote** habilitado atrás de `LeadershipCoordinator`, Grupo 0 de metadados (`metadata_group.rs`, replicando também `x-storage-backend`, `x-compression-codec` e `x-segment-max-bytes`) e Grupos de Dados replicando lotes já comprimidos dos conectores `fs_log`/`embedded_kv`/`hybrid` com *group commit* por quórum (recomendação de **5 nós em 3 AZs** para alta criticidade).

   * Elevação automática de `x-lock-epoch = (raft_term << 32) | sequencial_local` no failover de líder, desambiguação de escritas via `x-message-id` e retorno HTTP `503` / gRPC `Unavailable` no KEDA durante eleições.

   * Particionamento de Exchanges por hash do `AggregateId` e *tiered storage* em S3 (confirmando upload e checksum antes de remover segmentos locais e usando S3 para sincronia de seguidores atrasados).

   * **Exit Gate de Caos (Fase 3):** partição assimétrica de rede, kill do Líder entre quórum e `Basic.Ack`, `SIGSTOP`/`SIGCONT` em consumidor contra escrita zumbi e falha de rede durante upload de segmento frio para S3.