//! Broker configuration: `GUARAMQ_*` environment variables and the
//! equivalent command-line arguments (`--data-dir ./data`, `--amqp-addr ...`).

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub amqp_addr: String,
    pub admin_addr: String,
    /// KEDA External Scaler gRPC (empty disables).
    pub grpc_addr: String,
    pub advertise_grpc: String,
    pub max_connections: usize,
    /// `x-sniffer-timeout-ms` (default 5000 ms).
    pub sniffer_timeout: Duration,
    /// Heartbeat proposed in `Connection.Tune` (seconds).
    pub heartbeat_sec: u16,
    /// Largest heartbeat accepted from the client (`0` is always refused).
    pub max_heartbeat_sec: u16,
    pub frame_max: u32,
    pub channel_max: u16,
    pub username: String,
    pub password: String,
    pub segment_max_bytes: u64,
    pub max_open_segments: usize,
    pub max_batch_raw_bytes: u32,
    pub disk_circuit_breaker_pct: u8,
    /// RSS above which publishes are refused; `None` = 80% of the cgroup
    /// memory limit (off without a limit), `Some(0)` = off.
    pub memory_high_watermark: Option<u64>,
    /// Pending pointers per queue kept in RAM; the rest of the backlog is
    /// read back from the log as consumers drain it (0 = no limit).
    pub queue_resident_limit: usize,
    pub default_max_retries: u32,
    pub default_ack_timeout_ms: u64,
    pub default_prefetch: u16,
    pub sweeper_interval_ms: u64,
    /// In-memory LRU of recent `x-message-id`s per exchange (the persistent
    /// index behind it is unbounded by this value).
    pub idempotency_cache_capacity: usize,
    /// First AMQP connection id of this node (Multi-Raft: `node_id << 40`,
    /// so connection-scoped state forwarded between nodes never collides).
    pub connection_id_base: u64,
    /// Named users with permissions (JSON); empty = development mode
    /// (`--username`/`--password`, full access, admin open).
    pub users_file: String,
    /// TLS: node certificate and key (PEM); enables AMQPS and admin HTTPS.
    pub tls_cert: String,
    pub tls_key: String,
    /// Mutual TLS: CA that client certificates must chain to.
    pub tls_client_ca: String,
    /// AMQPS listener (used when TLS is configured).
    pub amqps_addr: String,
    /// Keep the plain AMQP listener when TLS is configured.
    pub amqp_plain: bool,
    /// Serve the admin port over HTTPS when TLS is configured.
    pub admin_tls: bool,
    /// CA bundle used to verify HTTPS S3 endpoints (default: system bundle).
    pub s3_ca_file: String,
    /// Retention pass period (ms).
    pub retention_interval_ms: u64,
    /// Root directory of `POST /admin/backup` (empty = disabled).
    pub backup_dir: String,
    /// Backup restored at startup when the broker/cluster has no topology.
    pub restore_from: String,
    /// Point-in-time cut of `restore_from` (0 = whole backup).
    pub restore_until_ms: u64,
    /// Authentication service (built at startup from the options above).
    pub auth: Option<std::sync::Arc<crate::auth::Auth>>,
    pub wal_snapshot_every: usize,
    /// `fs_log` (single node) or `postgres` (PostgreSQL HA + lease cluster).
    pub storage_backend: String,
    /// `x-replay-io-limit-mbps` for historical replays (0 = unlimited).
    pub replay_io_limit_mbps: u64,
    /// Dedicated threads for log, queue WAL and Raft log writes.
    pub io_write_threads: usize,
    /// Decoded log batches kept in memory for deliveries (0 disables).
    pub batch_cache_bytes: u64,
    /// Concurrent reads near the head of a log (0 = unlimited).
    pub io_tail_reads: usize,
    /// Concurrent historical reads: replays, lagging queues, tiered
    /// segments (0 = unlimited).
    pub io_historical_reads: usize,
    pub postgres_url: String,
    pub pg_hot_pool: u32,
    pub pg_replay_pool: u32,
    /// Cluster identity and addresses advertised to followers.
    pub node_id: String,
    pub advertise_amqp: String,
    pub advertise_admin: String,
    pub lease_ttl_ms: u64,
    /// Raft mode (Phase 3): node id, RPC address and members
    /// (`id=raft@amqp@admin@grpc,...`).
    pub raft_node_id: u64,
    pub raft_addr: String,
    pub raft_peers: String,
    pub raft_heartbeat_ms: u64,
    /// AppendEntries batches in flight per peer and group (0 = one per
    /// round trip).
    pub raft_append_window: usize,
    pub raft_election_timeout_min_ms: u64,
    pub raft_election_timeout_max_ms: u64,
    pub raft_pre_vote: bool,
    pub raft_snapshot_every: u64,
    /// Local connectors replicated by Raft: fs_log | embedded_kv | hybrid.
    pub raft_local_mode: String,
    /// Number of Raft groups (1 = single group; >1 = Multi-Raft).
    pub raft_groups: u32,
    /// Group of names without a `{hash tag}`.
    pub raft_default_group: u32,
    /// Page-cache budget of the local connectors, split among the groups (MB).
    pub raft_cache_budget_mb: usize,
    /// Cache of events shipped with remote deliveries (MB).
    pub raft_event_cache_mb: usize,
    /// Leader balancing period (ms, 0 = off).
    pub raft_balance_interval_ms: u64,
    /// Replicas of each Multi-Raft group at bootstrap (0 = every node).
    pub raft_replicas: usize,
    /// Replica integrity check period; a data hole triggers a resync (0 = off).
    pub raft_resync_check_ms: u64,
    pub lease_renew_ms: u64,
    /// S3 tiering of closed segments (empty endpoint disables).
    pub s3_endpoint: String,
    pub s3_bucket: String,
    pub s3_region: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub tiering_keep_local_segments: usize,
    /// Bytes of tiered segments downloaded back from S3 kept for reuse.
    pub tiering_cache_bytes: u64,
    /// Page cache of each exchange's aggregate index (`fs_log`), which fills
    /// up to this size and never shrinks.
    pub index_cache_bytes: u64,
    /// Interval between cold compaction rounds (0 disables).
    pub cold_compaction_interval_ms: u64,
    /// Capacity (in aggregated frames) of the `WriteHalf` channel.
    pub outbound_buffer: usize,
    /// Capacity of the per-connection delivery channel.
    pub delivery_buffer: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./data"),
            amqp_addr: "0.0.0.0:5672".into(),
            admin_addr: "0.0.0.0:8080".into(),
            grpc_addr: "0.0.0.0:9090".into(),
            advertise_grpc: String::new(),
            max_connections: 10_000,
            sniffer_timeout: Duration::from_millis(5000),
            heartbeat_sec: 15,
            max_heartbeat_sec: 600,
            frame_max: 131_072,
            channel_max: 2047,
            username: "guest".into(),
            password: "guest".into(),
            segment_max_bytes: 64 * 1024 * 1024,
            max_open_segments: 128,
            max_batch_raw_bytes: 16 * 1024 * 1024,
            disk_circuit_breaker_pct: 85,
            memory_high_watermark: None,
            queue_resident_limit: crate::queue::DEFAULT_RESIDENT_LIMIT,
            default_max_retries: 5,
            default_ack_timeout_ms: 30_000,
            default_prefetch: 1000,
            sweeper_interval_ms: 500,
            idempotency_cache_capacity: 100_000,
            connection_id_base: 0,
            users_file: String::new(),
            tls_cert: String::new(),
            tls_key: String::new(),
            tls_client_ca: String::new(),
            amqps_addr: "0.0.0.0:5671".into(),
            amqp_plain: true,
            admin_tls: true,
            s3_ca_file: String::new(),
            retention_interval_ms: 30_000,
            backup_dir: String::new(),
            restore_from: String::new(),
            restore_until_ms: 0,
            auth: None,
            wal_snapshot_every: 10_000,
            cold_compaction_interval_ms: 30_000,
            s3_endpoint: String::new(),
            s3_bucket: "guaramq".into(),
            s3_region: "us-east-1".into(),
            s3_access_key: String::new(),
            s3_secret_key: String::new(),
            tiering_keep_local_segments: 4,
            tiering_cache_bytes: crate::storage::connectors::fs_log::cold_cache::DEFAULT_CACHE_BYTES,
            index_cache_bytes: crate::storage::connectors::fs_log::aggregate_idx::DEFAULT_INDEX_CACHE_BYTES as u64,
            storage_backend: "fs_log".into(),
            replay_io_limit_mbps: 0,
            io_write_threads: 512,
            batch_cache_bytes: crate::storage::connectors::fs_log::batch_cache::DEFAULT_CAPACITY,
            io_tail_reads: 128,
            io_historical_reads: crate::storage::io_lanes::default_historical_reads(),
            postgres_url: String::new(),
            pg_hot_pool: 16,
            pg_replay_pool: 4,
            node_id: String::new(),
            advertise_amqp: String::new(),
            advertise_admin: String::new(),
            lease_ttl_ms: 10_000,
            raft_node_id: 0,
            raft_addr: "0.0.0.0:7000".into(),
            raft_peers: String::new(),
            raft_heartbeat_ms: 50,
            raft_append_window: 32,
            raft_election_timeout_min_ms: 150,
            raft_election_timeout_max_ms: 300,
            raft_pre_vote: true,
            raft_snapshot_every: 50_000,
            raft_local_mode: "fs_log".into(),
            raft_groups: 1,
            raft_default_group: 0,
            raft_cache_budget_mb: 256,
            raft_event_cache_mb: 64,
            raft_balance_interval_ms: 3000,
            raft_replicas: 0,
            raft_resync_check_ms: 10_000,
            lease_renew_ms: 3_000,
            outbound_buffer: 1024,
            delivery_buffer: 4096,
        }
    }
}

const HELP: &str = "GuaraMQ v0.1 — broker Exchange-as-a-Log (AMQP 0-9-1 / Pika)

Opções (ou variáveis GUARAMQ_<NOME>, ex.: GUARAMQ_DATA_DIR):
  --data-dir <path>                 Diretório de dados (./data)
  --amqp-addr <host:port>           Endereço AMQP (0.0.0.0:5672)
  --admin-addr <host:port>          HTTP admin/KEDA/métricas (0.0.0.0:8080)
  --grpc-addr <host:port>           KEDA External Scaler gRPC (0.0.0.0:9090; vazio desliga)
  --max-connections <n>             Limite de conexões (10000)
  --sniffer-timeout-ms <ms>         Timeout do cabeçalho de 8 bytes (5000)
  --heartbeat-sec <s>               Heartbeat proposto (15)
  --max-heartbeat-sec <s>           Maior heartbeat aceito (600)
  --frame-max <bytes>               frame_max negociado (131072)
  --username / --password           Credenciais PLAIN (guest/guest)
  --segment-max-bytes <bytes>       x-segment-max-bytes padrão (67108864)
  --max-open-segments <n>           Pool LRU por exchange (128)
  --max-batch-raw-bytes <bytes>     Teto de RawSize (16777216)
  --disk-circuit-breaker-pct <pct>  Circuit breaker de disco (85; 101 desliga)
  --memory-high-watermark <bytes>   Recusa publicações acima deste RSS (80% do limite do cgroup; 0 desliga)
  --queue-resident-limit <n>        Ponteiros pendentes por fila em RAM; o resto fica no log (100000; 0 = sem limite)
  --default-max-retries <n>         x-max-retries padrão (5)
  --default-ack-timeout-ms <ms>     x-ack-timeout-ms padrão (30000)
  --default-prefetch <n>            Limite p/ prefetch_count=0 (1000)
  --sweeper-interval-ms <ms>        Varredura de ack_timeout (500)
  --idempotency-cache-capacity <n>  LRU de x-message-id em memória por exchange (100000)
  --users-file <json>               Usuários com senha (hash) e permissões; ativa ACL e login no admin
  --tls-cert / --tls-key <pem>      TLS: AMQPS (--amqps-addr, 0.0.0.0:5671) e admin em HTTPS
  --tls-client-ca <pem>             mTLS: exige certificado de cliente assinado por esta CA
  --amqp-plain (true)               Mantém a porta AMQP sem TLS quando o TLS está ativo
  --admin-tls (true)                Admin em HTTPS quando o TLS está ativo
  --s3-ca-file <pem>                CA para validar endpoints S3 https:// (padrão: CAs do sistema)
  --retention-interval-ms <ms>      Período da retenção (x-retention-ms / x-retention-bytes) (30000)
  --backup-dir <path>               Raiz dos backups de POST /admin/backup (vazio desliga)
  --restore-from <dir>              Na inicialização, restaura o backup se não houver topologia
  --restore-until-ms <ms>           Ponto no tempo do --restore-from (0 = backup inteiro)
  --wal-snapshot-every <n>          Transições entre snapshots do WAL (10000)
  --cold-compaction-interval-ms <ms> Rodadas de compactação Zstd fria (30000; 0 desliga)
  --replay-io-limit-mbps <n>        I/O throttling de replays e downloads do S3 (0 = ilimitado)
  --batch-cache-bytes <bytes>       Lotes do log decodificados mantidos em memória para as entregas (64 MiB; 0 desliga)
  --io-write-threads <n>            Threads dedicadas às escritas (log, WAL das filas, log do Raft) (512)
  --io-tail-reads <n>               Leituras simultâneas perto do fim do log (128; 0 = ilimitado)
  --io-historical-reads <n>         Leituras históricas simultâneas: replays, filas atrasadas, S3 (CPUs/4, mín. 1; 0 = ilimitado)
  --s3-endpoint http://host:port    Tiering S3 dos segmentos fechados (com --s3-bucket/--s3-region/--s3-access-key/--s3-secret-key)
  --tiering-keep-local-segments <n> Segmentos fechados mantidos localmente (4)
  --tiering-cache-bytes <bytes>     Segmentos do S3 lidos de volta mantidos para reuso (512 MiB)
  --index-cache-bytes <bytes>       Cache de páginas do índice de agregados, por exchange (32 MiB)
  --storage-backend <modo>          fs_log | embedded_kv | hybrid (single-node) ou postgres (cluster HA)
  --postgres-url <url>              PostgreSQL: cluster por lease ou, em single-node, conector por exchange
  --pg-hot-pool / --pg-replay-pool  Pools sqlx segregados (16 / 4)
  --node-id <id>                    Identidade do nó no cluster
  --advertise-amqp / --advertise-admin  Endereços públicos deste nó
  --lease-ttl-ms / --lease-renew-ms TTL e renovação do lease (10000 / 3000)
  --storage-backend raft            Fase 3: cluster Multi-Raft sobre conectores locais
  --raft-node-id <n> --raft-addr <host:port> --raft-peers <id=raft@amqp@admin@grpc,...>
  --raft-heartbeat-ms (50) --raft-election-timeout-min-ms/max-ms (150/300)
  --raft-pre-vote (true) --raft-snapshot-every (50000) --raft-local-mode (fs_log|embedded_kv|hybrid)
  --raft-groups (1; >1 = Multi-Raft) --raft-default-group (0) --raft-cache-budget-mb (256)
  --raft-append-window (32; lotes AppendEntries em voo por par e grupo, 0 = um por ida e volta)
  --raft-event-cache-mb (64) --raft-balance-interval-ms (3000)
  --raft-replicas (0 = todos)       Réplicas de cada grupo Multi-Raft na criação (réplicas parciais)
  --raft-resync-check-ms (10000)    Verificação da réplica local; buraco de dados => resync automático (0 desliga)

Comandos offline (broker parado; usam as mesmas opções de armazenamento):
  guaramq backup --to <dir>                      Backup lógico incremental
  guaramq restore --from <dir> [--until-ms <ms>] Restaura em um diretório de dados vazio
  guaramq hash-password [senha]                  Hash PBKDF2 para --users-file
";

impl Config {
    /// Reads the environment, then arguments (arguments take precedence).
    pub fn load() -> Result<Self, String> {
        Self::load_from(std::env::args().skip(1).collect())
    }

    /// Like `load`, with explicit arguments (subcommands strip their own).
    pub fn load_from(argv: Vec<String>) -> Result<Self, String> {
        let mut kv: HashMap<String, String> = HashMap::new();
        for (k, v) in std::env::vars() {
            if let Some(name) = k.strip_prefix("GUARAMQ_") {
                let key = name.to_ascii_lowercase().replace('_', "-");
                // The environment also carries unrelated GUARAMQ_* variables
                // (test harnesses, tooling): only known options are taken
                // from it; unknown command-line options are still rejected.
                let probe = HashMap::from([(key.clone(), v.clone())]);
                if matches!(Self::from_map(&probe), Err(e) if e.starts_with("opção desconhecida")) {
                    continue;
                }
                kv.insert(key, v);
            }
        }
        let mut args = argv.into_iter();
        while let Some(a) = args.next() {
            if a == "-h" || a == "--help" {
                return Err(HELP.to_string());
            }
            let Some(key) = a.strip_prefix("--") else {
                return Err(format!("argumento inesperado: {a}\n\n{HELP}"));
            };
            let (key, value) = match key.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (
                    key.to_string(),
                    args.next()
                        .ok_or_else(|| format!("faltou valor para --{key}"))?,
                ),
            };
            kv.insert(key, value);
        }
        Self::from_map(&kv)
    }

    pub fn from_map(kv: &HashMap<String, String>) -> Result<Self, String> {
        let mut c = Config::default();
        for (k, v) in kv {
            let bad = |e: String| format!("valor inválido para {k}: {v} ({e})");
            macro_rules! num {
                ($t:ty) => {
                    v.parse::<$t>().map_err(|e| bad(e.to_string()))?
                };
            }
            match k.as_str() {
                "data-dir" => c.data_dir = PathBuf::from(v),
                "amqp-addr" => c.amqp_addr = v.clone(),
                "admin-addr" => c.admin_addr = v.clone(),
                "grpc-addr" => c.grpc_addr = v.clone(),
                "advertise-grpc" => c.advertise_grpc = v.clone(),
                "max-connections" => c.max_connections = num!(usize),
                "sniffer-timeout-ms" => c.sniffer_timeout = Duration::from_millis(num!(u64)),
                "heartbeat-sec" => c.heartbeat_sec = num!(u16),
                "max-heartbeat-sec" => c.max_heartbeat_sec = num!(u16),
                "frame-max" => c.frame_max = num!(u32),
                "channel-max" => c.channel_max = num!(u16),
                "username" => c.username = v.clone(),
                "password" => c.password = v.clone(),
                "segment-max-bytes" => c.segment_max_bytes = num!(u64),
                "max-open-segments" => c.max_open_segments = num!(usize),
                "max-batch-raw-bytes" => c.max_batch_raw_bytes = num!(u32),
                "disk-circuit-breaker-pct" => c.disk_circuit_breaker_pct = num!(u8),
                "memory-high-watermark" => c.memory_high_watermark = Some(num!(u64)),
                "queue-resident-limit" => c.queue_resident_limit = num!(usize),
                "default-max-retries" => c.default_max_retries = num!(u32),
                "default-ack-timeout-ms" => c.default_ack_timeout_ms = num!(u64),
                "default-prefetch" => c.default_prefetch = num!(u16),
                "sweeper-interval-ms" => c.sweeper_interval_ms = num!(u64),
                "idempotency-cache-capacity" => c.idempotency_cache_capacity = num!(usize),
                "users-file" => c.users_file = v.clone(),
                "tls-cert" => c.tls_cert = v.clone(),
                "tls-key" => c.tls_key = v.clone(),
                "tls-client-ca" => c.tls_client_ca = v.clone(),
                "amqps-addr" => c.amqps_addr = v.clone(),
                "amqp-plain" => c.amqp_plain = num!(bool),
                "admin-tls" => c.admin_tls = num!(bool),
                "s3-ca-file" => c.s3_ca_file = v.clone(),
                "retention-interval-ms" => c.retention_interval_ms = num!(u64),
                "backup-dir" => c.backup_dir = v.clone(),
                "restore-from" => c.restore_from = v.clone(),
                "restore-until-ms" => c.restore_until_ms = num!(u64),
                "wal-snapshot-every" => c.wal_snapshot_every = num!(usize),
                "cold-compaction-interval-ms" => c.cold_compaction_interval_ms = num!(u64),
                "s3-endpoint" => c.s3_endpoint = v.clone(),
                "s3-bucket" => c.s3_bucket = v.clone(),
                "s3-region" => c.s3_region = v.clone(),
                "s3-access-key" => c.s3_access_key = v.clone(),
                "s3-secret-key" => c.s3_secret_key = v.clone(),
                "tiering-keep-local-segments" => c.tiering_keep_local_segments = num!(usize),
                "tiering-cache-bytes" => c.tiering_cache_bytes = num!(u64),
                "index-cache-bytes" => c.index_cache_bytes = num!(u64),
                "storage-backend" => c.storage_backend = v.clone(),
                "replay-io-limit-mbps" => c.replay_io_limit_mbps = num!(u64),
                "io-write-threads" => c.io_write_threads = num!(usize).max(1),
                "batch-cache-bytes" => c.batch_cache_bytes = num!(u64),
                "io-tail-reads" => c.io_tail_reads = num!(usize),
                "io-historical-reads" => c.io_historical_reads = num!(usize),
                "postgres-url" => c.postgres_url = v.clone(),
                "pg-hot-pool" => c.pg_hot_pool = num!(u32),
                "pg-replay-pool" => c.pg_replay_pool = num!(u32),
                "node-id" => c.node_id = v.clone(),
                "advertise-amqp" => c.advertise_amqp = v.clone(),
                "advertise-admin" => c.advertise_admin = v.clone(),
                "lease-ttl-ms" => c.lease_ttl_ms = num!(u64),
                "raft-node-id" => c.raft_node_id = num!(u64),
                "raft-addr" => c.raft_addr = v.clone(),
                "raft-peers" => c.raft_peers = v.clone(),
                "raft-heartbeat-ms" => c.raft_heartbeat_ms = num!(u64),
                "raft-append-window" => c.raft_append_window = num!(usize),
                "raft-election-timeout-min-ms" => c.raft_election_timeout_min_ms = num!(u64),
                "raft-election-timeout-max-ms" => c.raft_election_timeout_max_ms = num!(u64),
                "raft-pre-vote" => c.raft_pre_vote = num!(bool),
                "raft-snapshot-every" => c.raft_snapshot_every = num!(u64),
                "raft-local-mode" => c.raft_local_mode = v.clone(),
                "raft-groups" => c.raft_groups = num!(u32),
                "raft-default-group" => c.raft_default_group = num!(u32),
                "raft-cache-budget-mb" => c.raft_cache_budget_mb = num!(usize),
                "raft-event-cache-mb" => c.raft_event_cache_mb = num!(usize),
                "raft-balance-interval-ms" => c.raft_balance_interval_ms = num!(u64),
                "raft-replicas" => c.raft_replicas = num!(usize),
                "raft-resync-check-ms" => c.raft_resync_check_ms = num!(u64),
                "lease-renew-ms" => c.lease_renew_ms = num!(u64),
                "outbound-buffer" => c.outbound_buffer = num!(usize),
                "delivery-buffer" => c.delivery_buffer = num!(usize),
                "log" => {}
                other => return Err(format!("opção desconhecida: --{other}\n\n{HELP}")),
            }
        }
        match c.storage_backend.as_str() {
            "fs_log" | "embedded_kv" | "hybrid" => {}
            "raft" => {
                if c.raft_node_id == 0 || c.raft_peers.is_empty() {
                    return Err("modo raft exige --raft-node-id (>0) e --raft-peers".into());
                }
                if !c.raft_pre_vote {
                    tracing::warn!(
                        "raft-pre-vote=false: nós isolados podem derrubar líderes saudáveis ao voltar"
                    );
                }
            }
            "postgres" => {
                if c.postgres_url.is_empty() {
                    return Err(
                        "--postgres-url é obrigatório com --storage-backend postgres".into(),
                    );
                }
                if c.lease_renew_ms * 3 > c.lease_ttl_ms {
                    return Err("lease-renew-ms deve ser no máximo 1/3 de lease-ttl-ms".into());
                }
            }
            o => {
                return Err(format!(
                    "storage-backend inválido: {o} (fs_log, embedded_kv, hybrid ou postgres)"
                ));
            }
        }
        if c.node_id.is_empty() {
            c.node_id = format!("node-{}", std::process::id());
        }
        if c.advertise_amqp.is_empty() {
            c.advertise_amqp = c.amqp_addr.clone();
        }
        if c.advertise_admin.is_empty() {
            c.advertise_admin = c.admin_addr.clone();
        }
        if c.advertise_grpc.is_empty() {
            c.advertise_grpc = c.grpc_addr.clone();
        }
        if c.heartbeat_sec == 0 {
            return Err("heartbeat-sec deve ser > 0 (heartbeat é obrigatório)".into());
        }
        if c.frame_max < 8192 {
            return Err("frame-max deve ser >= 8192 (FRAME_MIN_SIZE)".into());
        }
        Ok(c)
    }
}

impl Config {
    /// The node's authentication service (development mode if none was built).
    pub fn auth(&self) -> std::sync::Arc<crate::auth::Auth> {
        self.auth
            .clone()
            .unwrap_or_else(|| crate::auth::Auth::static_only(&self.username, &self.password))
    }

    pub fn tls_enabled(&self) -> bool {
        !self.tls_cert.is_empty() && !self.tls_key.is_empty()
    }
}



#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_map_and_rejects_unknown() {
        let mut m = HashMap::new();
        m.insert("data-dir".to_string(), "/tmp/x".to_string());
        m.insert("heartbeat-sec".to_string(), "10".to_string());
        let c = Config::from_map(&m).unwrap();
        assert_eq!(c.data_dir, PathBuf::from("/tmp/x"));
        assert_eq!(c.heartbeat_sec, 10);
        m.insert("nope".to_string(), "1".to_string());
        assert!(Config::from_map(&m).is_err());
    }

    #[test]
    fn parses_io_lanes() {
        let d = Config::default();
        assert_eq!((d.io_write_threads, d.io_tail_reads), (512, 128));
        assert!(d.io_historical_reads >= 1);
        let mut m = HashMap::new();
        m.insert("io-write-threads".to_string(), "0".to_string());
        m.insert("io-tail-reads".to_string(), "0".to_string());
        m.insert("io-historical-reads".to_string(), "2".to_string());
        let c = Config::from_map(&m).unwrap();
        assert_eq!(c.io_write_threads, 1, "at least one write thread");
        assert_eq!(c.io_tail_reads, 0, "0 = unlimited");
        assert_eq!(c.io_historical_reads, 2);
    }
}
