//! GuaraMQ bootstrap: local coordination, `fs_log` connector, recovery and
//! only then the TCP ports are opened (5672 AMQP / 8080 admin).

use guaramq::cluster::{ClusterMode, LeadershipCoordinator};
use guaramq::cluster::local::LocalCoordinator;
use guaramq::config::Config;
use guaramq::core::Broker;
use guaramq::core::broker::BrokerSettings;
use guaramq::queue::QueueDefaults;
use guaramq::storage::DiskGuard;
use guaramq::storage::connectors::fs_log::{
    FsLogConfig, FsLogStore, FsQueueStateStore, FsTopologyStore,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

/// `guaramq hash-password [password]` (reads stdin when omitted).
fn hash_password_command() -> bool {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) != Some("hash-password") {
        return false;
    }
    let password = match args.get(2) {
        Some(p) => p.clone(),
        None => {
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
            line.trim_end_matches(['\r', '\n']).to_string()
        }
    };
    if password.is_empty() {
        eprintln!("uso: guaramq hash-password <senha>   (ou a senha na entrada padrão)");
        std::process::exit(2);
    }
    println!("{}", guaramq::auth::hash_password(&password));
    true
}

/// TLS material built once at startup.
struct Security {
    amqps: Option<tokio_rustls::TlsAcceptor>,
    https: Option<Arc<tokio_rustls::rustls::ServerConfig>>,
}

/// Builds the authentication service (stored in `cfg.auth`) and the TLS
/// configurations.
fn security(cfg: &mut Config) -> Result<Security, String> {
    let auth = if cfg.users_file.is_empty() {
        tracing::warn!("sem --users-file: modo de desenvolvimento (um usuário com acesso total, admin sem login)");
        guaramq::auth::Auth::static_only(&cfg.username, &cfg.password)
    } else {
        guaramq::auth::Auth::from_file(std::path::Path::new(&cfg.users_file))?
    };
    auth.spawn_reloader();
    cfg.auth = Some(auth);
    if !cfg.tls_enabled() {
        return Ok(Security { amqps: None, https: None });
    }
    let (cert, key) = (std::path::Path::new(&cfg.tls_cert), std::path::Path::new(&cfg.tls_key));
    let ca = (!cfg.tls_client_ca.is_empty()).then(|| std::path::Path::new(&cfg.tls_client_ca));
    let amqp = guaramq::tls::server_config(cert, key, ca, &[])?;
    let https = guaramq::tls::server_config(cert, key, ca, &[b"h2", b"http/1.1"])?;
    tracing::info!(amqps = %cfg.amqps_addr, mtls = ca.is_some(), plain_amqp = cfg.amqp_plain, "TLS ativo");
    Ok(Security {
        amqps: Some(tokio_rustls::TlsAcceptor::from(amqp)),
        https: cfg.admin_tls.then_some(https),
    })
}

/// Starts the AMQPS listener when TLS is configured.
async fn spawn_amqps(
    sec: &Security,
    cfg: &Arc<Config>,
    role: tokio::sync::watch::Receiver<Option<guaramq::core::BrokerRef>>,
    directory: Option<Arc<guaramq::cluster::proxy::LeaderDirectory>>,
) -> Result<(), String> {
    let Some(acceptor) = sec.amqps.clone() else { return Ok(()) };
    let l = TcpListener::bind(&cfg.amqps_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.amqps_addr))?;
    tokio::spawn(guaramq::server::run_amqps(l, role, directory, cfg.clone(), acceptor));
    Ok(())
}

/// Raises the soft RLIMIT_NOFILE to the hard limit. Every connection and
/// every open segment needs a descriptor, and containers usually start with
/// a soft limit of 1024; the distroless image has no shell to run `ulimit`.
fn raise_nofile_limit() {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit/setrlimit only read/write the struct we pass.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return;
    }
    let soft = lim.rlim_cur;
    if lim.rlim_cur < lim.rlim_max {
        lim.rlim_cur = lim.rlim_max;
        // Fails on macOS when the hard limit is "unlimited"; keep the soft one.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) } != 0 {
            lim.rlim_cur = soft;
        }
    }
    if lim.rlim_cur < 65_536 {
        tracing::warn!(
            nofile = lim.rlim_cur,
            "low file descriptor limit: raise the hard RLIMIT_NOFILE of the runtime (1048576 recommended)"
        );
    } else {
        tracing::info!(nofile = lim.rlim_cur, "file descriptor limit");
    }
}

#[tokio::main]
async fn main() {
    if hash_password_command() {
        return;
    }
    let (sub, own, args) = split_subcommand(std::env::args().skip(1).collect());
    let offline = sub.is_some();
    let cfg = match Config::load_from(args) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(if msg.starts_with("GuaraMQ") { 0 } else { 2 });
        }
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("GUARAMQ_LOG")
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        // Plain text when logs go to files/collectors (audit lines stay greppable).
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        // Offline commands print their JSON report on stdout.
        .with_writer(move || -> Box<dyn std::io::Write> {
            if offline { Box::new(std::io::stderr()) } else { Box::new(std::io::stdout()) }
        })
        .init();
    if let Some(sub) = sub {
        if let Err(e) = offline_command(&sub, &own, &cfg).await {
            eprintln!("{sub}: {e}");
            std::process::exit(1);
        }
        return;
    }
    raise_nofile_limit();
    if let Err(e) = run(cfg).await {
        tracing::error!("falha fatal: {e}");
        std::process::exit(1);
    }
}

fn settings(cfg: &Config) -> BrokerSettings {
    BrokerSettings {
        queue_defaults: QueueDefaults {
            max_retries: cfg.default_max_retries,
            ack_timeout_ms: cfg.default_ack_timeout_ms,
            default_prefetch: cfg.default_prefetch,
            resident_limit: cfg.queue_resident_limit,
        },
        sweeper_interval: Duration::from_millis(cfg.sweeper_interval_ms.max(10)),
        node_id: cfg.node_id.clone(),
        replay_io_limit_mbps: cfg.replay_io_limit_mbps,
        idempotency_capacity: cfg.idempotency_cache_capacity.max(1),
        retention_interval: Duration::from_millis(cfg.retention_interval_ms.max(100)),
        backup_dir: (!cfg.backup_dir.is_empty()).then(|| std::path::PathBuf::from(&cfg.backup_dir)),
        ..Default::default()
    }
}

/// Memory circuit breaker, shared by every storage mode.
/// Cache of tiered segments read back from S3 (#49); downloads share the
/// replay I/O limit. Also the aggregate index page cache (`--index-cache-bytes`).
fn configure_tiering_cache(cfg: &Config) {
    guaramq::storage::connectors::fs_log::cold_cache::configure(cfg.tiering_cache_bytes, cfg.replay_io_limit_mbps);
    guaramq::storage::connectors::fs_log::aggregate_idx::configure_cache(cfg.index_cache_bytes);
}

/// Write threads and read budgets (#65): before any storage is opened.
fn configure_io_lanes(cfg: &Config) {
    use guaramq::storage::io_lanes;
    let lanes = io_lanes::LaneConfig {
        write_threads: cfg.io_write_threads,
        tail_reads: cfg.io_tail_reads,
        historical_reads: cfg.io_historical_reads,
    };
    if !io_lanes::configure(lanes) {
        tracing::warn!("I/O lanes already in use; keeping their current sizes");
    }
    tracing::info!(
        write_threads = lanes.write_threads,
        tail_reads = lanes.tail_reads,
        historical_reads = lanes.historical_reads,
        "I/O lanes configured"
    );
}

fn start_memory_guard(cfg: &Config) {
    use guaramq::storage::memory;
    let watermark = memory::resolve(cfg.memory_high_watermark);
    memory::configure(watermark);
    if watermark > 0 {
        memory::spawn_monitor(Duration::from_secs(1));
        tracing::info!(watermark_bytes = watermark, "memory circuit breaker armed");
    } else {
        tracing::info!("memory circuit breaker off (no --memory-high-watermark and no cgroup limit)");
    }
}

/// SIGINT or SIGTERM (Kubernetes graceful shutdown).
async fn shutdown_signal() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

async fn run(mut cfg: Config) -> Result<(), String> {
    let sec = security(&mut cfg)?;
    start_memory_guard(&cfg);
    configure_tiering_cache(&cfg);
    configure_io_lanes(&cfg);
    guaramq::storage::connectors::fs_log::batch_cache::configure(cfg.batch_cache_bytes);
    if cfg.storage_backend == "postgres" {
        return run_cluster(cfg, sec).await;
    }
    if cfg.storage_backend == "raft" {
        return run_raft(cfg, sec).await;
    }
    let data = cfg.data_dir.clone();
    std::fs::create_dir_all(&data).map_err(|e| format!("criando {}: {e}", data.display()))?;

    // 1) Leadership coordination (v0.1: monotonic local epoch).
    let coordinator = LocalCoordinator::open(&data.join("cluster"))
        .map_err(|e| format!("local_epoch.meta: {e}"))?;
    tracing::info!(
        leader_epoch = coordinator.leader_epoch(),
        "coordenação local pronta"
    );

    // 2) Connectors behind the Storage Traits.
    let guaramq::backup::Stores {
        events,
        queues: queue_state,
        topology,
    } = single_node_stores(&cfg).await?;
    startup_restore(
        &cfg,
        &guaramq::backup::Stores {
            events: events.clone(),
            queues: queue_state.clone(),
            topology: topology.clone(),
        },
        None,
    )
    .await?;
    if cfg.cold_compaction_interval_ms > 0 {
        guaramq::storage::cold_compactor::spawn(
            events.clone(),
            Duration::from_millis(cfg.cold_compaction_interval_ms),
            4,
        );
    }

    let disk = DiskGuard::new(&data, cfg.disk_circuit_breaker_pct);
    disk.check_now();
    disk.spawn_monitor(Duration::from_secs(5));

    // 3) Recovery (segments, queue WALs, topology) and actors.
    let broker = Broker::start(
        settings(&cfg),
        events,
        queue_state,
        topology,
        &coordinator,
        disk,
    )
    .await
    .map_err(|e| e.to_string())?;

    // 4) Only after recovery: open the ports.
    let amqp = TcpListener::bind(&cfg.amqp_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.amqp_addr))?;
    let admin = TcpListener::bind(&cfg.admin_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
    tracing::info!(
        amqp = %cfg.amqp_addr,
        admin = %cfg.admin_addr,
        data_dir = %data.display(),
        "GuaraMQ v{} pronto",
        env!("CARGO_PKG_VERSION")
    );
    if !cfg.grpc_addr.is_empty() {
        let grpc = TcpListener::bind(&cfg.grpc_addr)
            .await
            .map_err(|e| format!("bind {}: {e}", cfg.grpc_addr))?;
        let grpc_broker = broker.clone();
        tokio::spawn(async move {
            if let Err(e) = guaramq::admin::keda_grpc::run(grpc, grpc_broker).await {
                tracing::error!(error = %e, "KEDA gRPC server stopped");
            }
        });
    }
    let cfg = Arc::new(cfg);
    let admin_broker = broker.clone();
    let (auth, https) = (cfg.auth.clone(), sec.https.clone());
    tokio::spawn(async move {
        if let Err(e) = guaramq::admin::run(admin, admin_broker, auth, https, None).await {
            tracing::error!(error = %e, "servidor admin encerrou");
        }
    });
    let role: guaramq::core::BrokerRef = Arc::new(broker.clone());
    let (_role_tx, role_rx) = tokio::sync::watch::channel(Some(role));
    spawn_amqps(&sec, &cfg, role_rx, None).await?;
    let plain = async {
        if cfg.amqp_plain || sec.amqps.is_none() {
            guaramq::server::run_amqp(amqp, broker, cfg.clone()).await
        } else {
            drop(amqp);
            std::future::pending().await
        }
    };
    tokio::select! {
        _ = plain => {}
        _ = shutdown_signal() => {
            tracing::info!("sinal de término recebido; encerrando (dados já duráveis em disco)");
        }
    }
    Ok(())
}

/// Single-node connectors behind the storage traits (also used offline by
/// `guaramq backup` / `guaramq restore`).
async fn single_node_stores(cfg: &Config) -> Result<guaramq::backup::Stores, String> {
    let data = cfg.data_dir.clone();
    std::fs::create_dir_all(&data).map_err(|e| format!("criando {}: {e}", data.display()))?;
    // 2) Connectors behind the Storage Traits. Every exchange may pick its
    //    own `x-storage-backend`; the global mode decides the default and
    //    where queue state/topology live.
    use guaramq::storage::connectors::composite::CompositeEventLog;
    use guaramq::storage::connectors::embedded_kv::{KvDb, KvEventLog, KvQueueState, KvTopology};
    use guaramq::storage::traits::{EventLogStore, QueueStateStore, TopologyStore};
    let fs: Arc<dyn EventLogStore> = Arc::new(
        FsLogStore::new(
            data.join("exchanges"),
            FsLogConfig {
                default_segment_max_bytes: cfg.segment_max_bytes,
                max_open_segments: cfg.max_open_segments,
                max_batch_raw_bytes: cfg.max_batch_raw_bytes,
                tiering: tiering_config(cfg)?,
                sync_appends: true,
            },
        )
        .map_err(|e| e.to_string())?,
    );
    let kv = KvDb::open(&data.join("kv")).map_err(|e| e.to_string())?;
    let mut backends: std::collections::HashMap<String, Arc<dyn EventLogStore>> =
        std::collections::HashMap::new();
    backends.insert("fs_log".into(), fs);
    backends.insert("embedded_kv".into(), Arc::new(KvEventLog::new(kv.clone())));
    if !cfg.postgres_url.is_empty() {
        use guaramq::storage::connectors::postgres::{PgShared, PostgresConfig, PostgresEventLog};
        let db = PgShared::connect(&PostgresConfig {
            url: cfg.postgres_url.clone(),
            hot_pool_max: cfg.pg_hot_pool,
            replay_pool_max: cfg.pg_replay_pool,
        })
        .await
        .map_err(|e| e.to_string())?;
        backends.insert("postgres".into(), Arc::new(PostgresEventLog::new(db)));
    }
    let default_backend = match cfg.storage_backend.as_str() {
        "embedded_kv" => "embedded_kv",
        _ => "fs_log",
    };
    let events: Arc<dyn EventLogStore> =
        Arc::new(CompositeEventLog::new(default_backend, backends));
    let (queue_state, topology): (Arc<dyn QueueStateStore>, Arc<dyn TopologyStore>) =
        match cfg.storage_backend.as_str() {
            // `embedded_kv` and `hybrid`: queue state and topology in the KV store.
            "embedded_kv" | "hybrid" => (
                Arc::new(KvQueueState::new(kv.clone())),
                Arc::new(KvTopology::new(kv.clone())),
            ),
            _ => (
                Arc::new(
                    FsQueueStateStore::new(data.join("queues"), cfg.wal_snapshot_every)
                        .map_err(|e| e.to_string())?,
                ),
                Arc::new(FsTopologyStore::new(data.join("cluster")).map_err(|e| e.to_string())?),
            ),
        };
    tracing::info!(mode = %cfg.storage_backend, default_backend, "storage connectors ready");
    Ok(guaramq::backup::Stores {
        events,
        queues: queue_state,
        topology,
    })
}

/// Postgres connectors for every store (lease cluster mode, offline tools).
fn postgres_stores(db: &guaramq::storage::connectors::postgres::PgShared) -> guaramq::backup::Stores {
    use guaramq::storage::connectors::postgres::{PostgresEventLog, PostgresQueueState, PostgresTopology};
    guaramq::backup::Stores {
        events: Arc::new(guaramq::storage::connectors::composite::CompositeEventLog::new(
            "postgres",
            [(
                "postgres".to_string(),
                Arc::new(PostgresEventLog::new(db.clone())) as Arc<dyn guaramq::storage::traits::EventLogStore>,
            )]
            .into(),
        )),
        queues: Arc::new(PostgresQueueState::new(db.clone())),
        topology: Arc::new(PostgresTopology::new(db.clone())),
    }
}

/// `--restore-from`: restores the backup before the broker starts when
/// the stores hold no topology yet (a restore interrupted by a crash is
/// resumed on the next start; existing data is never touched).
async fn startup_restore(cfg: &Config, stores: &guaramq::backup::Stores, group: Option<(u32, u32)>) -> Result<(), String> {
    if cfg.restore_from.is_empty() {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(&cfg.restore_from);
    let opts = guaramq::backup::RestoreOptions {
        until_ms: (cfg.restore_until_ms > 0).then_some(cfg.restore_until_ms),
    };
    if let Some(r) = guaramq::backup::restore_if_empty(stores, &dir, &opts, group)
        .await
        .map_err(|e| format!("restore de {}: {e}", dir.display()))?
    {
        tracing::info!(dir = %dir.display(), events = r.events_restored, exchanges = r.exchanges, queues = r.queues, "backup restaurado na inicialização");
    }
    Ok(())
}

/// Splits `guaramq backup|restore ...` into the subcommand, its own flags
/// and the regular broker options.
fn split_subcommand(args: Vec<String>) -> (Option<String>, std::collections::HashMap<String, String>, Vec<String>) {
    const OWN: [&str; 3] = ["to", "from", "until-ms"];
    let sub = match args.first().map(String::as_str) {
        Some(s @ ("backup" | "restore")) => s.to_string(),
        _ => return (None, Default::default(), args),
    };
    let mut own = std::collections::HashMap::new();
    let mut rest = Vec::new();
    let mut it = args.into_iter().skip(1);
    while let Some(a) = it.next() {
        let key = a.strip_prefix("--").unwrap_or("");
        let (k, inline) = match key.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (key.to_string(), None),
        };
        if OWN.contains(&k.as_str()) {
            let v = inline.or_else(|| it.next()).unwrap_or_default();
            own.insert(k, v);
        } else {
            rest.push(a);
        }
    }
    (Some(sub), own, rest)
}

/// `guaramq backup --to <dir>` / `guaramq restore --from <dir> [--until-ms]`
/// against the stores selected by the regular options (broker stopped).
async fn offline_command(
    sub: &str,
    own: &std::collections::HashMap<String, String>,
    cfg: &Config,
) -> Result<(), String> {
    let stores = match cfg.storage_backend.as_str() {
        "postgres" => {
            use guaramq::storage::connectors::postgres::{PgShared, PostgresConfig};
            let db = PgShared::connect(&PostgresConfig {
                url: cfg.postgres_url.clone(),
                hot_pool_max: cfg.pg_hot_pool,
                replay_pool_max: cfg.pg_replay_pool,
            })
            .await
            .map_err(|e| e.to_string())?;
            postgres_stores(&db)
        }
        "raft" if sub == "restore" => {
            return Err("clusters Raft: inicie um cluster novo com --restore-from <dir> (o líder restaura via Raft e as réplicas recebem os dados)".into());
        }
        "raft" if cfg.raft_groups > 1 => {
            return Err("Multi-Raft: use POST /admin/backup (um diretório por grupo)".into());
        }
        "raft" => {
            let l = local_stores(cfg, &cfg.raft_local_mode)?;
            guaramq::backup::Stores {
                events: l.events,
                queues: l.queues,
                topology: l.topology,
            }
        }
        _ => single_node_stores(cfg).await?,
    };
    // Exchanges must be open before their logs are read.
    let topo = stores.topology.load().await.map_err(|e| e.to_string())?;
    for def in topo.exchanges.iter().filter(|d| guaramq::core::broker::partition_count(d) == 1) {
        stores
            .events
            .open_exchange(&def.name, guaramq::core::broker::exchange_options(def))
            .await
            .map_err(|e| format!("{}: {e}", def.name))?;
    }
    let report = match sub {
        "backup" => {
            let to = own.get("to").filter(|s| !s.is_empty()).ok_or("uso: guaramq backup --to <dir> [opções de armazenamento]")?;
            serde_json::to_value(guaramq::backup::backup(&stores, std::path::Path::new(to), &cfg.node_id, None).await?)
        }
        _ => {
            let from = own.get("from").filter(|s| !s.is_empty()).ok_or("uso: guaramq restore --from <dir> [--until-ms <ms>] [opções de armazenamento]")?;
            let until_ms = match own.get("until-ms") {
                Some(v) => Some(v.parse::<u64>().map_err(|e| format!("--until-ms {v}: {e}"))?),
                None => None,
            };
            serde_json::to_value(guaramq::backup::restore(&stores, std::path::Path::new(from), &guaramq::backup::RestoreOptions { until_ms }).await?)
        }
    }
    .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
    Ok(())
}

/// PostgreSQL HA mode: N stateless broker instances; data replication is
/// delegated to the database and a single leader (lease) runs the actors.
/// Followers proxy AMQP/admin traffic to the leader and take over when its
/// lease expires.
async fn run_cluster(cfg: Config, sec: Security) -> Result<(), String> {
    use guaramq::cluster::lease::{CLUSTER_RESOURCE, LeaseConfig, LeaseCoordinator};
    use guaramq::cluster::proxy::{LeaderDirectory, run_admin_proxy, run_grpc_proxy};
    use guaramq::storage::connectors::postgres::{Fence, PgShared, PostgresConfig};
    use tokio::sync::watch;

    let db = PgShared::connect(&PostgresConfig {
        url: cfg.postgres_url.clone(),
        hot_pool_max: cfg.pg_hot_pool,
        replay_pool_max: cfg.pg_replay_pool,
    })
    .await
    .map_err(|e| e.to_string())?;
    let lease = LeaseCoordinator::new(
        db.hot.clone(),
        LeaseConfig {
            node_id: cfg.node_id.clone(),
            resource: CLUSTER_RESOURCE.into(),
            ttl: Duration::from_millis(cfg.lease_ttl_ms),
            renew: Duration::from_millis(cfg.lease_renew_ms),
            advertise_amqp: cfg.advertise_amqp.clone(),
            advertise_admin: cfg.advertise_admin.clone(),
            advertise_grpc: cfg.advertise_grpc.clone(),
        },
    );
    let directory = LeaderDirectory::new(lease.clone());
    let amqp = TcpListener::bind(&cfg.amqp_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.amqp_addr))?;
    let admin = TcpListener::bind(&cfg.admin_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
    let (role_tx, role_rx) = watch::channel(None);
    let (local_admin_tx, local_admin_rx) = watch::channel(None);
    let (local_grpc_tx, local_grpc_rx) = watch::channel(None);
    if !cfg.grpc_addr.is_empty() {
        let grpc = TcpListener::bind(&cfg.grpc_addr)
            .await
            .map_err(|e| format!("bind {}: {e}", cfg.grpc_addr))?;
        tokio::spawn(run_grpc_proxy(grpc, local_grpc_rx, directory.clone()));
    }
    let cfg = Arc::new(cfg);
    tokio::spawn(run_admin_proxy(admin, local_admin_rx, directory.clone()));
    if sec.https.is_some() {
        tracing::warn!("admin HTTPS não está disponível nos modos lease/raft de grupo único (o admin público é um proxy para o líder); use um proxy TLS ou o modo multi-raft");
    }
    if !cfg.amqp_plain {
        tracing::warn!("--amqp-plain=false ignorado: neste modo os seguidores encaminham clientes para a porta AMQP do líder");
    }
    spawn_amqps(&sec, &cfg, role_rx.clone(), Some(directory.clone())).await?;
    tokio::spawn(guaramq::server::run_amqp_clustered(
        amqp,
        role_rx,
        Some(directory.clone()),
        cfg.clone(),
    ));
    tracing::info!(node = %cfg.node_id, amqp = %cfg.amqp_addr, "cluster node started as follower");

    let leader = async {
        let mut tick = tokio::time::interval(Duration::from_millis(cfg.lease_renew_ms));
        let epoch = loop {
            tick.tick().await;
            match lease.try_acquire().await {
                Ok(Some(e)) => break e,
                Ok(None) => {}
                Err(e) => tracing::warn!(error = %e, "lease acquisition failed"),
            }
        };
        tracing::info!(node = %cfg.node_id, lease_epoch = epoch, "leadership acquired");
        db.set_fence(Some(Fence {
            resource: CLUSTER_RESOURCE.into(),
            node_id: cfg.node_id.clone(),
            epoch,
        }));
        lease.spawn_keeper();
        let stores = postgres_stores(&db);
        startup_restore(&cfg, &stores, None).await?;
        let broker = Broker::start(
            settings(&cfg),
            stores.events,
            stores.queues,
            stores.topology,
            &*lease,
            DiskGuard::disabled(),
        )
        .await
        .map_err(|e| e.to_string())?;
        let internal = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| e.to_string())?;
        let internal_addr = internal
            .local_addr()
            .map_err(|e| e.to_string())?
            .to_string();
        let admin_broker = broker.clone();
        let admin_auth = cfg.auth.clone();
        tokio::spawn(async move {
            let _ = guaramq::admin::run(internal, admin_broker, admin_auth, None, None).await;
        });
        local_admin_tx.send_replace(Some(internal_addr));
        let internal_grpc = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| e.to_string())?;
        let internal_grpc_addr = internal_grpc
            .local_addr()
            .map_err(|e| e.to_string())?
            .to_string();
        let grpc_broker = broker.clone();
        tokio::spawn(async move {
            let _ = guaramq::admin::keda_grpc::run(internal_grpc, grpc_broker).await;
        });
        local_grpc_tx.send_replace(Some(internal_grpc_addr));
        role_tx.send_replace(Some(Arc::new(broker.clone()) as guaramq::core::BrokerRef));
        tracing::info!(node = %cfg.node_id, lease_epoch = epoch, "leader ready: serving locally");
        std::future::pending::<Result<(), String>>().await
    };
    tokio::select! {
        r = leader => r,
        _ = shutdown_signal() => {
            tracing::info!("termination signal: releasing lease");
            lease.release().await;
            Ok(())
        }
    }
}

/// Builds this node's local connectors (fs_log / embedded_kv / hybrid).
fn local_stores(
    cfg: &Config,
    mode: &str,
) -> Result<guaramq::cluster::raft_storage::LocalStores, String> {
    local_stores_with_cache(cfg, mode, 128 * 1024 * 1024)
}

fn local_stores_with_cache(
    cfg: &Config,
    mode: &str,
    kv_cache_bytes: usize,
) -> Result<guaramq::cluster::raft_storage::LocalStores, String> {
    use guaramq::storage::connectors::composite::CompositeEventLog;
    use guaramq::storage::connectors::embedded_kv::{KvDb, KvEventLog, KvQueueState, KvTopology};
    use guaramq::storage::traits::{EventLogStore, QueueStateStore, TopologyStore};
    let data = &cfg.data_dir;
    let fs: Arc<dyn EventLogStore> = Arc::new(
        FsLogStore::new(
            data.join("exchanges"),
            FsLogConfig {
                default_segment_max_bytes: cfg.segment_max_bytes,
                max_open_segments: cfg.max_open_segments,
                max_batch_raw_bytes: cfg.max_batch_raw_bytes,
                tiering: tiering_config(cfg)?,
                // The Raft log is durable: the state machine syncs in checkpoints.
                sync_appends: false,
            },
        )
        .map_err(|e| e.to_string())?,
    );
    let kv = KvDb::open_with_cache(&data.join("kv"), kv_cache_bytes).map_err(|e| e.to_string())?;
    let mut backends: std::collections::HashMap<String, Arc<dyn EventLogStore>> =
        Default::default();
    backends.insert("fs_log".into(), fs);
    backends.insert("embedded_kv".into(), Arc::new(KvEventLog::new(kv.clone())));
    let default = if mode == "embedded_kv" {
        "embedded_kv"
    } else {
        "fs_log"
    };
    let (queues, topology): (Arc<dyn QueueStateStore>, Arc<dyn TopologyStore>) = match mode {
        "embedded_kv" | "hybrid" => (
            Arc::new(KvQueueState::new(kv.clone())),
            Arc::new(KvTopology::new(kv)),
        ),
        _ => (
            Arc::new(
                FsQueueStateStore::new(data.join("queues"), cfg.wal_snapshot_every)
                    .map_err(|e| e.to_string())?
                    .with_lazy_appends(),
            ),
            Arc::new(FsTopologyStore::new(data.join("cluster")).map_err(|e| e.to_string())?),
        ),
    };
    Ok(guaramq::cluster::raft_storage::LocalStores {
        events: Arc::new(CompositeEventLog::new(default, backends)),
        queues,
        topology,
    })
}

struct RaftLeaderSource {
    raft: guaramq::cluster::raft_node::GuaraRaft,
    book: guaramq::cluster::membership::PeerBook,
    me: String,
}

#[async_trait::async_trait]
impl guaramq::cluster::proxy::LeaderSource for RaftLeaderSource {
    async fn current_leader(&self) -> Option<guaramq::cluster::lease::LeaderInfo> {
        use openraft::async_runtime::WatchReceiver;
        let m = self.raft.metrics().borrow_watched().clone();
        let id = m.current_leader?;
        let p = self.book.read().unwrap().get(&id)?.clone();
        Some(guaramq::cluster::lease::LeaderInfo {
            node_id: id.to_string(),
            epoch: m.current_term,
            amqp: p.amqp.clone(),
            admin: p.admin.clone(),
            grpc: p.grpc.clone(),
        })
    }
    fn node_id(&self) -> &str {
        &self.me
    }
}

struct RaftEpoch(u64);

impl LeadershipCoordinator for RaftEpoch {
    fn cluster_mode(&self) -> ClusterMode {
        ClusterMode::Raft
    }

    fn leader_epoch(&self) -> u64 {
        self.0
    }
}

/// Phase 3: Multi-Raft cluster over local connectors (3 or 5 nodes). The Raft
/// leader runs the actors (writes commit by quorum before any confirm);
/// followers proxy clients to it; elections use Pre-Vote.
async fn run_raft(mut cfg: Config, sec: Security) -> Result<(), String> {
    if cfg.raft_groups > 1 {
        return run_multi_raft(cfg, sec).await;
    }
    use guaramq::cluster::metadata_group::Replicated;
    use guaramq::cluster::proxy::{LeaderDirectory, run_admin_proxy, run_grpc_proxy};
    use guaramq::cluster::raft_node::{self, Command, RaftSettings};
    use openraft::ServerState;
    use openraft::async_runtime::WatchReceiver;
    use tokio::sync::watch;

    let me = cfg.raft_node_id;
    cfg.node_id = me.to_string();
    std::fs::create_dir_all(&cfg.data_dir).map_err(|e| e.to_string())?;
    let peers = raft_node::parse_peers(&cfg.raft_peers)?;
    if !peers.contains_key(&me) {
        return Err(format!("raft node {me} is not in --raft-peers"));
    }
    // A resync requested before the restart: wipe the replica first.
    let resynced = guaramq::cluster::membership::wipe_if_marked(&cfg.data_dir)?;
    let book = guaramq::cluster::membership::new_book(&peers);
    let liveness = liveness_window(&cfg);
    let mode = cfg.raft_local_mode.clone();
    let local = local_stores(&cfg, &mode)?;
    if cfg.cold_compaction_interval_ms > 0 {
        guaramq::storage::cold_compactor::spawn(
            local.events.clone(),
            Duration::from_millis(cfg.cold_compaction_interval_ms),
            4,
        );
    }
    let blocked: raft_node::Blocked = Default::default();
    let settings = RaftSettings {
        node_id: me,
        peers: peers.clone(),
        book: book.clone(),
        heartbeat_ms: cfg.raft_heartbeat_ms,
        append_window: cfg.raft_append_window,
        election_timeout_ms: (
            cfg.raft_election_timeout_min_ms,
            cfg.raft_election_timeout_max_ms,
        ),
        pre_vote: cfg.raft_pre_vote,
        snapshot_every: cfg.raft_snapshot_every,
    };
    let raft = raft_node::start(&settings, &cfg.data_dir, local.clone(), blocked.clone()).await?;
    let rpc = TcpListener::bind(&cfg.raft_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.raft_addr))?;
    let data_dir = cfg.data_dir.clone();
    let restart = Arc::new(move |_g: u32| {
        if let Err(e) = guaramq::cluster::membership::mark_resync(&data_dir) {
            tracing::error!(error = %e, "resync: não foi possível gravar o marcador");
            return;
        }
        tracing::warn!("resync: nó removido do cluster; reiniciando para apagar a réplica e voltar como learner");
        std::process::exit(75);
    });
    let (rraft, rbook, rrestart) = (raft.clone(), book.clone(), restart.clone());
    let ctl = Arc::new(raft_node::NodeCtl {
        me,
        book: book.clone(),
        liveness,
        on_resync: Some(Arc::new(move |g: u32| {
            let (raft, book, restart) = (rraft.clone(), rbook.clone(), rrestart.clone());
            tokio::spawn(async move {
                match guaramq::cluster::membership::resync_self(&raft, me, g, &book, liveness).await {
                    Ok(()) => restart(g),
                    Err(e) => tracing::warn!(error = %e, "resync recusado"),
                }
            });
        })),
    });
    tokio::spawn(raft_node::serve_rpc(rpc, raft.clone(), local.clone(), blocked, ctl));
    if !raft.is_initialized().await.map_err(|e| e.to_string())? {
        if resynced {
            guaramq::cluster::membership::spawn_join_loop(raft.clone(), me, 0, book.clone());
        } else if me == *peers.keys().next().unwrap() {
            if guaramq::cluster::membership::cluster_exists(&book, me, 0).await {
                // Fresh state on the bootstrap node of a running cluster.
                guaramq::cluster::membership::spawn_join_loop(raft.clone(), me, 0, book.clone());
            } else if let Err(e) = raft.initialize(peers.clone()).await {
                tracing::info!(error = %e, "raft initialize skipped");
            }
        }
    }
    guaramq::cluster::membership::spawn_monitor(
        raft.clone(),
        me,
        0,
        local.clone(),
        book.clone(),
        liveness,
        Duration::from_millis(cfg.raft_resync_check_ms),
        restart,
    );

    let directory = LeaderDirectory::new(Arc::new(RaftLeaderSource {
        raft: raft.clone(),
        book: book.clone(),
        me: me.to_string(),
    }));
    let amqp = TcpListener::bind(&cfg.amqp_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.amqp_addr))?;
    let admin = TcpListener::bind(&cfg.admin_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
    let (role_tx, role_rx) = watch::channel(None);
    let (local_admin_tx, local_admin_rx) = watch::channel(None);
    let (local_grpc_tx, local_grpc_rx) = watch::channel(None);
    if !cfg.grpc_addr.is_empty() {
        let grpc = TcpListener::bind(&cfg.grpc_addr)
            .await
            .map_err(|e| format!("bind {}: {e}", cfg.grpc_addr))?;
        tokio::spawn(run_grpc_proxy(grpc, local_grpc_rx, directory.clone()));
    }
    let cfg = Arc::new(cfg);
    tokio::spawn(run_admin_proxy(admin, local_admin_rx, directory.clone()));
    if sec.https.is_some() {
        tracing::warn!("admin HTTPS não está disponível nos modos lease/raft de grupo único (o admin público é um proxy para o líder); use um proxy TLS ou o modo multi-raft");
    }
    if !cfg.amqp_plain {
        tracing::warn!("--amqp-plain=false ignorado: neste modo os seguidores encaminham clientes para a porta AMQP do líder");
    }
    spawn_amqps(&sec, &cfg, role_rx.clone(), Some(directory.clone())).await?;
    tokio::spawn(guaramq::server::run_amqp_clustered(
        amqp,
        role_rx,
        Some(directory),
        cfg.clone(),
    ));
    let disk = DiskGuard::new(&cfg.data_dir, cfg.disk_circuit_breaker_pct);
    disk.check_now();
    disk.spawn_monitor(Duration::from_secs(5));
    tracing::info!(node = me, raft = %cfg.raft_addr, "raft node started");

    let leader = async {
        let mut metrics = raft.metrics();
        let term = loop {
            let m = metrics.borrow_watched().clone();
            if m.state == ServerState::Leader && m.current_leader == Some(me) {
                // Commit a blank entry of our term: every previous entry is
                // then committed and applied before we start serving.
                if raft.client_write(Command::Noop).await.is_ok() {
                    break raft.metrics().borrow_watched().current_term;
                }
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), metrics.changed()).await;
        };
        tracing::info!(node = me, raft_term = term, "raft leadership acquired");
        let replicated = Arc::new(Replicated {
            raft: raft.clone(),
            local: local.clone(),
        });
        // Restored through Raft proposals: every replica receives it.
        startup_restore(
            &cfg,
            &guaramq::backup::Stores {
                events: replicated.clone(),
                queues: replicated.clone(),
                topology: replicated.clone(),
            },
            None,
        )
        .await?;
        let broker = Broker::start(
            settings_from(&cfg),
            replicated.clone(),
            replicated.clone(),
            replicated,
            &RaftEpoch(term),
            disk.clone(),
        )
        .await
        .map_err(|e| e.to_string())?;
        let internal = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| e.to_string())?;
        let internal_addr = internal
            .local_addr()
            .map_err(|e| e.to_string())?
            .to_string();
        let b2 = broker.clone();
        let admin_auth = cfg.auth.clone();
        let members = guaramq::admin::membership_http::single_router(Arc::new(
            guaramq::admin::membership_http::Single {
                raft: raft.clone(),
                me,
                book: book.clone(),
                liveness,
            },
        ));
        tokio::spawn(async move {
            let _ = guaramq::admin::run(internal, b2, admin_auth, None, Some(members)).await;
        });
        local_admin_tx.send_replace(Some(internal_addr));
        let internal_grpc = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| e.to_string())?;
        let internal_grpc_addr = internal_grpc
            .local_addr()
            .map_err(|e| e.to_string())?
            .to_string();
        let b3 = broker.clone();
        tokio::spawn(async move {
            let _ = guaramq::admin::keda_grpc::run(internal_grpc, b3).await;
        });
        local_grpc_tx.send_replace(Some(internal_grpc_addr));
        role_tx.send_replace(Some(Arc::new(broker.clone()) as guaramq::core::BrokerRef));
        tracing::info!(
            node = me,
            raft_term = term,
            "raft leader ready: serving locally"
        );
        // Step-down => fail-stop; the supervisor restarts the node as follower.
        loop {
            if metrics.changed().await.is_err() {
                break;
            }
            let m = metrics.borrow_watched().clone();
            if m.state != ServerState::Leader || m.current_term != term {
                tracing::error!(node = me, new_term = m.current_term, state = ?m.state, "SELF-FENCING: raft leadership lost (fail-stop)");
                std::process::exit(75);
            }
        }
        Ok::<(), String>(())
    };
    tokio::select! {
        r = leader => r,
        _ = shutdown_signal() => {
            tracing::info!("termination signal: stopping raft node");
            let _ = raft.shutdown().await;
            Ok(())
        }
    }
}

/// How long a voter removal waits for the remaining voters to ack a fresh
/// heartbeat (an election timeout: a healthy voter acks many meanwhile).
fn liveness_window(cfg: &Config) -> Duration {
    Duration::from_millis(cfg.raft_election_timeout_max_ms.max(300))
}

fn settings_from(cfg: &Config) -> BrokerSettings {
    settings(cfg)
}

fn tiering_config(
    cfg: &Config,
) -> Result<Option<guaramq::storage::connectors::fs_log::TieringConfig>, String> {
    if cfg.s3_endpoint.is_empty() {
        return Ok(None);
    }
    let s3 = guaramq::storage::s3::S3Config::new_tls(
        &cfg.s3_endpoint,
        &cfg.s3_bucket,
        &cfg.s3_region,
        &cfg.s3_access_key,
        &cfg.s3_secret_key,
        (!cfg.s3_ca_file.is_empty()).then(|| std::path::Path::new(&cfg.s3_ca_file)),
    )?;
    // S3 being down must not stop the broker: tiering just keeps every
    // segment locally until uploads can be verified again.
    // Checked in the background, so that a silent S3 does not delay the ports.
    let (check, bucket) = (s3.clone(), cfg.s3_bucket.clone());
    std::thread::spawn(move || {
        if let Err(e) = guaramq::storage::s3::S3Client::new(check).ensure_bucket() {
            tracing::warn!(%bucket, error = %e, "S3 bucket not checked; uploads will try anyway");
        }
    });
    Ok(Some(guaramq::storage::connectors::fs_log::TieringConfig {
        s3,
        keep_local: cfg.tiering_keep_local_segments,
    }))
}

/// Multi-Raft: `--raft-groups N` independent groups, each a complete
/// GuaraMQ shard (topology, logs, queue state) with its own leader. Entities
/// are placed by `{hash tag}`; every node accepts any client and routes
/// each command to the leader of the owning group.
async fn run_multi_raft(mut cfg: Config, sec: Security) -> Result<(), String> {
    use guaramq::cluster::multi::node::{self, MultiSettings};
    use guaramq::cluster::raft_node::{self, RaftSettings};

    let me = cfg.raft_node_id;
    cfg.node_id = me.to_string();
    // Connection ids are unique cluster-wide: connection-scoped state
    // (exclusive queues, consumers) is forwarded between nodes.
    cfg.connection_id_base = me << 40;
    std::fs::create_dir_all(&cfg.data_dir).map_err(|e| e.to_string())?;
    let peers = raft_node::parse_peers(&cfg.raft_peers)?;
    if !peers.contains_key(&me) {
        return Err(format!("raft node {me} is not in --raft-peers"));
    }
    let groups = cfg.raft_groups;
    // One memory budget for the node, split among its groups (the page
    // cache of their local KV stores; the Raft log is the shared WAL).
    let budget = cfg.raft_cache_budget_mb.max(groups as usize * 4) * 1024 * 1024;
    let per_group = budget / groups as usize;
    let book = guaramq::cluster::membership::new_book(&peers);
    let settings = RaftSettings {
        node_id: me,
        peers: peers.clone(),
        book: book.clone(),
        heartbeat_ms: cfg.raft_heartbeat_ms,
        append_window: cfg.raft_append_window,
        election_timeout_ms: (
            cfg.raft_election_timeout_min_ms,
            cfg.raft_election_timeout_max_ms,
        ),
        pre_vote: cfg.raft_pre_vote,
        snapshot_every: cfg.raft_snapshot_every,
    };
    let disk = DiskGuard::new(&cfg.data_dir, cfg.disk_circuit_breaker_pct);
    disk.check_now();
    disk.spawn_monitor(Duration::from_secs(5));
    let mode = cfg.raft_local_mode.clone();
    let base_cfg = cfg.clone();
    let compaction = cfg.cold_compaction_interval_ms;
    let multi = node::start(
        MultiSettings {
            raft: settings,
            groups,
            default_group: cfg.raft_default_group,
            data_dir: cfg.data_dir.clone(),
            raft_addr: cfg.raft_addr.clone(),
            event_cache_bytes: cfg.raft_event_cache_mb * 1024 * 1024,
            leader_wait: Duration::from_millis(cfg.raft_election_timeout_max_ms * 6),
            balance_interval: Duration::from_millis(cfg.raft_balance_interval_ms),
            broker: settings_from(&cfg),
            disk: disk.clone(),
            replicas: cfg.raft_replicas,
            resync_check: Duration::from_millis(cfg.raft_resync_check_ms),
            liveness: liveness_window(&cfg),
            restore: (!cfg.restore_from.is_empty()).then(|| {
                (
                    std::path::PathBuf::from(&cfg.restore_from),
                    guaramq::backup::RestoreOptions {
                        until_ms: (cfg.restore_until_ms > 0).then_some(cfg.restore_until_ms),
                    },
                )
            }),
        },
        move |dir, _group| {
            let mut c = base_cfg.clone();
            c.data_dir = dir.to_path_buf();
            let stores = local_stores_with_cache(&c, &mode, per_group)?;
            if compaction > 0 {
                guaramq::storage::cold_compactor::spawn(
                    stores.events.clone(),
                    Duration::from_millis(compaction),
                    4,
                );
            }
            Ok(stores)
        },
    )
    .await?;
    let multi = Arc::new(multi);
    let amqp = TcpListener::bind(&cfg.amqp_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.amqp_addr))?;
    let admin = TcpListener::bind(&cfg.admin_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
    let router: guaramq::core::BrokerRef = Arc::new(multi.router.clone());
    let (_role_tx, role_rx) = tokio::sync::watch::channel(Some(router));
    let cfg = Arc::new(cfg);
    spawn_amqps(&sec, &cfg, role_rx.clone(), None).await?;
    if cfg.amqp_plain || sec.amqps.is_none() {
        tokio::spawn(guaramq::server::run_amqp_clustered(amqp, role_rx, None, cfg.clone()));
    }
    let m2 = multi.clone();
    let (admin_auth, https) = (cfg.auth.clone(), sec.https.clone());
    tokio::spawn(async move {
        let _ = guaramq::admin::multi_http::run(admin, m2, admin_auth, https).await;
    });
    if !cfg.grpc_addr.is_empty() {
        // KEDA External Scaler on every node: each queue's metrics come
        // from the leader of its group.
        let grpc = TcpListener::bind(&cfg.grpc_addr)
            .await
            .map_err(|e| format!("bind {}: {e}", cfg.grpc_addr))?;
        let router = multi.router.clone();
        tokio::spawn(async move {
            if let Err(e) = guaramq::admin::keda_grpc::run(grpc, router).await {
                tracing::error!(error = %e, "KEDA gRPC server stopped");
            }
        });
    }
    tracing::info!(node = me, groups, "multi-raft node started");
    shutdown_signal().await;
    tracing::info!("termination signal: stopping multi-raft node");
    for s in &multi.slots {
        let _ = s.raft.shutdown().await;
    }
    Ok(())
}
