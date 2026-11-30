//! Multi-Raft: several independent Raft groups per cluster, each a complete
//! GuaraMQ shard (topology, exchange logs, queue state), with leaders spread
//! over the nodes. See `placement` (who owns what), `router` (where commands
//! go), `bus` (forwarding between nodes), `cache` (remote delivery payloads)
//! and `node` (group lifecycle, fencing and leader balancing).

pub mod bus;
pub mod cache;
pub mod node;
pub mod placement;
pub mod router;
