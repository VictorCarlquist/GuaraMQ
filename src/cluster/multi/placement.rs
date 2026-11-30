//! Entity placement: which Raft group owns an exchange or a queue.
//!
//! Placement is a pure function of the name, so every node computes it
//! locally — no metadata group, no placement races, no stale routing table.
//! Like Redis Cluster hash tags, only the part inside the first `{...}` is
//! hashed: `{pedidos}.log` and `{pedidos}.faturamento` always share a group,
//! which is what bindings and dead-lettering need (they never cross groups).
//! Names without a tag live in the default group, so applications written
//! for a single group keep working unchanged.

use crate::queue::engine::fnv1a;

pub type GroupId = u32;

/// The hash tag of a name (`{tag}` anywhere in it), if any.
pub fn tag(name: &str) -> Option<&str> {
    let start = name.find('{')?;
    let len = name[start + 1..].find('}')?;
    let t = &name[start + 1..start + 1 + len];
    (!t.is_empty()).then_some(t)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Placement {
    pub groups: GroupId,
    pub default_group: GroupId,
}

impl Placement {
    pub fn new(groups: GroupId, default_group: GroupId) -> Self {
        let groups = groups.max(1);
        Self {
            groups,
            default_group: default_group % groups,
        }
    }

    pub fn group_of(&self, name: &str) -> GroupId {
        match tag(name) {
            Some(t) => (fnv1a(t.as_bytes()) % self.groups as u64) as GroupId,
            None => self.default_group,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_and_groups() {
        assert_eq!(tag("{pedidos}.log"), Some("pedidos"));
        assert_eq!(tag("fila.{pedidos}"), Some("pedidos"));
        assert_eq!(tag("{pedidos}.log~p3"), Some("pedidos"), "partitions follow");
        assert_eq!(tag("{}.x"), None);
        assert_eq!(tag("plain"), None);
        let p = Placement::new(4, 1);
        assert_eq!(p.group_of("plain"), 1);
        assert_eq!(p.group_of("amq.gen-123"), 1);
        assert_eq!(p.group_of("{a}.log"), p.group_of("{a}.queue"));
        let spread: std::collections::HashSet<_> =
            (0..64).map(|i| p.group_of(&format!("{{t{i}}}.x"))).collect();
        assert_eq!(spread.len(), 4, "tags spread over every group");
    }
}
