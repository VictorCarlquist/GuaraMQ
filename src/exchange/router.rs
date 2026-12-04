//! `ExchangeRouter` (Boundary 4): single signature
//! `route(routing_key, headers) -> HashSet<QueueId>`, deduplicated.
//!
//! v0.1: `Direct` and `Fanout`. v0.2: `TopicTrie` (`*` and `#`) and `Headers`
//! (`x-match = all/any`, ignoring `x-` keys), plugged in without changing the
//! signature or the exchange delivery flow.

use crate::core::command::ExchangeKind;
use crate::core::value::{FieldValue, HeaderMap};
use std::collections::{HashMap, HashSet};

pub type QueueId = String;

pub trait ExchangeRouter: Send {
    /// Queues matching the event (no duplicates).
    fn route(&self, routing_key: &str, headers: &HeaderMap) -> HashSet<QueueId>;
    fn bind(&mut self, queue: &str, binding_key: &str, arguments: &HeaderMap);
    /// Removes a binding; returns `true` if it existed.
    fn unbind(&mut self, queue: &str, binding_key: &str, arguments: &HeaderMap) -> bool;
    fn unbind_queue(&mut self, queue: &str);
    /// Does the queue still have any binding on this exchange?
    fn is_bound(&self, queue: &str) -> bool;
    fn has_bindings(&self) -> bool;
}

/// Exact `routing_key == binding_key` match: `HashMap<String, HashSet<QueueId>>`.
#[derive(Default)]
pub struct DirectRouter {
    by_key: HashMap<String, HashSet<QueueId>>,
}

impl ExchangeRouter for DirectRouter {
    fn route(&self, routing_key: &str, _headers: &HeaderMap) -> HashSet<QueueId> {
        self.by_key.get(routing_key).cloned().unwrap_or_default()
    }

    fn bind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) {
        self.by_key
            .entry(binding_key.to_string())
            .or_default()
            .insert(queue.to_string());
    }

    fn unbind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) -> bool {
        let Some(set) = self.by_key.get_mut(binding_key) else {
            return false;
        };
        let removed = set.remove(queue);
        if set.is_empty() {
            self.by_key.remove(binding_key);
        }
        removed
    }

    fn unbind_queue(&mut self, queue: &str) {
        self.by_key.retain(|_, set| {
            set.remove(queue);
            !set.is_empty()
        });
    }

    fn is_bound(&self, queue: &str) -> bool {
        self.by_key.values().any(|s| s.contains(queue))
    }

    fn has_bindings(&self) -> bool {
        !self.by_key.is_empty()
    }
}

/// Ignores `routing_key` and `headers`: every bound queue (`HashSet<QueueId>`).
#[derive(Default)]
pub struct FanoutRouter {
    /// Queue -> binding keys (the same pair may have several keys).
    queues: HashMap<QueueId, HashSet<String>>,
}

impl ExchangeRouter for FanoutRouter {
    fn route(&self, _routing_key: &str, _headers: &HeaderMap) -> HashSet<QueueId> {
        self.queues.keys().cloned().collect()
    }

    fn bind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) {
        self.queues
            .entry(queue.to_string())
            .or_default()
            .insert(binding_key.to_string());
    }

    fn unbind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) -> bool {
        let Some(keys) = self.queues.get_mut(queue) else {
            return false;
        };
        let removed = keys.remove(binding_key);
        if keys.is_empty() {
            self.queues.remove(queue);
        }
        removed
    }

    fn unbind_queue(&mut self, queue: &str) {
        self.queues.remove(queue);
    }

    fn is_bound(&self, queue: &str) -> bool {
        self.queues.contains_key(queue)
    }

    fn has_bindings(&self) -> bool {
        !self.queues.is_empty()
    }
}

/// Hierarchical routing over `.`-separated words: `*` matches exactly one
/// word and `#` matches zero or more words. Implemented as a segment trie.
#[derive(Default)]
struct TopicNode {
    children: HashMap<String, TopicNode>,
    star: Option<Box<TopicNode>>,
    hash: Option<Box<TopicNode>>,
    queues: HashSet<QueueId>,
}

impl TopicNode {
    fn is_empty(&self) -> bool {
        self.queues.is_empty()
            && self.children.is_empty()
            && self.star.is_none()
            && self.hash.is_none()
    }

    fn walk(&self, words: &[&str], i: usize, out: &mut HashSet<QueueId>) {
        if let Some(h) = &self.hash {
            for j in i..=words.len() {
                h.walk(words, j, out);
            }
        }
        if i == words.len() {
            out.extend(self.queues.iter().cloned());
            return;
        }
        if let Some(c) = self.children.get(words[i]) {
            c.walk(words, i + 1, out);
        }
        if let Some(s) = &self.star {
            s.walk(words, i + 1, out);
        }
    }

    fn insert(&mut self, words: &[&str], queue: &str) {
        match words.split_first() {
            None => {
                self.queues.insert(queue.to_string());
            }
            Some((w, rest)) => {
                let child = match *w {
                    "*" => self.star.get_or_insert_with(Default::default).as_mut(),
                    "#" => self.hash.get_or_insert_with(Default::default).as_mut(),
                    lit => self.children.entry(lit.to_string()).or_default(),
                };
                child.insert(rest, queue);
            }
        }
    }

    /// Removes the binding; prunes empty branches. Returns whether it existed.
    fn remove(&mut self, words: &[&str], queue: &str) -> bool {
        match words.split_first() {
            None => self.queues.remove(queue),
            Some((w, rest)) => {
                let (removed, empty) = match *w {
                    "*" | "#" => {
                        let slot = if *w == "*" {
                            &mut self.star
                        } else {
                            &mut self.hash
                        };
                        match slot {
                            Some(c) => {
                                let r = c.remove(rest, queue);
                                let e = c.is_empty();
                                if e {
                                    *slot = None;
                                }
                                (r, false)
                            }
                            None => (false, false),
                        }
                    }
                    lit => match self.children.get_mut(lit) {
                        Some(c) => {
                            let r = c.remove(rest, queue);
                            (r, c.is_empty())
                        }
                        None => (false, false),
                    },
                };
                if empty {
                    self.children.remove(*w);
                }
                removed
            }
        }
    }
}

fn topic_words(key: &str) -> Vec<&str> {
    if key.is_empty() {
        Vec::new()
    } else {
        key.split('.').collect()
    }
}

/// `TopicTrie` router: O(L) in the number of key segments (plus `#` fan-out).
#[derive(Default)]
pub struct TopicRouter {
    root: TopicNode,
    keys_by_queue: HashMap<QueueId, HashSet<String>>,
}

impl ExchangeRouter for TopicRouter {
    fn route(&self, routing_key: &str, _headers: &HeaderMap) -> HashSet<QueueId> {
        let mut out = HashSet::new();
        self.root.walk(&topic_words(routing_key), 0, &mut out);
        out
    }

    fn bind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) {
        self.root.insert(&topic_words(binding_key), queue);
        self.keys_by_queue
            .entry(queue.to_string())
            .or_default()
            .insert(binding_key.to_string());
    }

    fn unbind(&mut self, queue: &str, binding_key: &str, _arguments: &HeaderMap) -> bool {
        let removed = self.root.remove(&topic_words(binding_key), queue);
        if let Some(keys) = self.keys_by_queue.get_mut(queue) {
            keys.remove(binding_key);
            if keys.is_empty() {
                self.keys_by_queue.remove(queue);
            }
        }
        removed
    }

    fn unbind_queue(&mut self, queue: &str) {
        if let Some(keys) = self.keys_by_queue.remove(queue) {
            for k in keys {
                self.root.remove(&topic_words(&k), queue);
            }
        }
    }

    fn is_bound(&self, queue: &str) -> bool {
        self.keys_by_queue.contains_key(queue)
    }

    fn has_bindings(&self) -> bool {
        !self.keys_by_queue.is_empty()
    }
}

/// String-level topic match (used for replay/recovery of a single binding).
pub fn topic_matches(binding_key: &str, routing_key: &str) -> bool {
    let mut node = TopicNode::default();
    node.insert(&topic_words(binding_key), "q");
    let mut out = HashSet::new();
    node.walk(&topic_words(routing_key), 0, &mut out);
    !out.is_empty()
}

fn value_eq(a: &FieldValue, b: &FieldValue) -> bool {
    if let (Some(x), Some(y)) = (a.as_string(), b.as_string()) {
        return x == y;
    }
    let num = |v: &FieldValue| -> Option<f64> {
        Some(match *v {
            FieldValue::I8(n) => n as f64,
            FieldValue::U8(n) => n as f64,
            FieldValue::I16(n) => n as f64,
            FieldValue::U16(n) => n as f64,
            FieldValue::I32(n) => n as f64,
            FieldValue::U32(n) => n as f64,
            FieldValue::I64(n) => n as f64,
            FieldValue::F32(n) => n as f64,
            FieldValue::F64(n) => n,
            FieldValue::Timestamp(n) => n as f64,
            _ => return None,
        })
    };
    match (num(a), num(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a == b,
    }
}

/// Headers matching: keys starting with `x-` are broker control metadata and
/// are ignored. `x-match = all` (default) requires every pair, `any` at least
/// one. A `Void` binding value only requires the header to be present.
pub fn headers_match(arguments: &HeaderMap, headers: &HeaderMap) -> bool {
    let any = matches!(
        arguments
            .get("x-match")
            .and_then(|v| v.as_string())
            .as_deref(),
        Some("any")
    );
    let mut pairs = arguments
        .iter()
        .filter(|(k, _)| !k.starts_with("x-"))
        .peekable();
    if pairs.peek().is_none() {
        return !any;
    }
    let check = |(k, v): (&String, &FieldValue)| match headers.get(k) {
        None => false,
        Some(h) => matches!(v, FieldValue::Void) || value_eq(v, h),
    };
    if any {
        pairs.any(check)
    } else {
        pairs.all(check)
    }
}

/// `Headers` router: `Vec<HeaderBinding>` evaluated per event (O(B × H)).
#[derive(Default)]
pub struct HeadersRouter {
    bindings: Vec<(QueueId, String, HeaderMap)>,
}

impl ExchangeRouter for HeadersRouter {
    fn route(&self, _routing_key: &str, headers: &HeaderMap) -> HashSet<QueueId> {
        self.bindings
            .iter()
            .filter(|(_, _, args)| headers_match(args, headers))
            .map(|(q, _, _)| q.clone())
            .collect()
    }

    fn bind(&mut self, queue: &str, binding_key: &str, arguments: &HeaderMap) {
        if !self
            .bindings
            .iter()
            .any(|(q, k, a)| q == queue && k == binding_key && a == arguments)
        {
            self.bindings.push((
                queue.to_string(),
                binding_key.to_string(),
                arguments.clone(),
            ));
        }
    }

    fn unbind(&mut self, queue: &str, binding_key: &str, arguments: &HeaderMap) -> bool {
        let before = self.bindings.len();
        self.bindings
            .retain(|(q, k, a)| !(q == queue && k == binding_key && a == arguments));
        self.bindings.len() != before
    }

    fn unbind_queue(&mut self, queue: &str) {
        self.bindings.retain(|(q, _, _)| q != queue);
    }

    fn is_bound(&self, queue: &str) -> bool {
        self.bindings.iter().any(|(q, _, _)| q == queue)
    }

    fn has_bindings(&self) -> bool {
        !self.bindings.is_empty()
    }
}

/// Creates the router for the exchange type.
pub fn router_for(kind: ExchangeKind) -> Option<Box<dyn ExchangeRouter>> {
    Some(match kind {
        ExchangeKind::Direct => Box::<DirectRouter>::default(),
        ExchangeKind::Fanout => Box::<FanoutRouter>::default(),
        ExchangeKind::Topic => Box::<TopicRouter>::default(),
        ExchangeKind::Headers => Box::<HeadersRouter>::default(),
    })
}

/// Evaluates a single binding against an event (used by replay and recovery,
/// where each binding has its own `start_offset`).
pub fn binding_matches(
    kind: ExchangeKind,
    binding_key: &str,
    arguments: &HeaderMap,
    routing_key: &str,
    headers: &HeaderMap,
) -> bool {
    match kind {
        ExchangeKind::Direct => binding_key == routing_key,
        ExchangeKind::Fanout => true,
        ExchangeKind::Topic => topic_matches(binding_key, routing_key),
        ExchangeKind::Headers => headers_match(arguments, headers),
    }
}

/// Binding filter with the offsets it covers: from its creation
/// (`start_offset`) to its removal (`end_offset`, `u64::MAX` while bound).
#[derive(Clone, Debug)]
pub struct BindingFilter {
    pub kind: ExchangeKind,
    pub binding_key: String,
    pub arguments: HeaderMap,
    pub start_offset: u64,
    pub end_offset: u64,
}

impl BindingFilter {
    pub fn matches(&self, offset: u64, routing_key: &str, headers: &HeaderMap) -> bool {
        offset >= self.start_offset
            && offset <= self.end_offset
            && binding_matches(
                self.kind,
                &self.binding_key,
                &self.arguments,
                routing_key,
                headers,
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h() -> HeaderMap {
        HeaderMap::new()
    }

    #[test]
    fn direct_routes_exact_key_and_dedupes() {
        let mut r = DirectRouter::default();
        r.bind("q1", "pedido.pago", &h());
        r.bind("q1", "pedido.pago", &h()); // duplicate binding
        r.bind("q2", "pedido.pago", &h());
        r.bind("q3", "pedido.criado", &h());
        let out = r.route("pedido.pago", &h());
        assert_eq!(out.len(), 2);
        assert!(out.contains("q1") && out.contains("q2"));
        assert!(r.route("pedido.cancelado", &h()).is_empty());
        assert!(r.unbind("q1", "pedido.pago", &h()));
        assert!(!r.unbind("q1", "pedido.pago", &h()));
        assert!(!r.is_bound("q1"));
        r.unbind_queue("q2");
        assert_eq!(r.route("pedido.pago", &h()).len(), 0);
        assert!(r.has_bindings());
    }

    #[test]
    fn fanout_ignores_key_and_dedupes_multiple_bindings() {
        let mut r = FanoutRouter::default();
        r.bind("q1", "a", &h());
        r.bind("q1", "b", &h()); // same queue, two keys
        r.bind("q2", "", &h());
        let out = r.route("qualquer", &h());
        assert_eq!(out.len(), 2);
        assert!(r.unbind("q1", "a", &h()));
        assert!(r.is_bound("q1"));
        assert!(r.unbind("q1", "b", &h()));
        assert!(!r.is_bound("q1"));
    }

    #[test]
    fn binding_filter_respects_start_offset() {
        let f = BindingFilter {
            kind: ExchangeKind::Direct,
            binding_key: "k".into(),
            arguments: h(),
            start_offset: 10,
            end_offset: 20,
        };
        assert!(!f.matches(9, "k", &h()));
        assert!(f.matches(10, "k", &h()));
        assert!(!f.matches(11, "x", &h()));
        assert!(f.matches(20, "k", &h()));
        assert!(!f.matches(21, "k", &h()));
    }

    #[test]
    fn topic_wildcards() {
        let cases = [
            ("pedido.*.pago", "pedido.br.pago", true),
            ("pedido.*.pago", "pedido.pago", false),
            ("pedido.*.pago", "pedido.br.sp.pago", false),
            ("faturamento.#", "faturamento", true),
            ("faturamento.#", "faturamento.a.b.c", true),
            ("#", "", true),
            ("#", "a.b", true),
            ("#.pago", "pedido.br.pago", true),
            ("#.pago", "pago", true),
            ("a.#.z", "a.z", true),
            ("a.#.z", "a.b.c.z", true),
            ("a.#.z", "a.b.c", false),
            ("*", "a", true),
            ("*", "a.b", false),
            ("*", "", false),
            ("a.b", "a.b", true),
            ("", "", true),
            ("#.#", "x", true),
        ];
        for (b, k, want) in cases {
            assert_eq!(topic_matches(b, k), want, "binding {b:?} key {k:?}");
        }
    }

    #[test]
    fn topic_router_dedupes_overlapping_bindings() {
        let mut r = TopicRouter::default();
        r.bind("q1", "pedido.*", &h());
        r.bind("q1", "*.pago", &h());
        r.bind("q2", "#", &h());
        let out = r.route("pedido.pago", &h());
        assert_eq!(out.len(), 2, "q1 must appear once: {out:?}");
        assert!(r.unbind("q1", "pedido.*", &h()));
        assert!(r.is_bound("q1"));
        assert_eq!(r.route("pedido.criado", &h()).len(), 1);
        r.unbind_queue("q1");
        r.unbind_queue("q2");
        assert!(!r.has_bindings());
        assert!(r.root.is_empty(), "trie must be pruned");
    }

    fn hm(pairs: &[(&str, FieldValue)]) -> HeaderMap {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn headers_all_any_and_x_prefix() {
        let all = hm(&[
            ("x-match", FieldValue::str("all")),
            ("x-replay-from", FieldValue::I32(0)),
            ("regiao", FieldValue::str("br")),
            ("prioridade", FieldValue::str("alta")),
        ]);
        let any = hm(&[
            ("x-match", FieldValue::str("any")),
            ("regiao", FieldValue::str("br")),
            ("prioridade", FieldValue::str("alta")),
        ]);
        let both = hm(&[
            ("regiao", FieldValue::Bytes(b"br".to_vec())),
            ("prioridade", FieldValue::str("alta")),
        ]);
        let one = hm(&[("regiao", FieldValue::str("br"))]);
        let none = hm(&[
            ("regiao", FieldValue::str("us")),
            ("x-aggregate-id", FieldValue::str("br")),
        ]);
        assert!(headers_match(&all, &both));
        assert!(!headers_match(&all, &one));
        assert!(headers_match(&any, &one));
        assert!(!headers_match(&any, &none));
        assert!(headers_match(
            &hm(&[("n", FieldValue::I32(5))]),
            &hm(&[("n", FieldValue::I64(5))])
        ));
        assert!(headers_match(
            &hm(&[("k", FieldValue::Void)]),
            &hm(&[("k", FieldValue::str("x"))])
        ));
        assert!(
            headers_match(&HeaderMap::new(), &one),
            "empty all-binding matches everything"
        );

        let mut r = HeadersRouter::default();
        r.bind("vip", "", &all);
        r.bind("vip", "", &any); // overlapping bindings on the same queue
        assert_eq!(r.route("", &both).len(), 1);
        assert!(r.unbind("vip", "", &all));
        assert!(r.is_bound("vip"));
    }
}
