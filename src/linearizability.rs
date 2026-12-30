//! Exact per-key Wing-Gong / Porcupine-style concurrent linearizability verifier
//! for single-key KV operation histories (`Put`, `Delete`, `Get`).
//!
//! Because `Put(k, v)`, `Delete(k)`, and `Get(k)` operate independently per key,
//! a multi-key KV history is linearizable if and only if its projection onto every
//! key `k` is independently linearizable. Within each key, the history is split at
//! exact quiescent boundaries (where every earlier operation completed strictly
//! before any later operation invoked), and exact reachable end-state sets are
//! propagated across boundaries using memoized DFS over the real-time partial order.

use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Single-key KV client operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Get { key: Vec<u8> },
}

impl ClientOp {
    pub fn key(&self) -> &[u8] {
        match self {
            ClientOp::Put { key, .. } => key,
            ClientOp::Delete { key } => key,
            ClientOp::Get { key } => key,
        }
    }
}

/// Observed response of a completed KV client operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientResult {
    Ok,
    Value(Option<Vec<u8>>),
}

/// Timestamped client operation invocation and completion record (monotonic nanoseconds).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEvent {
    pub op_id: usize,
    pub client_id: usize,
    pub invoke_ns: u64,
    pub complete_ns: u64,
    pub op: ClientOp,
    pub result: ClientResult,
}

/// Outcome of linearizability verification over a concurrent history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinearizabilityResult {
    pub linearizable: bool,
    pub total_ops: usize,
    pub keys_checked: usize,
    pub quiescent_components: usize,
    pub max_component_size: usize,
    pub failing_key: Option<Vec<u8>>,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BitMask {
    words: Vec<u64>,
}

impl BitMask {
    fn all_set(n: usize) -> Self {
        let num_words = n.div_ceil(64);
        let mut words = vec![u64::MAX; num_words];
        let rem = n % 64;
        if rem != 0 && !words.is_empty() {
            let last = words.len() - 1;
            words[last] = (1u64 << rem) - 1;
        }
        Self { words }
    }

    fn is_empty(&self) -> bool {
        self.words.iter().all(|&w| w == 0)
    }

    fn contains(&self, bit: usize) -> bool {
        let word = bit / 64;
        let offset = bit % 64;
        (self.words[word] & (1u64 << offset)) != 0
    }

    fn without(&self, bit: usize) -> Self {
        let mut next = self.clone();
        let word = bit / 64;
        let offset = bit % 64;
        next.words[word] &= !(1u64 << offset);
        next
    }
}

/// Verifies whether `history` admits a valid sequential linearization consistent with
/// real-time ordering (`complete_ns < invoke_ns`) and KV register semantics.
pub fn verify_linearizability(history: &[HistoryEvent]) -> LinearizabilityResult {
    let mut by_key: BTreeMap<Vec<u8>, Vec<HistoryEvent>> = BTreeMap::new();
    for ev in history {
        if ev.complete_ns < ev.invoke_ns {
            return LinearizabilityResult {
                linearizable: false,
                total_ops: history.len(),
                keys_checked: 0,
                quiescent_components: 0,
                max_component_size: 0,
                failing_key: Some(ev.op.key().to_vec()),
                detail: format!(
                    "invalid timestamp ordering on op {}: complete_ns ({}) < invoke_ns ({})",
                    ev.op_id, ev.complete_ns, ev.invoke_ns
                ),
            };
        }
        by_key
            .entry(ev.op.key().to_vec())
            .or_default()
            .push(ev.clone());
    }

    let mut keys_checked = 0usize;
    let mut total_components = 0usize;
    let mut max_component_size = 0usize;

    for (key, mut events) in by_key {
        keys_checked += 1;
        events.sort_by_key(|e| (e.invoke_ns, e.complete_ns, e.op_id));

        let components = split_quiescent_components(&events);
        total_components += components.len();

        let mut possible_states: BTreeSet<Option<Vec<u8>>> = BTreeSet::new();
        possible_states.insert(None);

        for comp in components {
            max_component_size = max_component_size.max(comp.len());
            let next_states = linearize_component(comp, &possible_states);
            if next_states.is_empty() {
                let key_str = String::from_utf8_lossy(&key);
                return LinearizabilityResult {
                    linearizable: false,
                    total_ops: history.len(),
                    keys_checked,
                    quiescent_components: total_components,
                    max_component_size,
                    failing_key: Some(key.clone()),
                    detail: format!(
                        "non-linearizable history detected for key '{key_str}' in component of {} ops",
                        comp.len()
                    ),
                };
            }
            possible_states = next_states;
        }
    }

    LinearizabilityResult {
        linearizable: true,
        total_ops: history.len(),
        keys_checked,
        quiescent_components: total_components,
        max_component_size,
        failing_key: None,
        detail: "all per-key histories are strictly linearizable".to_string(),
    }
}

fn split_quiescent_components(events: &[HistoryEvent]) -> Vec<&[HistoryEvent]> {
    if events.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut max_complete = events[0].complete_ns;

    for i in 1..events.len() {
        if events[i].invoke_ns > max_complete {
            out.push(&events[start..i]);
            start = i;
            max_complete = events[i].complete_ns;
        } else if events[i].complete_ns > max_complete {
            max_complete = events[i].complete_ns;
        }
    }
    out.push(&events[start..]);
    out
}

fn apply_op(
    current: &Option<Vec<u8>>,
    op: &ClientOp,
    result: &ClientResult,
) -> Option<Option<Vec<u8>>> {
    match (op, result) {
        (ClientOp::Put { value, .. }, ClientResult::Ok) => Some(Some(value.clone())),
        (ClientOp::Delete { .. }, ClientResult::Ok) => Some(None),
        (ClientOp::Get { .. }, ClientResult::Value(observed)) => {
            if observed == current {
                Some(current.clone())
            } else {
                None
            }
        }
        _ => None,
    }
}

fn linearize_component(
    comp: &[HistoryEvent],
    initial_states: &BTreeSet<Option<Vec<u8>>>,
) -> BTreeSet<Option<Vec<u8>>> {
    let n = comp.len();
    let full_mask = BitMask::all_set(n);
    let mut visited: HashSet<(BitMask, Option<Vec<u8>>)> = HashSet::new();
    let mut reachable_end_states: BTreeSet<Option<Vec<u8>>> = BTreeSet::new();

    for init_val in initial_states {
        let mut stack: Vec<(BitMask, Option<Vec<u8>>)> =
            vec![(full_mask.clone(), init_val.clone())];
        while let Some((remaining, cur_val)) = stack.pop() {
            if remaining.is_empty() {
                reachable_end_states.insert(cur_val);
                continue;
            }
            if !visited.insert((remaining.clone(), cur_val.clone())) {
                continue;
            }

            // Find the minimum completion timestamp among all remaining operations:
            // an operation `i` is minimal in real-time order iff `invoke_ns[i] <= min_complete`.
            let mut min_complete = u64::MAX;
            for (idx, ev) in comp.iter().enumerate() {
                if remaining.contains(idx) && ev.complete_ns < min_complete {
                    min_complete = ev.complete_ns;
                }
            }

            for (idx, ev) in comp.iter().enumerate() {
                if !remaining.contains(idx) || ev.invoke_ns > min_complete {
                    continue;
                }
                if let Some(next_val) = apply_op(&cur_val, &ev.op, &ev.result) {
                    let next_mask = remaining.without(idx);
                    stack.push((next_mask, next_val));
                }
            }
        }
    }

    reachable_end_states
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_concurrent_put_and_get_interleaving() {
        // Client 1: Put(k, "v1") [0, 100]
        // Client 2: Get(k) -> Some("v1") [20, 80]  (linearizable right after Put)
        // Client 3: Get(k) -> None [10, 50]        (linearizable right before Put)
        let history = vec![
            HistoryEvent {
                op_id: 1,
                client_id: 1,
                invoke_ns: 0,
                complete_ns: 100,
                op: ClientOp::Put {
                    key: b"k".to_vec(),
                    value: b"v1".to_vec(),
                },
                result: ClientResult::Ok,
            },
            HistoryEvent {
                op_id: 2,
                client_id: 2,
                invoke_ns: 20,
                complete_ns: 80,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(Some(b"v1".to_vec())),
            },
            HistoryEvent {
                op_id: 3,
                client_id: 3,
                invoke_ns: 10,
                complete_ns: 50,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(None),
            },
        ];
        let res = verify_linearizability(&history);
        assert!(res.linearizable, "{}", res.detail);
        assert_eq!(res.total_ops, 3);
        assert_eq!(res.keys_checked, 1);
    }

    #[test]
    fn rejects_stale_read_after_completed_write() {
        // Put(k, "v1") [0, 50] completes strictly before Get(k) [60, 90] returns None.
        let history = vec![
            HistoryEvent {
                op_id: 1,
                client_id: 1,
                invoke_ns: 0,
                complete_ns: 50,
                op: ClientOp::Put {
                    key: b"k".to_vec(),
                    value: b"v1".to_vec(),
                },
                result: ClientResult::Ok,
            },
            HistoryEvent {
                op_id: 2,
                client_id: 2,
                invoke_ns: 60,
                complete_ns: 90,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(None),
            },
        ];
        let res = verify_linearizability(&history);
        assert!(!res.linearizable);
        assert_eq!(res.failing_key.as_deref(), Some(b"k".as_slice()));
    }

    #[test]
    fn rejects_non_linearizable_concurrent_read_reversal() {
        // Put(k, "v1") [0, 100]
        // Get1(k) -> Some("v1") [10, 30]  (must linearize AFTER Put)
        // Get2(k) -> None [40, 60]        (invoked AFTER Get1 completed, so cannot see None!)
        let history = vec![
            HistoryEvent {
                op_id: 1,
                client_id: 1,
                invoke_ns: 0,
                complete_ns: 100,
                op: ClientOp::Put {
                    key: b"k".to_vec(),
                    value: b"v1".to_vec(),
                },
                result: ClientResult::Ok,
            },
            HistoryEvent {
                op_id: 2,
                client_id: 2,
                invoke_ns: 10,
                complete_ns: 30,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(Some(b"v1".to_vec())),
            },
            HistoryEvent {
                op_id: 3,
                client_id: 3,
                invoke_ns: 40,
                complete_ns: 60,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(None),
            },
        ];
        let res = verify_linearizability(&history);
        assert!(!res.linearizable);
    }

    #[test]
    fn propagates_ambiguous_end_states_across_quiescent_boundary() {
        // Component 1: concurrent Put(k, "a") [0, 50] and Put(k, "b") [10, 60] -> can end in "a" OR "b"
        // Component 2: Get(k) [100, 120] sees "a" (valid iff Put("b") linearized before Put("a"))
        let history = vec![
            HistoryEvent {
                op_id: 1,
                client_id: 1,
                invoke_ns: 0,
                complete_ns: 50,
                op: ClientOp::Put {
                    key: b"k".to_vec(),
                    value: b"a".to_vec(),
                },
                result: ClientResult::Ok,
            },
            HistoryEvent {
                op_id: 2,
                client_id: 2,
                invoke_ns: 10,
                complete_ns: 60,
                op: ClientOp::Put {
                    key: b"k".to_vec(),
                    value: b"b".to_vec(),
                },
                result: ClientResult::Ok,
            },
            HistoryEvent {
                op_id: 3,
                client_id: 3,
                invoke_ns: 100,
                complete_ns: 120,
                op: ClientOp::Get { key: b"k".to_vec() },
                result: ClientResult::Value(Some(b"a".to_vec())),
            },
        ];
        let res = verify_linearizability(&history);
        assert!(res.linearizable, "{}", res.detail);
        assert_eq!(res.quiescent_components, 2);
    }
}
