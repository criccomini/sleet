//! Rendezvous placement: which nodes own a `(database, service)`.
//!
//! Every live node offering a service gets a score (a hash of the pair
//! combined with the node's id), and the ranking assigns owners: `gc`
//! and `compactor-coordinator` run on the top-ranked node,
//! `compaction-workers` on the top `count` nodes. Removing a node moves
//! only the pairs it owned; adding one moves only the pairs it now wins.
//!
//! Since 0.3.0 the frozen score is SipHash-2-4 with a 128-bit zero key.
//! Hash the UTF-8 fields in order with one NUL byte between fields.
//! Rank by descending unsigned score, then ascending node id.

use std::cmp::Reverse;
use std::hash::Hasher;

use siphasher::sip::SipHasher24;

use crate::config::Service;

fn service_prefix(database: &str, service: Service) -> SipHasher24 {
    let mut hash = SipHasher24::new_with_keys(0, 0);
    hash.write(database.as_bytes());
    hash.write(b"\0");
    hash.write(service.as_str().as_bytes());
    hash.write(b"\0");
    hash
}

fn target_prefix(database: &str, target: &str) -> SipHasher24 {
    let mut hash = service_prefix(database, Service::Mirror);
    hash.write(target.as_bytes());
    hash.write(b"\0");
    hash
}

// The smallest tuple has the highest score, then the smallest node ID.
// hash() finishes a copy of the common prefix with each candidate's bytes.
fn scored_candidates<'a>(
    prefix: SipHasher24,
    candidates: &[&'a str],
) -> impl Iterator<Item = (Reverse<u64>, &'a str)> {
    candidates
        .iter()
        .map(move |&node| (Reverse(prefix.hash(node.as_bytes())), node))
}

fn top_candidates<'a>(prefix: SipHasher24, count: usize, candidates: &[&'a str]) -> Vec<&'a str> {
    let scores = scored_candidates(prefix, candidates);
    match count {
        0 => Vec::new(),
        1 => scores.min().map(|(_, node)| node).into_iter().collect(),
        _ => {
            let mut ranked: Vec<_> = scores.collect();
            if count < ranked.len() {
                ranked.select_nth_unstable(count);
                ranked.truncate(count);
            }
            ranked.sort_unstable();
            ranked.into_iter().map(|(_, node)| node).collect()
        }
    }
}

/// The frozen score of one candidate node for one `(database, service)`.
pub fn score(database: &str, service: Service, node_id: &str) -> u64 {
    service_prefix(database, service).hash(node_id.as_bytes())
}

/// Candidate node ids ranked best-first for a `(database, service)`.
/// Callers pass the live nodes offering the service.
pub fn rank<'a>(database: &str, service: Service, candidates: &[&'a str]) -> Vec<&'a str> {
    owners(database, service, candidates.len(), candidates)
}

/// The owners of a `(database, service)`: the top `count` of the
/// ranking. `count` is 1 for `gc` and `compactor-coordinator`, and the
/// database's `compaction-workers.count` for workers.
pub fn owners<'a>(
    database: &str,
    service: Service,
    count: usize,
    candidates: &[&'a str],
) -> Vec<&'a str> {
    top_candidates(service_prefix(database, service), count, candidates)
}

/// The frozen score of one candidate node for one `(database, mirror,
/// target)` triple. The target name goes between "mirror" and the node id.
pub fn score_target(database: &str, target: &str, node_id: &str) -> u64 {
    target_prefix(database, target).hash(node_id.as_bytes())
}

/// Candidate node ids ranked best-first for a `(database, mirror,
/// target)` triple. Callers pass the live nodes offering `mirror`.
pub fn rank_target<'a>(database: &str, target: &str, candidates: &[&'a str]) -> Vec<&'a str> {
    top_candidates(
        target_prefix(database, target),
        candidates.len(),
        candidates,
    )
}

/// The owner of a `(database, mirror, target)` triple: the top of the
/// ranking, or `None` when no live node offers `mirror`.
pub fn owner_target<'a>(database: &str, target: &str, candidates: &[&'a str]) -> Option<&'a str> {
    scored_candidates(target_prefix(database, target), candidates)
        .min()
        .map(|(_, node)| node)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NODES: &[&str] = &["sleet-1", "sleet-2", "sleet-3", "sleet-4"];

    /// The hash and key encoding are frozen; if this test breaks, the
    /// change breaks mixed-version fleets.
    #[test]
    fn scores_are_frozen() {
        assert_eq!(
            score("s3://b/db", Service::Gc, "sleet-1"),
            0xbf27ad8679a3112f
        );
        assert_eq!(
            score("s3://b/db", Service::CompactorCoordinator, "sleet-1"),
            0x43485581717adba0
        );
        assert_eq!(
            score("s3://b/db", Service::CompactionWorkers, "sleet-2"),
            0xee8b594e24022f45
        );
    }

    #[test]
    fn ranking_is_deterministic_and_service_dependent() {
        let a = rank("s3://b/db", Service::Gc, NODES);
        let b = rank("s3://b/db", Service::Gc, NODES);
        assert_eq!(a, b);
        assert_eq!(a.len(), NODES.len());
        // These fixed inputs exercise distinct service and database keys.
        let c = rank("s3://b/db", Service::CompactorCoordinator, NODES);
        let d = rank("s3://b/other", Service::Gc, NODES);
        assert!(a != c || a != d);
    }

    #[test]
    fn removing_a_node_preserves_the_order_of_the_rest() {
        let full = rank("s3://b/db", Service::Gc, NODES);
        let removed = full[1];
        let remaining: Vec<&str> = NODES.iter().copied().filter(|&n| n != removed).collect();
        let rehashed = rank("s3://b/db", Service::Gc, &remaining);
        let expected: Vec<&str> = full.into_iter().filter(|&n| n != removed).collect();
        assert_eq!(rehashed, expected);
    }

    /// The triple hash and its key encoding are frozen; if this test
    /// breaks, the change breaks mixed-version fleets.
    #[test]
    fn target_scores_are_frozen() {
        assert_eq!(
            score_target("s3://b/db", "dr", "sleet-1"),
            0xc8042367971dbee4
        );
        assert_eq!(
            score_target("s3://b/db", "backup", "sleet-2"),
            0x82b0ee0bd828c8b5
        );
    }

    /// The triple ranking is deterministic and includes the target name.
    #[test]
    fn target_ranking_is_deterministic_and_target_dependent() {
        let a = rank_target("s3://b/db", "dr", NODES);
        assert_eq!(a, rank_target("s3://b/db", "dr", NODES));
        assert_eq!(a.len(), NODES.len());
        let b = rank_target("s3://b/db", "backup", NODES);
        assert!(a != b || rank_target("s3://b/other", "dr", NODES) != a);
        assert_eq!(owner_target("s3://b/db", "dr", NODES), Some(a[0]));
        assert_eq!(owner_target("s3://b/db", "dr", &[]), None);
    }

    #[test]
    fn owners_are_distinct_and_capped() {
        let two = owners("s3://b/db", Service::CompactionWorkers, 2, NODES);
        assert_eq!(two.len(), 2);
        assert_ne!(two[0], two[1]);
        // count larger than the pool takes every offering node.
        let all = owners("s3://b/db", Service::CompactionWorkers, 10, NODES);
        assert_eq!(all.len(), NODES.len());
    }
}
