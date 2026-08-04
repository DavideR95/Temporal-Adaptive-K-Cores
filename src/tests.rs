//! Differential tests: every coreness algorithm in this crate is checked against
//! an independent oracle rather than against another distributed algorithm.
//!
//! There are two oracles, layered deliberately:
//!
//! - **Peeling** ([`brute_force_coreness`]) — a plain sequential k-core
//!   decomposition of the aggregated adjacency. It shares no code with the
//!   message-passing algorithms, so it is what establishes that
//!   `run_full_coreness` really is ground truth.
//! - **`run_full_coreness`** — once validated against peeling, it is the oracle
//!   the adaptive methods are scored against, because that is what `main.rs`
//!   reports against.
//!
//! Randomness is a local SplitMix64 seeded per trial, so a failure is reproducible
//! from the seed printed in the assertion message; the crate has no `rand`
//! dependency and should not gain one for tests.

#![allow(dead_code)]

use crate::temporal_graph::TemporalGraph;
use crate::temporal_node::{AbsorbRule, Window};

// The same three aggregations `main.rs` selects between, as `fn` items so they can
// be handed to `TemporalGraph::new`.
fn union_f(w: Window) -> bool {
    w.any()
}
fn intersection_f(w: Window) -> bool {
    w.all()
}
fn half_f(w: Window) -> bool {
    w.count_ones() >= w.len() / 2
}

/// The reset rules every exactness test runs through. All three must be exact: the rule is
/// a cost dial, so a difference in the answer is a bug in one of them.
///
/// `Local` is not a third flood but the absence of one, so it exercises a different code
/// path in `run_exact_coreness` rather than a different branch of the same one — which is
/// precisely why it belongs in the same sweep.
const EXACT_RULES: [AbsorbRule; 3] = [AbsorbRule::Shell, AbsorbRule::CanRise, AbsorbRule::Local];

/// An aggregation predicate, as `TemporalGraph::new` takes it.
type Aggr = fn(Window) -> bool;

/// The aggregations under test, paired with the name used in failure messages.
const AGGREGATIONS: [(&str, Aggr); 3] = [
    ("union", union_f),
    ("intersection", intersection_f),
    ("half", half_f),
];

/// SplitMix64. Deterministic and seed-reportable, which is the whole point: a
/// randomized failure has to be replayable from the message it printed.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n`.
    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    /// True with probability `num/den`.
    fn chance(&mut self, num: u64, den: u64) -> bool {
        self.next_u64() % den < num
    }
}

/// Sequential k-core decomposition by repeated min-degree peeling.
///
/// Independent of everything else in the crate. Isolated vertices get coreness 0,
/// which is how the distributed algorithms' `usize::MAX` is normalised for
/// comparison — see [`coreness_of`].
fn brute_force_coreness(adj: &[Vec<usize>]) -> Vec<usize> {
    let n = adj.len();
    let mut deg: Vec<usize> = adj.iter().map(|a| a.len()).collect();
    let mut removed = vec![false; n];
    let mut core = vec![0usize; n];
    let mut k = 0;

    for _ in 0..n {
        // Pick the remaining vertex of least degree.
        let mut best: Option<usize> = None;
        for v in 0..n {
            if !removed[v] && (best.is_none() || deg[v] < deg[best.unwrap()]) {
                best = Some(v);
            }
        }
        let v = match best {
            Some(v) => v,
            None => break,
        };

        k = k.max(deg[v]);
        core[v] = k;
        removed[v] = true;
        for &u in &adj[v] {
            if !removed[u] {
                deg[u] -= 1;
            }
        }
    }

    core
}

/// The aggregated adjacency the graph currently presents, as a dense adjacency
/// list. This is the graph the coreness is *about* — raw snapshot edges are not,
/// because `aggr` over the memory window decides what counts as adjacent.
fn adjacency(graph: &TemporalGraph<usize>) -> Vec<Vec<usize>> {
    (0..graph.get_n())
        .map(|v| {
            if graph.get_node(v).id().is_some() {
                graph.get_node(v).get_neighbors()
            } else {
                vec![]
            }
        })
        .collect()
}

/// A node's coreness normalised for comparison with [`brute_force_coreness`]:
/// `usize::MAX` (unknown / isolated) becomes 0, and nodes that do not exist
/// become `None`.
fn coreness_of(graph: &TemporalGraph<usize>, v: usize) -> Option<usize> {
    let node = graph.get_node(v);
    node.id().map(|_| {
        if node.coreness() == usize::MAX {
            0
        } else {
            node.coreness()
        }
    })
}

fn coreness_vec(graph: &TemporalGraph<usize>) -> Vec<Option<usize>> {
    (0..graph.get_n()).map(|v| coreness_of(graph, v)).collect()
}

/// Which adaptive algorithm a stream is run through.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Method {
    /// `run_new_coreness` — the original heuristic. Known to diverge.
    Heuristic,
    /// `run_exact_coreness` — must agree with the baseline everywhere, under whichever
    /// absorb rule is named. Both are covered: a rule that is only exercised by the
    /// shipped default is a rule the sweep says nothing about.
    Exact(AbsorbRule),
}

/// Result of feeding one snapshot stream through the baseline, the peeling oracle,
/// and one adaptive method.
struct Trial {
    /// Per snapshot, per node: the baseline's coreness.
    baseline: Vec<Vec<Option<usize>>>,
    /// Per snapshot, per node: the peeling oracle's coreness.
    peeled: Vec<Vec<Option<usize>>>,
    /// Per snapshot, per node: the adaptive method's coreness.
    adaptive: Vec<Vec<Option<usize>>>,
}

impl Trial {
    /// Node ids where the adaptive method and the baseline disagree, per snapshot.
    fn adaptive_mismatches(&self) -> Vec<Vec<usize>> {
        self.baseline
            .iter()
            .zip(self.adaptive.iter())
            .map(|(b, a)| {
                (0..b.len().min(a.len()))
                    .filter(|&v| b[v].is_some() && b[v] != a[v])
                    .collect()
            })
            .collect()
    }

    /// Node ids where the baseline and the peeling oracle disagree, per snapshot.
    /// Any entry here means ground truth itself is broken.
    fn baseline_mismatches(&self) -> Vec<Vec<usize>> {
        self.baseline
            .iter()
            .zip(self.peeled.iter())
            .map(|(b, p)| {
                (0..b.len().min(p.len()))
                    .filter(|&v| b[v].is_some() && b[v] != p[v])
                    .collect()
            })
            .collect()
    }
}

/// Feeds one snapshot stream through two independent graph instances — one running
/// the baseline, one running `method` — exactly as `main.rs` does, and records
/// every node's coreness after each snapshot.
///
/// The peeling oracle is computed from the *baseline* graph's aggregated
/// adjacency; both instances see identical snapshots, so their topology agrees by
/// construction (`main.rs` asserts this at runtime).
fn run_stream(
    aggr: fn(Window) -> bool,
    memsize: usize,
    snapshots: &[Vec<(usize, usize)>],
    method: Method,
) -> Trial {
    let mut baseline_graph: TemporalGraph<usize> = TemporalGraph::new(aggr, memsize);
    let mut adaptive_graph: TemporalGraph<usize> = TemporalGraph::new(aggr, memsize);
    // Must match what `main.rs` does to the exact instance, or the sweep silently
    // verifies a configuration nobody runs. Pinning is the exact method's discipline and
    // carries state across snapshots, which is exactly what a long random stream is here
    // to attack.
    if let Method::Exact(rule) = method {
        adaptive_graph.enable_pinning();
        adaptive_graph.set_absorb_rule(rule);
    }

    let mut trial = Trial {
        baseline: vec![],
        peeled: vec![],
        adaptive: vec![],
    };

    for (i, snapshot) in snapshots.iter().enumerate() {
        // `main.rs` passes i + 1: node construction seeds `time` from it, and it
        // has to agree with the number of `advance_time` calls already made.
        baseline_graph.new_snapshot(snapshot, i + 1);
        adaptive_graph.new_snapshot(snapshot, i + 1);

        baseline_graph.run_full_coreness();
        match method {
            Method::Heuristic => {
                adaptive_graph.run_new_coreness();
            }
            Method::Exact(_) => {
                adaptive_graph.run_exact_coreness();
            }
        }

        let adj = adjacency(&baseline_graph);
        let peeled = brute_force_coreness(&adj);
        trial.peeled.push(
            (0..baseline_graph.get_n())
                .map(|v| baseline_graph.get_node(v).id().map(|_| peeled[v]))
                .collect(),
        );
        trial.baseline.push(coreness_vec(&baseline_graph));
        trial.adaptive.push(coreness_vec(&adaptive_graph));
    }

    trial
}

/// Random snapshot stream: each snapshot independently includes each possible edge
/// with probability `density_num / density_den`.
///
/// Independent snapshots rather than incremental edits, because that produces
/// arrivals and departures together and stresses the memory window — the mixed
/// case the design is least sure about.
fn random_stream(
    rng: &mut Rng,
    n: usize,
    snapshot_count: usize,
    density_num: u64,
    density_den: u64,
) -> Vec<Vec<(usize, usize)>> {
    let mut snapshots = vec![];
    for _ in 0..snapshot_count {
        let mut edges = vec![];
        for u in 0..n {
            for v in (u + 1)..n {
                if rng.chance(density_num, density_den) {
                    edges.push((u, v));
                }
            }
        }
        snapshots.push(edges);
    }
    snapshots
}

/// A stream that *evolves* instead of being redrawn: one persistent edge set, churned by a
/// few toggles per snapshot.
///
/// [`random_stream`] draws every edge independently every snapshot, and that turns out to
/// exclude the regime the real dataset lives in. Two consequences, both of which hide bugs:
/// under `intersection` with a memory window of 5 an edge almost never survives five
/// consecutive draws, so most nodes sit at degree 0 and the aggregation is barely exercised
/// at all; and no node ever stays saturated and silent for a stretch of snapshots, because
/// its whole neighborhood is replaced each time. as-733 is the opposite on both counts — a
/// largely stable graph absorbing about 254 arrivals per snapshot — and a belief that goes
/// stale over many snapshots can only happen there.
///
/// `churn` is the number of edge toggles per snapshot, so the same edge set persists with a
/// small delta, which is what makes arrivals and departures rare and independent events
/// rather than a full redraw.
fn evolving_stream(
    rng: &mut Rng,
    n: usize,
    snapshot_count: usize,
    density_num: u64,
    density_den: u64,
    churn: usize,
) -> Vec<Vec<(usize, usize)>> {
    let mut present: Vec<(usize, usize)> = vec![];
    for u in 0..n {
        for v in (u + 1)..n {
            if rng.chance(density_num, density_den) {
                present.push((u, v));
            }
        }
    }

    let mut snapshots = vec![];
    for _ in 0..snapshot_count {
        for _ in 0..churn {
            let a = rng.below(n);
            let b = rng.below(n);
            if a == b {
                continue;
            }
            let edge = (a.min(b), a.max(b));
            match present.iter().position(|&e| e == edge) {
                Some(pos) => {
                    present.remove(pos);
                }
                None => present.push(edge),
            }
        }
        snapshots.push(present.clone());
    }
    snapshots
}

// ---------------------------------------------------------------------------
// Oracle validation: the baseline must agree with sequential peeling.
// ---------------------------------------------------------------------------

#[test]
fn baseline_matches_peeling_on_random_streams() {
    let mut failures = vec![];

    for (aggr_name, aggr) in AGGREGATIONS {
        for memsize in 1..=5 {
            for seed in 0..40u64 {
                let mut rng = Rng::new(seed * 7919 + memsize as u64);
                let n = 4 + rng.below(9); // 4..12 nodes
                let snapshot_count = 2 + rng.below(6); // 2..7 snapshots
                let density_num = 1 + rng.below(6) as u64; // 1/8 .. 6/8
                let snapshots = random_stream(&mut rng, n, snapshot_count, density_num, 8);

                let trial = run_stream(aggr, memsize, &snapshots, Method::Heuristic);
                for (i, wrong) in trial.baseline_mismatches().iter().enumerate() {
                    if !wrong.is_empty() {
                        failures.push(format!(
                            "aggr={aggr_name} memsize={memsize} seed={seed} snapshot={i}: \
                             baseline disagrees with peeling at nodes {wrong:?}"
                        ));
                    }
                }
            }
        }
    }

    assert!(
        failures.is_empty(),
        "run_full_coreness is not ground truth:\n{}",
        failures.join("\n")
    );
}

// ---------------------------------------------------------------------------
// Named fixtures for the two failure shapes identified in the design.
// ---------------------------------------------------------------------------

/// K4 minus one edge, then the edge arrives.
///
/// Snapshot 1 is K4 without 3-4: every coreness is 2. Snapshot 2 completes K4:
/// every coreness is 3. Nodes 1 and 2 gain no edge and must still rise from 2 to
/// 3, which is the case a raise confined to the arrival endpoints cannot reach.
fn k4_minus_edge_stream() -> Vec<Vec<(usize, usize)>> {
    let base = vec![(1, 2), (1, 3), (1, 4), (2, 3), (2, 4)];
    let mut complete = base.clone();
    complete.push((3, 4));
    vec![base, complete]
}

/// A path that closes into a triangle.
///
/// Snapshot 1 is the path 1-2-3: every coreness is 1. Snapshot 2 adds 1-3: every
/// coreness is 2. Node 2 gains no edge.
fn fresh_triangle_stream() -> Vec<Vec<(usize, usize)>> {
    vec![vec![(1, 2), (2, 3)], vec![(1, 2), (2, 3), (1, 3)]]
}

/// A node that absorbs one shell's token and then resets on another's.
///
/// Node 5 sits next to node 4, whose degree already equals its coreness, so node 4
/// never has a reason to speak twice. Two arrivals land in one snapshot — `(4,2)` in
/// shell 1 and `(0,3)` in shell 2 — and node 5 is reached by both tokens: it absorbs
/// the first (its previous coreness is 2, not 1) and resets on the second. Anything
/// that lets the second token discard what the first one delivered leaves node 5
/// believing nothing about node 4 with nobody left to tell it, and it converges to 3
/// against a truth of 2.
///
/// Snapshot 1 corenesses are `[2, 2, 2, 2, 1, 2]`, snapshot 2's are `[3, 3, 3, 3, 2, 2]`.
/// The shape matters at memory 1 under `union`, where adjacency is exactly the
/// snapshot's edge list.
fn absorb_then_reset_stream() -> Vec<Vec<(usize, usize)>> {
    let base = vec![
        (0, 1),
        (0, 2),
        (1, 2),
        (1, 3),
        (2, 3),
        (5, 0),
        (5, 1),
        (5, 4),
    ];
    let mut grown = base.clone();
    grown.push((4, 2));
    grown.push((0, 3));
    vec![base, grown]
}

#[test]
fn absorb_then_reset_baseline_is_correct() {
    let snapshots = absorb_then_reset_stream();
    let trial = run_stream(union_f, 1, &snapshots, Method::Exact(AbsorbRule::CanRise));

    assert!(
        trial.baseline_mismatches().iter().all(|w| w.is_empty()),
        "baseline disagrees with peeling: {:?}",
        trial.baseline_mismatches()
    );
    assert_eq!(
        &trial.baseline[0][0..6],
        &[Some(2), Some(2), Some(2), Some(2), Some(1), Some(2)],
        "snapshot 1"
    );
    assert_eq!(
        &trial.baseline[1][0..6],
        &[Some(3), Some(3), Some(3), Some(3), Some(2), Some(2)],
        "snapshot 2"
    );
}

#[test]
fn k4_minus_edge_baseline_is_correct() {
    let snapshots = k4_minus_edge_stream();
    let trial = run_stream(union_f, 5, &snapshots, Method::Heuristic);

    assert!(
        trial.baseline_mismatches().iter().all(|w| w.is_empty()),
        "baseline disagrees with peeling: {:?}",
        trial.baseline_mismatches()
    );
    for v in 1..=4 {
        assert_eq!(trial.baseline[0][v], Some(2), "node {v} at snapshot 1");
        assert_eq!(trial.baseline[1][v], Some(3), "node {v} at snapshot 2");
    }
}

#[test]
fn k4_minus_edge_heuristic_diverges() {
    let snapshots = k4_minus_edge_stream();
    let trial = run_stream(union_f, 5, &snapshots, Method::Heuristic);

    let mismatches = trial.adaptive_mismatches();
    println!(
        "k4_minus_edge: baseline={:?} heuristic={:?} mismatches={:?}",
        &trial.baseline[1][1..=4],
        &trial.adaptive[1][1..=4],
        mismatches
    );
    assert!(
        !mismatches[1].is_empty(),
        "expected the heuristic to under-report on snapshot 2, but it agreed: {:?}",
        trial.adaptive[1]
    );
}

#[test]
fn fresh_triangle_baseline_is_correct() {
    let snapshots = fresh_triangle_stream();
    let trial = run_stream(union_f, 5, &snapshots, Method::Heuristic);

    assert!(
        trial.baseline_mismatches().iter().all(|w| w.is_empty()),
        "baseline disagrees with peeling: {:?}",
        trial.baseline_mismatches()
    );
    for v in 1..=3 {
        assert_eq!(trial.baseline[0][v], Some(1), "node {v} at snapshot 1");
        assert_eq!(trial.baseline[1][v], Some(2), "node {v} at snapshot 2");
    }
}

#[test]
fn fresh_triangle_heuristic_result_is_recorded() {
    let snapshots = fresh_triangle_stream();
    let trial = run_stream(union_f, 5, &snapshots, Method::Heuristic);

    println!(
        "fresh_triangle: baseline={:?} heuristic={:?} mismatches={:?}",
        &trial.baseline[1][1..=3],
        &trial.adaptive[1][1..=3],
        trial.adaptive_mismatches()
    );
}

// ---------------------------------------------------------------------------
// The exact method: zero mismatches, everywhere, no exceptions.
// ---------------------------------------------------------------------------

#[test]
fn exact_matches_baseline_on_fixtures() {
    for (name, snapshots) in [
        ("k4_minus_edge", k4_minus_edge_stream()),
        ("fresh_triangle", fresh_triangle_stream()),
        ("absorb_then_reset", absorb_then_reset_stream()),
    ] {
        for (aggr_name, aggr) in AGGREGATIONS {
            for memsize in 1..=5 {
                for rule in EXACT_RULES {
                    let trial = run_stream(aggr, memsize, &snapshots, Method::Exact(rule));
                    let mismatches = trial.adaptive_mismatches();
                    assert!(
                        mismatches.iter().all(|w| w.is_empty()),
                        "{name} aggr={aggr_name} memsize={memsize} rule={rule:?}: exact \
                         disagrees with baseline at {mismatches:?}\nbaseline={:?}\nexact={:?}",
                        trial.baseline,
                        trial.adaptive
                    );
                }
            }
        }
    }
}

#[test]
fn exact_matches_baseline_on_random_streams() {
    let mut failures = vec![];
    let mut node_snapshots = 0usize;

    for (aggr_name, aggr) in AGGREGATIONS {
        for memsize in 1..=5 {
            for seed in 0..60u64 {
                let mut rng = Rng::new(seed * 15_485_863 + memsize as u64);
                let n = 4 + rng.below(11); // 4..14 nodes
                let snapshot_count = 2 + rng.below(7); // 2..8 snapshots
                let density_num = 1 + rng.below(6) as u64;
                let snapshots = random_stream(&mut rng, n, snapshot_count, density_num, 8);

                for rule in EXACT_RULES {
                    let trial = run_stream(aggr, memsize, &snapshots, Method::Exact(rule));
                    node_snapshots += trial
                        .baseline
                        .iter()
                        .map(|s| s.iter().filter(|c| c.is_some()).count())
                        .sum::<usize>();

                    for (i, wrong) in trial.adaptive_mismatches().iter().enumerate() {
                        if !wrong.is_empty() {
                            failures.push(format!(
                                "aggr={aggr_name} memsize={memsize} seed={seed} rule={rule:?} \
                                 snapshot={i}: nodes {wrong:?} wrong; baseline={:?} exact={:?}",
                                trial.baseline[i], trial.adaptive[i]
                            ));
                        }
                    }
                }
            }
        }
    }

    println!("exact: checked {node_snapshots} node-snapshots");
    assert!(
        failures.is_empty(),
        "the exact method is not exact ({} failing snapshots):\n{}",
        failures.len(),
        failures
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Exactness on *evolving* streams: a persistent graph with a small delta per snapshot,
/// over stretches long enough for a stale belief to matter.
///
/// The two sweeps above redraw every edge every snapshot, which is the one thing a real
/// temporal graph never does — see [`evolving_stream`] for what that excludes. Nothing here
/// is known to have caught a bug the others missed; it is coverage for a regime they cannot
/// reach, added when a 2.55% error on as-733 made that gap look like the explanation. (It
/// was not: the run had been made against a stale binary. The gap is real regardless.)
#[test]
fn exact_matches_baseline_on_evolving_streams() {
    let mut failures = vec![];
    let mut node_snapshots = 0usize;

    for (aggr_name, aggr) in AGGREGATIONS {
        for memsize in 1..=6 {
            for seed in 0..40u64 {
                let mut rng = Rng::new(seed * 7_919_921 + memsize as u64 * 31);
                let n = 6 + rng.below(19); // 6..24 nodes
                let snapshot_count = 12 + rng.below(19); // 12..30 snapshots
                let density_num = 1 + rng.below(5) as u64; // 1/8 .. 5/8
                let churn = 1 + rng.below(6); // 1..6 edge toggles per snapshot
                let snapshots = evolving_stream(&mut rng, n, snapshot_count, density_num, 8, churn);

                for rule in EXACT_RULES {
                    let trial = run_stream(aggr, memsize, &snapshots, Method::Exact(rule));
                    node_snapshots += trial
                        .baseline
                        .iter()
                        .map(|s| s.iter().filter(|c| c.is_some()).count())
                        .sum::<usize>();

                    for (i, wrong) in trial.adaptive_mismatches().iter().enumerate() {
                        if !wrong.is_empty() {
                            failures.push(format!(
                                "aggr={aggr_name} memsize={memsize} seed={seed} n={n} \
                                 density={density_num}/8 churn={churn} rule={rule:?} \
                                 snapshot={i}: nodes {wrong:?} wrong; baseline={:?} exact={:?}",
                                trial.baseline[i], trial.adaptive[i]
                            ));
                        }
                    }
                }
            }
        }
    }

    println!("evolving: checked {node_snapshots} node-snapshots");
    assert!(
        failures.is_empty(),
        "the exact method is not exact ({} failing snapshots):\n{}",
        failures.len(),
        failures
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// The deep sweep: wider, denser and longer streams than the always-on test, and
/// slow enough to keep out of the default run. Invoke with
/// `cargo test --release -- --ignored --nocapture`.
///
/// Worth running after any change to the reset region or the absorb test, since
/// those are the parts whose correctness rests on this rather than on a proof.
#[test]
#[ignore]
fn exact_matches_baseline_deep_sweep() {
    let mut failures = vec![];
    let mut node_snapshots = 0usize;
    let mut streams = 0usize;

    for (aggr_name, aggr) in AGGREGATIONS {
        for memsize in 1..=6 {
            for seed in 0..400u64 {
                let mut rng = Rng::new(seed * 2_654_435_761 + memsize as u64 * 97);
                let n = 3 + rng.below(28); // 3..30 nodes
                let snapshot_count = 2 + rng.below(11); // 2..12 snapshots
                let density_num = 1 + rng.below(8) as u64; // 1/8 .. 8/8
                let snapshots = random_stream(&mut rng, n, snapshot_count, density_num, 8);

                for rule in EXACT_RULES {
                    let trial = run_stream(aggr, memsize, &snapshots, Method::Exact(rule));
                    streams += 1;
                    node_snapshots += trial
                        .baseline
                        .iter()
                        .map(|s| s.iter().filter(|c| c.is_some()).count())
                        .sum::<usize>();

                    for (i, wrong) in trial.adaptive_mismatches().iter().enumerate() {
                        if !wrong.is_empty() {
                            failures.push(format!(
                                "aggr={aggr_name} memsize={memsize} seed={seed} n={n} \
                                 density={density_num}/8 rule={rule:?} snapshot={i}: nodes \
                                 {wrong:?} wrong; baseline={:?} exact={:?}",
                                trial.baseline[i], trial.adaptive[i]
                            ));
                        }
                    }
                }
            }
        }
    }

    println!("deep sweep: {streams} streams, {node_snapshots} node-snapshots checked");
    assert!(
        failures.is_empty(),
        "the exact method is not exact ({} failing snapshots):\n{}",
        failures.len(),
        failures
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

// ---------------------------------------------------------------------------
// Oracle sensitivity: the harness must actually detect divergence.
// ---------------------------------------------------------------------------

/// The heuristic is known to be inexact, so a harness that reports zero mismatches
/// across a broad random sweep is measuring nothing. This pins the harness's
/// sensitivity before the exact method is written against it.
#[test]
fn harness_detects_heuristic_divergence() {
    let mut total_mismatches = 0usize;
    let mut total_nodes = 0usize;
    let mut streams_with_divergence = 0usize;
    let mut streams = 0usize;

    for (_, aggr) in AGGREGATIONS {
        for memsize in [1usize, 3, 5] {
            for seed in 0..40u64 {
                let mut rng = Rng::new(seed * 104_729 + memsize as u64);
                let n = 5 + rng.below(8);
                let snapshot_count = 3 + rng.below(5);
                let density_num = 2 + rng.below(5) as u64;
                let snapshots = random_stream(&mut rng, n, snapshot_count, density_num, 8);

                let trial = run_stream(aggr, memsize, &snapshots, Method::Heuristic);
                let wrong: usize = trial.adaptive_mismatches().iter().map(|w| w.len()).sum();
                let nodes: usize = trial
                    .baseline
                    .iter()
                    .map(|s| s.iter().filter(|c| c.is_some()).count())
                    .sum();

                streams += 1;
                total_nodes += nodes;
                total_mismatches += wrong;
                if wrong > 0 {
                    streams_with_divergence += 1;
                }
            }
        }
    }

    println!(
        "heuristic: {total_mismatches}/{total_nodes} node-snapshots wrong \
         ({:.2}%), {streams_with_divergence}/{streams} streams affected",
        total_mismatches as f64 / total_nodes as f64 * 100.0
    );
    assert!(
        total_mismatches > 0,
        "the harness found no divergence at all in the heuristic, so it cannot be \
         trusted to validate the exact method"
    );
}

/// The packed presence window against the semantics it replaced.
///
/// The interesting cases are not the ordinary ones — the randomised sweeps above cover
/// those far better — but the two places where the packed representation could silently
/// disagree with the unbounded bit history, both of which were reasoned about rather than
/// measured when it was written.
#[test]
fn window_matches_the_unbounded_history_it_replaced() {
    // A window is `min(memory_size, snapshots_elapsed)` long, and that length comes from
    // global time, never from how long ago a neighbour first appeared. Deriving it from a
    // neighbour's age would make `intersection` call every brand-new neighbour adjacent
    // and would change `half`'s divisor.
    //
    // Presence pattern `bits`, bit 0 = now; `len` = window length.
    let cases: [(u64, u32, bool, bool, u32); 7] = [
        // bits, len, intersection, union, count_ones
        (0b00001, 5, false, true, 1),  // present only now
        (0b11111, 5, true, true, 5),   // present throughout
        (0b00000, 5, false, false, 0), // aged out
        (0b10101, 5, false, true, 3),  // alternating
        (0b00001, 1, true, true, 1),   // one-snapshot window, present
        (0b00000, 1, false, false, 0), // one-snapshot window, absent
        (0b00011, 2, true, true, 2),   // short window early in a run
    ];
    for (bits, len, want_all, want_any, want_ones) in cases {
        let w = Window::for_test(bits, len);
        assert_eq!(w.all(), want_all, "intersection on {bits:#b}/{len}");
        assert_eq!(w.any(), want_any, "union on {bits:#b}/{len}");
        assert_eq!(w.count_ones(), want_ones, "count on {bits:#b}/{len}");
        assert_eq!(w.len(), len);
    }

    // Bits above the window must not leak into any aggregation: they are older than the
    // window and can never re-enter it, so they have to read as absent.
    let leaked = Window::for_test(0b111_00000, 5);
    assert!(!leaked.any(), "bits above the window leaked into union");
    assert_eq!(leaked.count_ones(), 0, "bits above the window leaked into half");

    // Eviction drops an entry whose window is empty, on the argument that an empty window
    // is indistinguishable from a neighbour never seen. That holds only where an empty
    // window is non-adjacent — and it is not, for `half` on a window of one, where the
    // test is `0 >= 0`. This is why eviction is guarded rather than unconditional.
    assert!(
        half_f(Window::for_test(0, 1)),
        "half on an empty one-snapshot window must stay true, or the eviction guard in \
         recompute_neighbors is guarding against nothing"
    );
    assert!(!half_f(Window::for_test(0, 2)));
    assert!(!union_f(Window::for_test(0, 5)));
    assert!(!intersection_f(Window::for_test(0, 5)));
}
