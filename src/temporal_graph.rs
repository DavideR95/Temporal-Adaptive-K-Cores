//! The graph as a whole: it holds the nodes, feeds them snapshots, and drives the
//! two coreness algorithms that this experiment compares.
//!
//! Nodes are stored in a dense `Vec` indexed by node id, so a graph whose largest
//! id is `n` allocates `n + 1` slots; the unused ones stay id-less and are skipped
//! everywhere. A `TemporalGraph` runs exactly one of the two algorithms — the
//! driver keeps two instances side by side and compares them.

use crate::message_manager::{Message, MessageManager};
use crate::temporal_node::{MAX_MEMORY_SIZE, TemporalNode, Window};
use std::fmt;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::atomic::AtomicBool;

/// Set by the SIGALRM/SIGINT handler to make every loop in the simulation unwind
/// early. Polled rather than checked once, because a single snapshot can take
/// arbitrarily long. When it is set, the driver exits without writing results.
pub static INTERRUPTED: AtomicBool = AtomicBool::new(false);

#[derive(Debug)]
pub struct TemporalGraph<T>
where
    T: Copy
        + Into<usize>
        + Hash
        + Eq
        + Default
        + std::cmp::Ord
        + Debug
        + From<usize>
        + std::fmt::Display,
{
    nodes: Vec<TemporalNode<T>>,
    /// Decides which neighbors count as adjacent over the memory window; shared by
    /// every node in this graph.
    aggr: fn(Window) -> bool,
    msg_mgr: MessageManager,
    memsize: usize,
    /// Diagnostics for the exact method, accumulated over the whole run: messages spent
    /// on the announcement round and on the descent. Nothing reads them back; they exist
    /// to say *where* the message count goes.
    exact_cost: (usize, usize),
}

impl<T> TemporalGraph<T>
where
    T: Copy
        + Into<usize>
        + Hash
        + Eq
        + Default
        + std::cmp::Ord
        + Debug
        + From<usize>
        + std::fmt::Display,
{
    /// Creates an empty TemporalGraph.
    pub fn new(func: fn(Window) -> bool, msize: usize) -> Self {
        assert!(
            msize > 0 && msize <= MAX_MEMORY_SIZE,
            "memory_size must be between 1 and {MAX_MEMORY_SIZE}, got {msize}: presence bits \
             are packed one per snapshot into a u64"
        );
        TemporalGraph {
            nodes: Vec::new(),
            aggr: func,
            memsize: msize,
            msg_mgr: MessageManager::new(),
            exact_cost: (0, 0),
        }
    }

    /// Where the exact method's messages went, run-wide: `(announcement round, descent)`.
    /// Diagnostic only.
    pub fn exact_cost(&self) -> (usize, usize) {
        self.exact_cost
    }

    /// Advances the graph by one snapshot, given that snapshot's edge list.
    ///
    /// Runs the three-phase node update in the order the nodes require: every node
    /// opens a new time slot, then the edges of this snapshot are recorded (growing
    /// the node vector as new ids appear), then every node closes the snapshot and
    /// works out which neighbors it has lost.
    ///
    /// Afterwards each node knows its own new neighborhood, but nothing about its
    /// neighbors' coreness — that is what the algorithms below are for.
    pub fn new_snapshot(&mut self, adjlist: &Vec<(T, T)>, timestamp: usize) {
        for node in &mut self.nodes {
            node.advance_time();
        }
        for &(u, v) in adjlist {
            assert_ne!(u, v);
            let u_index: usize = u.into();
            let v_index: usize = v.into();

            // Ensure the nodes exist in the graph
            if u_index >= self.nodes.len() {
                self.nodes.resize_with(u_index + 1, || {
                    TemporalNode::new(self.aggr, timestamp, self.memsize)
                });
            }
            if v_index >= self.nodes.len() {
                self.nodes.resize_with(v_index + 1, || {
                    TemporalNode::new(self.aggr, timestamp, self.memsize)
                });
            }

            self.nodes[u_index].set_id(u);
            self.nodes[v_index].set_id(v);

            // Add the edge to both nodes
            self.nodes[u_index].add_neighbor_latest_timestamp(v);
            self.nodes[v_index].add_neighbor_latest_timestamp(u);

            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
        }
        for node in &mut self.nodes {
            node.finalize_update();
        }
    }

    pub fn get_node(&self, id: usize) -> &TemporalNode<T> {
        &self.nodes[id]
    }

    /// Size of the node vector, including slots that hold no real node.
    pub fn get_n(&self) -> usize {
        self.nodes.len()
    }

    /// Number of nodes that actually take part in this snapshot: they exist and
    /// have at least one current neighbor. This is the denominator the driver uses
    /// for per-snapshot error rates.
    pub fn get_actual_number_of_nodes(&self) -> usize {
        let mut count = 0;
        for node in &self.nodes {
            if node.id().is_some() && node.degree() > 0 {
                count += 1;
            }
        }

        count
    }

    /// Baseline (Montresor-style) coreness for the current snapshot, computed from
    /// scratch. Serves as the ground truth the adaptive method is scored against.
    ///
    /// Every node forgets what it knew, restarts from its degree as an upper bound,
    /// and then repeatedly broadcasts its coreness to all neighbors until nobody's
    /// value moves. Because values only ever descend, this converges on the true
    /// coreness — at the cost of involving the whole graph every snapshot, however
    /// little of it actually changed.
    ///
    /// Returns `(iterations, nodes that sent at least one message)`.
    pub fn run_full_coreness(&mut self) -> (usize, usize) {
        for node in &mut self.nodes {
            node.set_coreness(usize::MAX);
            node.clear_estimate();

            if node.degree() > 0 {
                node.set_coreness(node.degree());
                node.set_changed(true);
            } else {
                node.set_changed(false);
            }
        }

        let iterations = self.descend();

        let mut activated_nodes = 0;
        self.nodes.iter_mut().for_each(|v| {
            if v.activated() {
                activated_nodes += 1;
                v.deactivate();
            }
        });

        (iterations, activated_nodes)
    }

    /// The monotone descent: every node that has something to announce broadcasts
    /// its coreness, recipients accept it only if it lowers theirs, and this repeats
    /// until nobody moves.
    ///
    /// This is the only part of the whole simulation with a correctness proof, and
    /// it rests entirely on a precondition it does not check: **every node's
    /// coreness must already be at or above its true value.** Given that, the
    /// h-index operator is monotone, values only descend, and the iteration lands on
    /// the operator's greatest fixed point, which is the true coreness. Started from
    /// anywhere else it will still converge, just not necessarily to the right
    /// answer.
    ///
    /// Shared by [`Self::run_full_coreness`], which meets the precondition by
    /// resetting everything to its degree, and by [`Self::run_local_reset`], which
    /// meets it by resetting every node that could have risen.
    ///
    /// Returns the number of iterations it took.
    fn descend(&mut self) -> usize {
        let mut iterations = 0;
        let mut go_on = true;

        // The interrupt check belongs in the loop *condition*, not only in the bodies
        // below. Every inner loop here breaks on `INTERRUPTED` without finishing its work,
        // so the nodes that were going to be drained keep their `changed` flags, `go_on`
        // is recomputed as `true`, and the outer loop spins forever making no progress —
        // an interrupted descent never returns. That is not hypothetical: it hung a sweep
        // run for seven hours after its alarm fired, burning CPU on a loop that could
        // never terminate, and the alarm is the only thing bounding a run's cost.
        while go_on && !INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            iterations += 1;
            for node in &mut self.nodes {
                if node.has_changed_backup()
                    && let Some(cness) = node.send_coreness_backup()
                {
                    self.msg_mgr.take_broadcast_message(Some(Message::new(
                        node.id_index().unwrap(),
                        cness,
                    )));
                }
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
            }

            while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let neighbors = self.nodes[msg.from()].get_neighbors();
                for &neigh in &neighbors {
                    assert_ne!(msg.from(), neigh.into());
                    if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                        break;
                    }
                    self.nodes[neigh.into()]
                        .receive_coreness_update_backup(msg.from().into(), msg.content() as usize);
                }
            }

            go_on = self.nodes.iter().any(|n| n.has_changed_backup());
        }

        iterations
    }

    /// Broadcasts one announcement per node that reset itself locally, and installs it at
    /// the receivers unconditionally.
    ///
    /// The install-don't-merge semantics are the whole reason this is a separate round
    /// rather than the descent's first iteration: a node that has just restored its ceiling
    /// to its degree is announcing a number that is usually *higher* than what its
    /// neighbors hold, and [`TemporalNode::receive_coreness_update_backup`] is monotone, so
    /// it would refuse the write and leave a floor the descent could never lift.
    ///
    /// This costs precisely one broadcast per announcing node. The sender's
    /// `changed` flag is cleared as it speaks, so the descent that follows does not make it
    /// repeat itself — this broadcast *is* its announcement. A sender lowered by somebody
    /// else's announcement gets the flag back and speaks again in the descent, which is
    /// correct.
    ///
    /// Returns how many nodes announced.
    fn announce_local_resets(&mut self) -> usize {
        let mut announced = 0;
        for i in 0..self.nodes.len() {
            if !self.nodes[i].owes_local_announcement() {
                continue;
            }
            // A node with no ceiling to state is isolated (see `TemporalNode::degree`), so it
            // has no neighbours to tell and nothing would be installed anywhere.
            let ceiling = match self.nodes[i].coreness() {
                usize::MAX => continue,
                c => c,
            };
            self.msg_mgr
                .take_broadcast_message(Some(Message::new(i, ceiling as i32)));
            self.nodes[i].set_changed(false);
            announced += 1;
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                return announced;
            }
        }

        while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                return announced;
            }
            let sender = msg.from();
            let ceiling = msg.content() as usize;
            let neighbors = self.nodes[sender].get_neighbors();
            for &neigh in &neighbors {
                // Install only. Acting on a value while the rest of the round is still in
                // flight is the one thing that must not happen here — see
                // [`TemporalNode::install_announced_ceiling`] for the counterexample.
                self.nodes[neigh.into()].install_announced_ceiling(sender.into(), ceiling);
            }
        }

        announced
    }

    /// Exact coreness for the current snapshot with no flood at all: every can-rise node
    /// resets itself, announces once, and the descent does the rest.
    ///
    /// Five unconditional passes over the nodes: bootstrap, reset, announce, recompute,
    /// descend. See [`TemporalNode::apply_local_reset`] for why the set of nodes that need
    /// restoring needs no discovering, and `docs/theorems.md` Theorem 5.2 for why the answer
    /// is exact.
    ///
    /// The ordering of the middle two passes is the one thing here that is not obvious: a
    /// node may only lower itself *after* every riser has spoken. Before the announcements, a
    /// node's stored value for a co-resetting neighbor is that neighbor's previous coreness,
    /// which is below where it is heading; recomputing against it would sink the node below
    /// its own truth, and a node's own fall is the one thing no message can tell it, so this
    /// pass cannot simply be dropped either.
    ///
    /// Returns `(descent iterations, nodes that sent at least one message, nodes reset)`.
    pub fn run_local_reset(&mut self) -> (usize, usize, usize) {
        // Bootstrap and isolation: a node with no previous answer has only its degree to
        // fall back on, and an isolated node has no coreness at all.
        for node in &mut self.nodes {
            node.begin_snapshot_region();
            if node.id().is_none() {
                continue;
            }
            if node.degree() == 0 {
                node.set_coreness(usize::MAX);
                node.set_changed(false);
                continue;
            }
            if node.coreness() == usize::MAX {
                node.set_coreness(node.degree());
                node.set_changed(true);
            }
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }

        let mut region_size = 0;
        for node in &mut self.nodes {
            if node.apply_local_reset() {
                region_size += 1;
            }
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }
        let before_announce = self.msg_mgr.total_messages();
        self.announce_local_resets();
        self.exact_cost.0 += self.msg_mgr.total_messages() - before_announce;

        // One recompute per node, and **every** node, not just the ones left outside the
        // region. This single pass does two jobs that look unrelated and are the same job:
        //
        // - For a node that did not reset, it is the ordinary descent-after-departure. By
        //   rule R7 a node's own fall is the one thing no message can tell it, because its
        //   neighbors may all be perfectly stable and have nothing to send.
        // - For a node that *did* reset, it is where the deferred h-index finally gets taken.
        //   The node is sitting on its own degree and its map has just been filled by the
        //   announcement round; without this it would have no reason to speak, the descent
        //   would find nothing changed, and the whole graph would stay parked at its degrees.
        //   That is the second half of the counterexample in `install_announced_ceiling`.
        //
        // Safe only *here*, after the whole round has landed: every entry is now at or above
        // its owner's true coreness — announced degrees for the nodes that reset, last
        // snapshot's answer for the saturated nodes that did not, and this node's own degree
        // substituted for anything still unknown — and an h-index over upper bounds is an
        // upper bound. Run before the announcements it would read a co-resetting neighbor's
        // stale value and sink below the truth.
        for node in &mut self.nodes {
            node.lower_after_departure();
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }

        let before_descent = self.msg_mgr.total_messages();
        let iterations = self.descend();
        self.exact_cost.1 += self.msg_mgr.total_messages() - before_descent;

        let mut activated_nodes = 0;
        self.nodes.iter_mut().for_each(|v| {
            if v.activated() {
                activated_nodes += 1;
                v.deactivate();
            }
            v.commit_previous_coreness();
        });

        (iterations, activated_nodes, region_size)
    }

    pub fn get_message_manager(&self) -> &MessageManager {
        &self.msg_mgr
    }
}

impl<T> fmt::Display for TemporalGraph<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + Ord + Debug + From<usize> + std::fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "TemporalGraph with {} nodes:", self.nodes.len())?;
        for node in &self.nodes {
            if node.id().is_some() {
                write!(
                    f,
                    "[Nodo: {} corenes: {} [",
                    node.id().unwrap().into(),
                    node.coreness()
                )?;
                let neighs = node.get_neighbors();
                write!(f, "i veri neighs ({}): {:?}", neighs.len(), neighs)?;
                writeln!(f, "]")?;
            }
        }

        Ok(())
    }
}
