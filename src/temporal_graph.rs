//! The graph as a whole: it holds the nodes, feeds them snapshots, and drives the
//! two coreness algorithms that this experiment compares.
//!
//! Nodes are stored in a dense `Vec` indexed by node id, so a graph whose largest
//! id is `n` allocates `n + 1` slots; the unused ones stay id-less and are skipped
//! everywhere. A `TemporalGraph` runs exactly one of the two algorithms — the
//! driver keeps two instances side by side and compares them.

#![allow(dead_code)]

use crate::message_manager::{Message, MessageManager};
use crate::temporal_node::{AbsorbRule, TemporalNode, Window, MAX_MEMORY_SIZE};
use std::fmt;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::atomic::AtomicBool;

/// Set by the SIGALRM/SIGINT handler to make every loop in the simulation unwind
/// early. Polled rather than checked once, because a single snapshot can take
/// arbitrarily long. When it is set, the driver exits without writing results.
pub static INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Payload of a reset token that every node acts on instead of absorbing. Used when
/// no shell can be inferred, which happens when an endpoint of a new edge has no
/// previous coreness at all.
const UNIVERSAL_RESET: i32 = i32::MIN;

/// Encodes a shell number as a reset-token payload.
///
/// Negative, so a token is never confused with the coreness announcements that share
/// the broadcast queue, and offset by one so that shell 0 does not collide with a
/// coreness of 0. Shells that cannot be represented — `usize::MAX`, meaning "no
/// previous coreness", and anything that would overflow — become universal tokens,
/// which is the conservative direction: a token nobody absorbs resets more of the
/// graph than necessary but never less.
fn encode_reset_token(k: usize) -> i32 {
    if k >= (i32::MAX as usize) - 1 {
        UNIVERSAL_RESET
    } else {
        -(k as i32) - 1
    }
}

/// Inverse of [`encode_reset_token`]. `None` is the universal token.
fn decode_reset_token(content: i32) -> Option<usize> {
    if content == UNIVERSAL_RESET {
        None
    } else {
        Some((-content - 1) as usize)
    }
}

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
    /// on reset tokens, on the growth rounds' descents, and on the tightening pass.
    /// Nothing reads them back; they exist to say *where* the message count goes.
    exact_cost: (usize, usize, usize),
    /// Where the reset region comes from, accumulated over the whole run:
    /// `(region after the first flood, growth triggers fired, seeds pushed, region
    /// nodes that provably cannot rise)`.
    ///
    /// The last one counts nodes whose degree already equals their previous coreness:
    /// a coreness can never exceed a degree, so those nodes are being reset for
    /// nothing. The first two separate the flood's contribution to the region from the
    /// growth loop's, which is the split that decides where the cost work goes.
    exact_region: (usize, usize, usize, usize),
    /// Whether this graph runs the exact method's pinning discipline. Off by default, so
    /// the baseline's and the heuristic's instances behave exactly as before; the driver
    /// turns it on for the exact instance only.
    ///
    /// A per-instance flag rather than a compile-time constant because it has to be
    /// possible to run the same binary with and without it and diff the two, and rather
    /// than a parameter threaded through `descend` because the baseline and the exact
    /// method's tightening pass share that call and cannot be told apart by their
    /// arguments.
    pinning: bool,
    /// Boundary announcements the pinning discipline made unnecessary, run-wide.
    /// Diagnostic only.
    pins_saved: usize,
    /// Where the reset flood stops. Defaults to the shell rule, which is what every number
    /// recorded before this existed was measured with.
    absorb_rule: AbsorbRule,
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
            exact_cost: (0, 0, 0),
            exact_region: (0, 0, 0, 0),
            pinning: false,
            pins_saved: 0,
            absorb_rule: AbsorbRule::Shell,
        }
    }

    /// Chooses where the reset flood stops, or that there is no flood at all. Sound at
    /// every setting — see [`AbsorbRule`] — so this only moves the message count, never
    /// the answer.
    ///
    /// Forces pinning off under [`AbsorbRule::Local`], and must therefore be called
    /// *after* [`Self::enable_pinning`]. Pinning exists to spare the region's boundary a
    /// second announcement; under `Local` the boundary never speaks in the first place,
    /// so a pin can only cost the bookkeeping and could never be redeemed —
    /// `restore_pins` is reached from the tightening pass, which does not run.
    pub fn set_absorb_rule(&mut self, rule: AbsorbRule) {
        self.absorb_rule = rule;
        if rule == AbsorbRule::Local {
            self.pinning = false;
        }
    }

    /// The shell a reset token should carry given the current absorb rule.
    ///
    /// Under [`AbsorbRule::CanRise`] no shell is consulted, so every token is universal.
    /// That is not merely tidy: `queue_reset_token` de-duplicates by shell, so collapsing
    /// every shell to one value means a node that is the endpoint of arrivals in several
    /// different shells owes **one** token instead of one per shell — which the diary
    /// records as a real cost on as-733.
    fn token_shell(&self, shell: usize) -> usize {
        match self.absorb_rule {
            AbsorbRule::CanRise | AbsorbRule::Local => usize::MAX,
            AbsorbRule::Shell => shell,
        }
    }

    /// Turns on the pinning discipline for this graph. The driver calls it on the exact
    /// instance only; leaving it off is what keeps the baseline's and the heuristic's
    /// message counts identical to before pinning existed.
    pub fn enable_pinning(&mut self) {
        self.pinning = true;
    }

    /// Boundary announcements pinning made unnecessary, run-wide. Diagnostic only.
    pub fn pins_saved(&self) -> usize {
        self.pins_saved
    }

    /// Where the exact method's messages went, run-wide: `(tokens, growth descents,
    /// tightening pass)`. Diagnostic only.
    pub fn exact_cost(&self) -> (usize, usize, usize) {
        self.exact_cost
    }

    /// Where the reset region came from, run-wide: `(region after the first flood,
    /// growth triggers fired, seeds pushed, region nodes that cannot rise)`.
    /// Diagnostic only.
    pub fn exact_region(&self) -> (usize, usize, usize, usize) {
        self.exact_region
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

    /// Groups node ids by their exact coreness value, i.e. into k-shells rather
    /// than cumulative k-cores: index `k` holds the nodes whose coreness is
    /// exactly `k`. Trailing empty shells are trimmed.
    ///
    /// Nodes with unknown coreness (`usize::MAX`) fall outside the index range and
    /// are silently omitted.
    pub fn k_core_from_coreness(&self) -> Vec<Vec<T>> {
        let mut k_cores = vec![Vec::new(); self.nodes.len()];

        for node in &self.nodes {
            if let Some(id) = node.id() {
                let coreness = node.coreness();
                if coreness < k_cores.len() {
                    k_cores[coreness].push(id);
                }
            }
        }

        for k_core in &mut k_cores {
            k_core.sort();
        }

        while let Some(last) = k_cores.last() {
            if last.is_empty() {
                k_cores.pop();
            } else {
                break;
            }
        }

        k_cores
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

    /// Returns a slice of all nodes.
    pub fn nodes(&self) -> &[TemporalNode<T>] {
        &self.nodes
    }

    /// Like [`Self::k_core_from_coreness`], but sized to the largest *known*
    /// coreness and folding unknown coreness into bucket 0 instead of dropping it.
    pub fn get_coreness_array(&self) -> Vec<Vec<T>> {
        let mut ans: Vec<Vec<T>> = vec![];

        let max_coreness = self
            .nodes
            .iter()
            .map(|node| {
                if node.coreness() < usize::MAX {
                    node.coreness()
                } else {
                    0
                }
            })
            .max()
            .unwrap_or(0);

        ans.resize(max_coreness + 1, Vec::new());

        for node in &self.nodes {
            if let Some(id) = node.id() {
                let k = if node.coreness() < usize::MAX {
                    node.coreness()
                } else {
                    0
                };
                ans[k].push(id);
            }
        }

        while let Some(last) = ans.last() {
            if last.is_empty() {
                ans.pop();
            } else {
                break;
            }
        }

        for core in &mut ans {
            core.sort();
        }

        ans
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
    /// resetting everything to its degree, and by [`Self::run_exact_coreness`],
    /// which meets it by resetting the part of the graph that grew.
    ///
    /// Returns the number of iterations it took.
    fn descend(&mut self) -> usize {
        self.descend_inner(false)
    }

    /// [`Self::descend`], optionally guarding the reset region against its own
    /// boundary.
    ///
    /// With `guard_boundary` set, a node outside the region announces its degree
    /// rather than its coreness — see [`TemporalNode::send_degree_backup`] for why
    /// its coreness cannot be trusted yet. This is the form the exact method's growth
    /// rounds use; the correctness argument above applies to the plain form, which is
    /// what both the baseline and the exact method's final pass call.
    fn descend_inner(&mut self, guard_boundary: bool) -> usize {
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
            let pinning = self.pinning;
            for node in &mut self.nodes {
                if node.has_changed_backup() {
                    let stood_in_a_degree = guard_boundary && !node.is_in_region();
                    let payload = if stood_in_a_degree {
                        node.send_degree_backup()
                    } else {
                        node.send_coreness_backup()
                    };
                    if let Some(cness) = payload {
                        // Only a node announcing its real ceiling can claim saturation. On
                        // the guarded path a degree stood in for the value, so the number
                        // going out is not this node's ceiling, and vouching for it would
                        // pin a value nobody holds.
                        let saturated = pinning && !stood_in_a_degree && node.is_saturated();
                        self.msg_mgr.take_broadcast_message(Some(
                            Message::new(node.id_index().unwrap(), None, cness)
                                .mark_saturated(saturated),
                        ));
                    }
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
                    // After the receive, not before: the monotone write may have refused
                    // the announced value, and a pin must only ever vouch for a value the
                    // sender actually stated.
                    if pinning {
                        self.nodes[neigh.into()].note_saturation(
                            msg.from().into(),
                            msg.content() as usize,
                            msg.saturated(),
                        );
                    }
                }
            }

            go_on = self.nodes.iter().any(|n| n.has_changed_backup());
        }

        iterations
    }

    /// Adaptive coreness for the current snapshot, reusing the previous one.
    ///
    /// Nodes keep the coreness they converged on last snapshot and only react to
    /// what actually changed: a node initializes itself only if it has no value
    /// yet, and lowers its coreness up front only if its neighborhood shrank. The
    /// message loop then mixes broadcasts with targeted degree exchanges and
    /// coreness replies, so that in a quiet snapshot most of the graph stays
    /// silent.
    ///
    /// The trade-off is that convergence is no longer monotone from above, so the
    /// result can differ from [`Self::run_full_coreness`] — measuring that error is
    /// the point of the experiment.
    ///
    /// Returns `(iterations, nodes that sent at least one message, number of nodes
    /// still pending at the end of each iteration)`.
    pub fn run_new_coreness(&mut self) -> (usize, usize, Vec<usize>) {
        for node in &mut self.nodes {
            // These two checks are intentionally sequential, not an if/else chain:
            // a node that has just been initialized above must still be tested for
            // having become isolated.
            if node.coreness() == usize::MAX {
                let deg = node.degree();
                if deg > 0 {
                    node.set_coreness(deg);
                } else {
                    node.set_changed(false);
                    continue; // Skip this node if it is isolated
                }
            }
            if node.degree() == 0 {
                node.set_coreness(usize::MAX);
                node.set_changed(false);
                continue;
            }

            if node.has_lost_neighbors() {
                let t = node.compute_coreness();
                if t < node.coreness() {
                    node.set_coreness(t);
                    node.set_changed(true);
                }
            }
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }

        let mut iterations: usize = 0;

        let mut go_on = true;
        // Pings are only issued on the first iteration of the snapshot; leaving
        // them on would let nodes keep generating fresh traffic for each other and
        // never settle.
        let mut dry_run_ping = false;
        let mut nodes_that_changed: Vec<usize> = vec![];

        while go_on {
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            nodes_that_changed.push(0);
            iterations += 1;

            // Collect one outgoing message from every node that has something to say
            for i in 0..self.nodes.len() {
                let node = &mut self.nodes[i];
                if node.has_changed()
                    && let Some(msg) = node.send_coreness()
                {
                    let node_index = i;
                    if msg.1.is_empty() {
                        // Standard broadcast message
                        self.msg_mgr
                            .take_broadcast_message(Some(Message::new(node_index, None, msg.0)));
                    } else {
                        for recipient in msg.1 {
                            self.msg_mgr.take_point_to_point_message(Some(Message::new(
                                node_index,
                                Some(recipient.into()),
                                msg.0,
                            )));
                        }
                    }
                }
            }

            // Targeted messages: the sign of the payload says how to read it.
            while let Some(msg) = self.msg_mgr.get_next_single_message() {
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                if msg.content() < 0 {
                    self.nodes[msg.to().unwrap()]
                        .receive_coreness_update(msg.from().into(), -msg.content() as usize);
                } else if !self.nodes[msg.to().unwrap()].receive_degree_update(
                    msg.from().into(),
                    msg.content() as usize,
                    dry_run_ping,
                ) {
                    self.nodes[msg.to().unwrap()].clear_new_neighbors();
                }
            }

            while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let neighbors = self.nodes[msg.from()].get_neighbors();
                for &neigh in &neighbors {
                    assert_ne!(msg.from(), neigh.into());
                    self.nodes[neigh.into()]
                        .receive_coreness_update(msg.from().into(), msg.content() as usize);
                }
            }

            if !dry_run_ping {
                self.nodes.iter_mut().for_each(|n| {
                    n.check_if_missing_ping();
                });
            }

            dry_run_ping = true;

            go_on = self.nodes.iter().any(|n| n.has_changed());

            self.nodes.iter().for_each(|n| {
                if n.has_changed() {
                    *nodes_that_changed.last_mut().unwrap() += 1;
                }
            });
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }

        let mut activated_nodes = 0;
        self.nodes.iter_mut().for_each(|v| {
            if v.activated() {
                activated_nodes += 1;
                v.deactivate();
            }
        });

        (iterations, activated_nodes, nodes_that_changed)
    }

    /// Floods reset tokens outward from `sources`, restoring the ceiling of every
    /// node the flood reaches.
    ///
    /// Each source resets itself and broadcasts one token per shell number it was
    /// given. A node receiving a token either absorbs it — ending the flood along
    /// that branch — or restores its own ceiling and passes it on. A node resets at
    /// most once per round, which is what makes this terminate.
    ///
    /// Tokens travel on the broadcast queue with a negative payload; see
    /// [`encode_reset_token`]. Nothing else in this simulation puts a negative number
    /// on the broadcast queue.
    ///
    /// Returns how many nodes were reset, i.e. the size of the region actually
    /// touched.
    fn flood_reset(&mut self, sources: &[(usize, usize)]) -> usize {
        for node in &mut self.nodes {
            node.begin_reset_round();
        }

        let mut region_size = 0;
        for &(v, k) in sources {
            if self.nodes[v].id().is_none() {
                continue;
            }
            if self.nodes[v].begin_visit()
                && !self.nodes[v].is_in_region()
                && self.nodes[v].apply_reset()
            {
                region_size += 1;
            }
            // Queued whatever happened above: one node can be the endpoint of arrivals in
            // two different shells, and it owes its neighbors a token for each of them.
            self.nodes[v].queue_reset_token(k);
        }

        loop {
            let mut queued_any = false;
            for i in 0..self.nodes.len() {
                while let Some(k) = self.nodes[i].take_pending_reset() {
                    // The token carries this node's ceiling as it stands now, which is
                    // what its neighbors would otherwise have to be told in a second
                    // broadcast. `usize::MAX` has no representation and no recipients
                    // either — a node with an unknown ceiling has no neighbors.
                    let ceiling = match self.nodes[i].coreness() {
                        usize::MAX => None,
                        c => Some(c),
                    };
                    let saturated = self.pinning && self.nodes[i].is_saturated();
                    self.msg_mgr.take_broadcast_message(Some(
                        Message::new_with_ceiling(i, encode_reset_token(k), ceiling)
                            .mark_saturated(saturated),
                    ));
                    queued_any = true;
                }
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    return region_size;
                }
            }
            // `queued_any` alone is not a safe exit condition once interrupted: the loop
            // above abandons its scan part-way, so the flag can stay set on work that will
            // never be done. Same failure shape as the descent's outer loop.
            if !queued_any || INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                return region_size;
            }

            while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    return region_size;
                }
                let shell = decode_reset_token(msg.content());
                let ceiling = msg.ceiling();
                let saturated = msg.saturated();
                let sender = msg.from();
                let neighbors = self.nodes[sender].get_neighbors();
                for &neigh in &neighbors {
                    let idx: usize = neigh.into();

                    // Whatever this node believed about the sender is replaced by what
                    // the sender says now. It cannot be kept: the sender has reset, so
                    // its value may have risen, and a stored lower value would be a
                    // floor the monotone descent could never lift.
                    self.nodes[idx].install_ceiling_from(sender.into(), ceiling, saturated);

                    if self.nodes[idx].absorbs_reset_token(shell, self.absorb_rule) {
                        // The boundary of the region. The sender has just forgotten
                        // what it knew about this node, and nothing else would prompt
                        // this node to say it again — it is outside the region
                        // precisely because it has no reason to change.
                        //
                        // Unless the sender is holding this node's value pinned, in which
                        // case it will restore it before the tightening pass and does not
                        // need to be told again. Asked of the *sender*, because only the
                        // sender knows whether it kept the value — see
                        // `TemporalNode::holds_pin_for`. This is where pinning turns into
                        // messages not sent.
                        if self.pinning && self.nodes[sender].holds_pin_for(neigh) {
                            self.pins_saved += 1;
                            continue;
                        }
                        self.nodes[idx].schedule_announce();
                        continue;
                    }
                    if !self.nodes[idx].begin_visit() {
                        continue;
                    }
                    // A node the region already holds keeps the value it has: the region
                    // maintains `ceiling ≥ coreness` throughout, so its value is already
                    // a valid starting point and restoring it to the degree would only
                    // make the next descent climb back down the same distance. It still
                    // forwards the token, which is what keeps the flood connected.
                    if !self.nodes[idx].is_in_region() {
                        self.nodes[idx].apply_reset();
                        region_size += 1;
                    }
                    // No announcement either way. Keeping a value used to mean staying
                    // silent while the forwarded token blanked every neighbor's belief
                    // about this node, which converged them too high; now the token
                    // itself carries the value, so the forward *is* the announcement.
                    self.nodes[idx].queue_reset_token(shell.unwrap_or(usize::MAX));
                }
            }
        }
    }

    /// Broadcasts one announcement per node that reset itself locally, and installs it at
    /// the receivers unconditionally.
    ///
    /// The install-don't-merge semantics are the whole reason this is a separate round
    /// rather than the descent's first iteration: a node that has just restored its ceiling
    /// to its degree is announcing a number that is usually *higher* than what its
    /// neighbors hold, and [`TemporalNode::receive_coreness_update_backup`] is monotone, so
    /// it would refuse the write and leave a floor the descent could never lift. Reuses the
    /// token payload and [`TemporalNode::install_ceiling_from`] for exactly that write.
    ///
    /// Nothing is forwarded and nothing is absorbed, so this costs precisely one broadcast
    /// per reset node and touches no node that did not reset or neighbor one. The sender's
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
            let ceiling = match self.nodes[i].coreness() {
                usize::MAX => continue,
                c => Some(c),
            };
            self.msg_mgr
                .take_broadcast_message(Some(Message::new_with_ceiling(
                    i,
                    encode_reset_token(usize::MAX),
                    ceiling,
                )));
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
            let ceiling = msg.ceiling();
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
    /// The [`AbsorbRule::Local`] path, which replaces the reset flood, the growth loop and
    /// the tightening pass with three unconditional passes over the nodes. See
    /// [`TemporalNode::apply_local_reset`] for why the region needs no discovering and
    /// [`AbsorbRule::Local`] for why the answer is still exact.
    ///
    /// The ordering of the middle two passes is the one thing here that is not obvious, and
    /// it is the same constraint the flood path obeys for the same reason: a node may only
    /// lower itself *after* every riser has spoken. Before the announcements, a node's
    /// stored value for a co-resetting neighbor is that neighbor's previous coreness, which
    /// is below where it is heading; recomputing against it would sink the node below its
    /// own truth, and by rule R7 a node's own fall is the one thing no message can tell it,
    /// so this pass cannot simply be dropped either.
    ///
    /// Returns the same shape as [`Self::run_exact_coreness`], with `1` growth round
    /// whenever anything reset — there is no loop to count.
    fn run_local_reset(&mut self) -> (usize, usize, usize, usize) {
        // Bootstrap and isolation, identical to the flood path: a node with no previous
        // answer has only its degree to fall back on, and an isolated node has no coreness
        // at all.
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
        // The region is named in one pass, so "after the first flood" and the final region
        // are the same number, and no seed is ever pushed. Recorded anyway so the phase
        // diagnostics stay comparable across rules.
        self.exact_region.0 += region_size;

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

        (
            iterations,
            activated_nodes,
            region_size,
            usize::from(region_size > 0),
        )
    }

    /// Exact coreness for the current snapshot, reusing the previous one.
    ///
    /// Unlike [`Self::run_new_coreness`] this is meant to agree with
    /// [`Self::run_full_coreness`] on every node of every snapshot, and it gets there
    /// by restoring the descent's precondition rather than by reacting to changes
    /// directly. Two phases:
    ///
    /// 1. **Reset.** Nodes whose neighborhood *grew* may now sit below their true
    ///    coreness, so the previous snapshot's answer is no longer an upper bound for
    ///    them. Their ceilings — and those of the nodes the flood reaches — are
    ///    restored to their degree. Nodes that only *lost* neighbors need nothing:
    ///    losing edges can only lower coreness, so their previous value is still
    ///    above the answer, and they need waking rather than resetting.
    /// 2. **Descend.** [`Self::descend`], unchanged from the baseline. With the
    ///    precondition restored, its proof carries over verbatim.
    ///
    /// The two phases repeat while the reset region keeps growing: when a node in the
    /// region ends up above where it started, its neighbors outside the region may
    /// have to rise too, so they seed the next round. The region only ever grows and
    /// is bounded by the connected component, so this terminates — in the worst case
    /// by resetting everything, which is exactly the baseline.
    ///
    /// Returns `(descent iterations, nodes that sent at least one message, nodes
    /// reset, growth rounds)`.
    pub fn run_exact_coreness(&mut self) -> (usize, usize, usize, usize) {
        // `Local` shares nothing below but the descent: there is no flood to seed, no
        // region to grow and no boundary to pay off. See [`Self::run_local_reset`].
        if self.absorb_rule == AbsorbRule::Local {
            return self.run_local_reset();
        }

        // Bootstrap and isolation. A node seen for the first time has no previous
        // answer to reuse, so its degree is the only bound available — which is what
        // makes the very first snapshot equivalent to a full recompute.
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

        // Round one is seeded by the arrivals: for each new edge, the shell that can
        // be disturbed is the lower of the two endpoints' previous corenesses.
        let mut sources: Vec<(usize, usize)> = vec![];
        for i in 0..self.nodes.len() {
            if self.nodes[i].id().is_none() || !self.nodes[i].has_arrivals() {
                continue;
            }
            let mine = self.nodes[i].previous_coreness();
            let arrivals: Vec<usize> = self.nodes[i].arrivals().iter().map(|&a| a.into()).collect();
            for other in arrivals {
                let theirs = self.nodes[other].previous_coreness();
                sources.push((i, self.token_shell(mine.min(theirs))));
            }
        }

        let mut iterations = 0;
        let mut region_size = 0;
        let mut growth_rounds = 0;

        while !sources.is_empty() {
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            growth_rounds += 1;

            let before_flood = self.msg_mgr.total_messages();
            region_size += self.flood_reset(&sources);
            self.exact_cost.0 += self.msg_mgr.total_messages() - before_flood;
            if growth_rounds == 1 {
                self.exact_region.0 += region_size;
            }

            // Only now is it safe for a node whose neighborhood shrank to lower
            // itself: the flood has already blanked its beliefs about any neighbor
            // that might rise, so what it computes here is still an upper bound.
            //
            // Under `CanRise`, nodes *outside* the region are held back until the tightening
            // pass. Lowering reads stale estimates at face value — it has to, since by rule
            // R7 nothing else can tell a node its own coreness fell — and that can drive the
            // node **below** the truth: measured on `union` memsize 3 seed 0 snapshot 3,
            // where nodes 3 and 6 talked themselves from 5 down to 4 having never risen.
            // Their value is then untrustworthy, which is the entire reason the boundary was
            // made to announce a degree instead. Holding the lowering back leaves such a node
            // sitting on `prev`, and `prev >= truth` for anything outside the region because
            // the can-rise flood is complete for `R` — so it can be believed, the degree
            // announcement becomes unnecessary rather than merely unsafe to remove, and the
            // region stops converging above the truth. Falls are found in the tightening
            // pass, which is a full descent and propagates them just as well.
            for node in &mut self.nodes {
                if !node.was_reset_this_round() {
                    node.lower_after_departure();
                }
            }

            let before_descent = self.msg_mgr.total_messages();
            // The boundary discipline is kept under **both** absorb rules, and the reason is
            // worth recording because the argument for dropping it under `CanRise` looks
            // sound and is not.
            //
            // That argument: `flood_reset` propagates transitively through can-rise nodes,
            // `R` is contained in the can-rise set, and every component of `G_new[R]` holds
            // an arrival — so after round one the region contains all of `R`, every node
            // outside it has `truth <= prev`, and it could safely announce its real coreness
            // instead of a degree. Tighter bound, no tightening pass, and no spurious growth
            // triggers from a region sitting above the truth.
            //
            // **Two attempts at that have failed the sweep**, and between them they say why
            // the degree announcement is hard to remove: it is over-determined.
            //
            // Attempt one assumed the flood was incomplete. It is not — on `union` memsize 3
            // seed 0 snapshot 3, `R` is the single node 2 and it is in the region after round
            // one. What actually went wrong: nodes 3 and 6, outside the region and having
            // never risen (`prev = truth = 5`), talked *themselves* down to 4 in
            // `lower_after_departure`, which reads stale estimates at face value because by
            // rule R7 nothing else can tell a node its own coreness fell. Announcing that 4
            // dragged the region down with them.
            //
            // Attempt two therefore deferred out-of-region lowering to the tightening pass, so
            // such a node keeps `prev` — an upper bound, since it is outside the region and the
            // flood is complete for `R`. That fixed the counterexample and took the random
            // streams from 603 failing snapshots to **24**, all of them `union` at memsize 3-4
            // and all coordinated rises where the method lags the truth by exactly one. So a
            // third mechanism is also holding the region down, still unidentified.
            //
            // Until it is, the degree announcement stays: it is loose, it is what makes the
            // region converge above the truth and the growth triggers spurious, and it costs
            // most of the remaining gap to the baseline — but it cannot be too low, whatever
            // else is leaking.
            iterations += self.descend_inner(true);
            self.exact_cost.1 += self.msg_mgr.total_messages() - before_descent;

            // A node that ended above where the previous snapshot left it may have
            // dragged its neighbors up with it. Neighbors the region has not yet
            // reached seed the next round, each at its own shell. Since only nodes
            // outside the region are seeded and `is_in_region` persists across
            // rounds, the region strictly grows every round and is bounded by the
            // connected component — in the worst case reaching all of it, which is
            // the baseline.
            let mut next: Vec<(usize, usize)> = vec![];
            for i in 0..self.nodes.len() {
                if !self.nodes[i].is_in_region() {
                    continue;
                }
                let prev = self.nodes[i].previous_coreness();
                if prev == usize::MAX || self.nodes[i].coreness() <= prev {
                    continue;
                }
                self.exact_region.1 += 1;
                // Seeding is deliberately unconditional. The support test that prunes the
                // flood (see `TemporalNode::absorbs_reset_token`) is allowed to be
                // optimistic precisely because this loop corrects it afterwards; gating
                // this loop on the same test would leave nothing to do the correcting,
                // and the sweep catches it — the local estimates it reads can be
                // arbitrarily stale, since a node that rose in an earlier snapshot had
                // its higher value rejected by every neighbor's monotone receive.
                for &neigh in &self.nodes[i].get_neighbors() {
                    let idx: usize = neigh.into();
                    if !self.nodes[idx].is_in_region() {
                        let shell = self.token_shell(self.nodes[idx].previous_coreness());
                        next.push((idx, shell));
                        self.exact_region.2 += 1;
                    }
                }
                if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
            }
            sources = next;
        }

        // How much of the region was never able to move. A coreness cannot exceed a
        // degree, so a node whose degree already equals last snapshot's answer has
        // nothing to gain from being reset, and every token it received was wasted.
        for node in &self.nodes {
            if node.is_in_region()
                && node.previous_coreness() != usize::MAX
                && node.previous_coreness() == node.degree()
            {
                self.exact_region.3 += 1;
            }
        }

        // Tightening pass. The growth loop deliberately let the region see its
        // boundary as a degree rather than a coreness, so the region has converged
        // somewhere at or above the truth. Now that the region has stopped growing,
        // every node it did not reach is established as unaffected, so its coreness is
        // trustworthy again and worth announcing — and one plain descent, from a state
        // that is pointwise at or above the truth, lands on the truth.
        //
        // Exactly the nodes that stood a degree in for a coreness have to speak, which
        // is the region's boundary plus any node outside it whose own value moved while
        // it was only allowed to announce a bound. Everyone further out is talking to
        // nodes that never moved and stays silent — that silence is the locality of the
        // whole method, and what the message count is measuring.
        if growth_rounds > 0 {
            // Pinned values become readable exactly here. The region has stopped growing,
            // so every node whose coreness rose is inside it and has already spoken; a
            // pinned neighbor that is still silent did not rise, and its pin bounds it from
            // above. This is what stands in for the boundary announcements skipped during
            // the flood.
            if self.pinning {
                for node in &mut self.nodes {
                    node.restore_pins();
                    if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                        break;
                    }
                }
            }
            for node in &mut self.nodes {
                if node.owes_announcement() {
                    node.settle_announcement();
                }
            }
            let before_tighten = self.msg_mgr.total_messages();
            iterations += self.descend();
            self.exact_cost.2 += self.msg_mgr.total_messages() - before_tighten;
        }

        // No arrivals anywhere, so there was no flood and no round. Nothing can have
        // risen; nodes that lost neighbors still have to lower themselves, and the
        // descent has to run once to propagate whatever they lose.
        if growth_rounds == 0 {
            for node in &mut self.nodes {
                node.lower_after_departure();
            }
            iterations += self.descend();
        }

        let mut activated_nodes = 0;
        self.nodes.iter_mut().for_each(|v| {
            if v.activated() {
                activated_nodes += 1;
                v.deactivate();
            }
            v.commit_previous_coreness();
        });

        (iterations, activated_nodes, region_size, growth_rounds)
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
                write!(
                    f,
                    "i veri neighs ({}): {:?}, la sua estimate è: {:?}",
                    neighs.len(),
                    neighs,
                    node.get_estimate()
                )?;
                writeln!(f, "]")?;
            }
        }

        Ok(())
    }
}
