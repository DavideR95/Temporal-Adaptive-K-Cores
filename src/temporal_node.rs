// src/temporal_node.rs
//! A single node of the temporal graph, and the message handlers that make up
//! the distributed coreness protocol.
//!
//! Each node knows only its own neighborhood: which neighbors are currently
//! adjacent to it, and the most recent value it has heard from each of them. All
//! coreness values in this file are therefore *estimates* refined by messages,
//! never global knowledge.
//!
//! Two properties drive most of the code here:
//!
//! - **Adjacency is time-dependent.** A neighbor counts as adjacent only if the
//!   `aggr` predicate accepts its presence pattern over the last `memory_size`
//!   snapshots, so the neighbor set — and hence the degree — is derived from the
//!   presence bits rather than stored directly. It is worked out once per snapshot,
//!   at the end of `finalize_update`, and cached in `adjacent` for the rest of it.
//! - **`usize::MAX` means "unknown"**, both for a node's own coreness (an
//!   isolated or not-yet-initialized node) and for a neighbor's estimate.

use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;

/// The largest memory window the packed presence representation can hold.
///
/// One bit per snapshot in a `u64`. Every experiment so far has used 5.
pub const MAX_MEMORY_SIZE: usize = 64;

/// One neighbor's presence over the memory window: bit `k` is set if the edge was
/// present `k` snapshots ago, so bit 0 is the snapshot now being built.
///
/// Bits at or above [`Self::len`] are guaranteed clear, which is what lets `aggr`
/// implementations use `count_ones` without masking first.
///
/// The window is *shorter than `memory_size` only at the very start of a run*, while
/// fewer than `memory_size` snapshots have elapsed. It is never shortened on account of
/// a neighbor being new: a neighbor first seen at snapshot 40 of a run with a window of
/// 5 gets a length of 5 with four leading zeros, not a length of 1. That matters for
/// both `intersection` (which would otherwise call every brand-new neighbor adjacent)
/// and `half` (whose divisor is the window length).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Window {
    bits: u64,
    len: u32,
}

impl Window {
    /// A mask of the low `len` bits.
    #[inline]
    fn mask(len: u32) -> u64 {
        if len >= 64 {
            u64::MAX
        } else {
            (1u64 << len) - 1
        }
    }

    /// Wraps `bits` as a window of `len` snapshots, clearing anything above `len`.
    #[inline]
    fn new(bits: u64, len: u32) -> Self {
        Window {
            bits: bits & Self::mask(len),
            len,
        }
    }

    /// Present in *every* snapshot of the window — the intersection aggregation.
    ///
    /// Vacuously true on an empty window, matching the `BitVec::all()` this replaced.
    #[inline]
    pub fn all(&self) -> bool {
        self.bits == Self::mask(self.len)
    }

    /// Present in *at least one* snapshot of the window — the union aggregation.
    #[inline]
    pub fn any(&self) -> bool {
        self.bits != 0
    }

    /// How many snapshots of the window the edge was present in.
    #[inline]
    pub fn count_ones(&self) -> u32 {
        self.bits.count_ones()
    }

    /// The number of snapshots the window spans, i.e. `min(memory_size, elapsed)`.
    #[inline]
    pub fn len(&self) -> u32 {
        self.len
    }

    /// Builds a window directly, for tests that check the aggregations against
    /// hand-written presence patterns. Nothing in the protocol constructs one: a window
    /// is only ever produced from stored presence bits.
    #[cfg(test)]
    pub fn for_test(bits: u64, len: u32) -> Self {
        Self::new(bits, len)
    }
}

/// Default aggregation: return true if any bit is set.
fn default_aggr(window: Window) -> bool {
    window.any()
}

/// Node ids to trace with [`trace_node!`]. Empty disables tracing entirely.
///
/// Set this to a slice of ids to get a verbose per-message log for those nodes.
/// Leave it empty in committed code: the trace sites sit in the hottest paths of
/// the protocol.
pub static NODES_TO_CHECK: &[usize] = &[];

/// Prints a trace line for a node listed in [`NODES_TO_CHECK`], with a newline.
macro_rules! trace_node {
    ($node:expr, $($arg:tt)*) => {
        if NODES_TO_CHECK.contains(&$node.id.unwrap().into()) {
            println!($($arg)*);
        }
    };
}

/// A temporal node storing time-evolving neighbor information:
/// - `id` can be `None` or `Some(T)`.
/// - `T` must be convertible into `usize` (e.g., for indexing).
/// - `neighbors` holds the IDs of adjacent nodes.
#[derive(Debug, Clone)]
pub struct TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    /// A node exists if its id is not `None`.
    id: Option<T>,
    /// For each neighbor seen recently enough to still matter, its presence packed into
    /// a [`Window`]-shaped `u64` together with the snapshot at which those bits were
    /// last written.
    ///
    /// The bits are stored *relative to `written_at`*, not to the current snapshot, so
    /// opening a snapshot costs nothing: bit 0 means "present at `written_at`", and a
    /// reader shifts left by `time - written_at` to bring the pattern up to date. This is
    /// what makes [`Self::advance_time`] O(1) instead of a walk over every neighbor.
    ///
    /// Entries whose window has gone empty are dropped by [`Self::finalize_update`].
    /// That is sound because presence bits only ever age *out* of the window — a bit
    /// older than `memory_size` can never come back — so an entry with an empty window
    /// is indistinguishable from a neighbor never seen at all, and re-inserting it later
    /// yields exactly the same state. It is also what bounds this map to the neighbors
    /// active in the last `memory_size` snapshots rather than every neighbor ever seen.
    neighbors: HashMap<T, (u64, usize)>,
    /// What this node last heard from each *currently adjacent* neighbor, as
    /// `(value, timestamp_heard, value_is_a_degree)`:
    /// - `value` — a coreness estimate, or a degree when the third field is true;
    ///   `usize::MAX` if nothing has been heard yet.
    /// - `timestamp_heard` — the snapshot in which it arrived, used to tell a
    ///   fresh value from a stale one.
    /// - `value_is_a_degree` — true when `value` came from a new-neighbor degree
    ///   exchange rather than a real coreness, which means it is only a bound and
    ///   should eventually be replaced by pinging that neighbor.
    estimate: HashMap<T, (usize, usize, bool)>,
    /// True if the coreness changed at the last iteration.
    changed: bool,
    /// Decides, from a neighbor's presence bits over the memory window, whether
    /// that neighbor counts as adjacent now.
    aggr: fn(Window) -> bool,
    /// Internal counter of timestamps.
    time: usize,
    /// Window size for checking the presence of a neighbor.
    memory_size: usize,
    /// This node's own coreness estimate; `usize::MAX` if unknown or isolated.
    coreness: usize,
    /// The ceiling this node had converged on at the *end of the previous
    /// snapshot*, held unchanged for the whole of the current one.
    ///
    /// Used only by the exact method, which needs the previous snapshot's answer as
    /// a stable reference while the current one is in flight: it is both the shell
    /// number the reset absorb test compares against and the value the growth check
    /// measures a rise from. `usize::MAX` before the first snapshot converges.
    previous_coreness: usize,
    /// Neighbors that entered the aggregated adjacency at the latest snapshot. Cleared by
    /// `advance_time` and appended to only where an estimate entry is created, so it holds
    /// exactly this snapshot's arrivals.
    arrivals: Vec<T>,
    /// Whether this node reset its own ceiling during the current snapshot. Read only by
    /// `owes_local_announcement`, since resetting is one of the two reasons to speak.
    in_region: bool,
    /// True once this node has sent at least one message in the current snapshot;
    /// drives the "activated nodes" statistic.
    active: bool,
    /// The current neighbor set, as decided by `aggr` over the memory window, cached
    /// once per snapshot by [`Self::finalize_update`].
    ///
    /// Purely a performance cache — it holds exactly what recomputing would produce.
    /// It is worth having because the recomputation is not cheap: it walks every
    /// neighbor ever seen and allocates a `BitVec` for each one to hand to `aggr`, and
    /// `degree()` used to do all of that just to take a length. Since `compute_coreness`
    /// calls `degree()`, every h-index in the protocol was paying for a full rescan.
    ///
    /// Rebuilt at the end of `finalize_update`, which is the only moment the adjacency
    /// is settled: between `advance_time` and `finalize_update` the presence bits are
    /// still being written, and nothing reads adjacency in that window.
    adjacent: Vec<T>,
}

impl<T> TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    /// Creates an empty node (no id, no neighbors).
    pub fn new(function: fn(Window) -> bool, timestamp: usize, msize: usize) -> Self {
        Self {
            aggr: function,
            time: timestamp,
            memory_size: msize,
            ..Default::default()
        }
    }

    /// Set or replace the node's id.
    pub fn set_id(&mut self, id: T) {
        self.id = Some(id);
    }

    /// Returns the id of this node
    pub fn id(&self) -> Option<T> {
        self.id
    }

    /// Return the id as a usize, if present.
    pub fn id_index(&self) -> Option<usize> {
        self.id.map(|x| x.into())
    }

    pub fn activated(&self) -> bool {
        self.active
    }

    pub fn deactivate(&mut self) {
        self.active = false;
    }

    /// Return the current coreness estimate of this node
    pub fn coreness(&self) -> usize {
        self.coreness
    }

    pub fn set_coreness(&mut self, coreness: usize) {
        self.coreness = coreness;
    }

    /// Forgets every neighbor's value while keeping the set of neighbors, so the
    /// next round re-derives them from scratch.
    pub fn clear_estimate(&mut self) {
        self.estimate.values_mut().for_each(|e| e.0 = usize::MAX);
    }

    pub fn set_changed(&mut self, changed: bool) {
        self.changed = changed;
    }

    /// Whether this node still has something to send, for the baseline algorithm:
    /// only an actual change of coreness counts.
    pub fn has_changed_backup(&self) -> bool {
        self.id.is_some() && self.changed
    }

    /// Opens a new snapshot by advancing the clock.
    ///
    /// First of the three per-snapshot steps, before any edge of the new snapshot
    /// is added. Edges added afterwards set their own bit.
    ///
    /// This used to push an absent bit onto every neighbor's history, which cost a walk
    /// over every neighbor ever seen, per node, per snapshot — and grew the histories
    /// without bound even though only the last `memory_size` bits are ever read. Storing
    /// the bits relative to the snapshot they were written in makes the absent bits
    /// implicit: a reader shifts by however many snapshots have passed and gets zeros for
    /// free.
    pub fn advance_time(&mut self) {
        self.time += 1;
        self.arrivals.clear();
    }

    /// How many snapshots the memory window currently spans.
    ///
    /// Shorter than `memory_size` only while fewer than that many snapshots have elapsed.
    #[inline]
    fn window_len(&self) -> u32 {
        self.memory_size.min(self.time) as u32
    }

    /// Brings a stored bit pattern up to the current snapshot.
    ///
    /// Bits are stored relative to the snapshot they were written in, so a pattern
    /// written `age` snapshots ago has each of its bits `age` positions further into the
    /// past now.
    #[inline]
    fn shift_to_now(bits: u64, written_at: usize, now: usize) -> u64 {
        let age = now - written_at;
        if age >= 64 { 0 } else { bits << age }
    }

    /// Records that `v` is adjacent in the snapshot currently being built, and
    /// registers it as a new neighbor if this is when it enters the memory window.
    ///
    /// Second of the three per-snapshot steps. Requires [`Self::advance_time`] to
    /// have run at least once, since it writes into the latest presence bit.
    pub fn add_neighbor_latest_timestamp(&mut self, v: T) {
        assert!(self.time > 0);
        let now = self.time;
        let wlen = self.window_len();
        let aggr = self.aggr;

        // Normalise whatever is stored to the current snapshot, then set bit 0. A
        // neighbor not in the map has never been seen, or aged out of the window
        // entirely, which are the same state.
        let window = {
            let entry = self.neighbors.entry(v).or_insert((0, now));
            let bits = Self::shift_to_now(entry.0, entry.1, now) | 1;
            let window = Window::new(bits, wlen);
            // Storing the masked bits keeps the invariant that nothing above the window
            // survives. Sound because a bit above the window is older than the window and
            // windows only move forward, so it could never be read again anyway.
            *entry = (window.bits, now);
            window
        };

        if aggr(window) {
            self.estimate.entry(v).or_insert_with(|| {
                self.arrivals.push(v);
                (usize::MAX, now, false)
            });
        }
    }

    /// Closes the snapshot: drops the neighbors that have fallen out of the memory
    /// window and reports whether any were lost.
    ///
    /// Third of the three per-snapshot steps, after every edge has been added.
    /// Dropping a neighbor here also discards whatever this node believed about
    /// it, which is what lets the coreness fall again when the graph thins out.
    pub fn finalize_update(&mut self) {
        if self.id.is_none() {
            return; // No id, nothing to do
        }
        // reset lost-neighbor flag

        // The adjacency is settled now, so cache it. Everything downstream reads it
        // instead of walking the presence bits again.
        self.adjacent = self.recompute_neighbors();

        // Remove from the estimate the old neighbors that are not neighbors anymore.
        // Membership of `adjacent` is exactly the `aggr` test that used to be repeated
        // here, since that is what filled it a moment ago.
        let to_check: Vec<T> = self.estimate.keys().cloned().collect();
        for v in to_check {
            if self.adjacent.binary_search(&v).is_err() {
                self.estimate.remove(&v);
            }
        }
    }

    /// Brings every neighbor's bits up to the current snapshot, drops the ones whose
    /// window has emptied, and returns those that count as adjacent.
    ///
    /// Called once per snapshot by [`Self::finalize_update`]. This is the only place the
    /// stored patterns are re-based, which is what keeps `age` small everywhere else, and
    /// the only place the map shrinks.
    fn recompute_neighbors(&mut self) -> Vec<T> {
        let now = self.time;
        let wlen = self.window_len();
        let aggr = self.aggr;
        let mut ans: Vec<T> = Vec::with_capacity(self.adjacent.len());

        // Dropping an empty window is only equivalent to never having seen the neighbor if
        // an empty window is not itself adjacent. That is not a formality: `half` asks for
        // `count_ones >= len / 2`, which on a window of one snapshot is `0 >= 0` — true. So
        // under `half` with `memory_size` 1 every neighbor ever seen counts as adjacent
        // forever, and evicting would silently change the answer rather than just the cost.
        // In that case keep everything, exactly as the unbounded representation did.
        let evict_aged_out = !aggr(Window::new(0, wlen));

        self.neighbors.retain(|&neighbor, entry| {
            let window = Window::new(Self::shift_to_now(entry.0, entry.1, now), wlen);
            *entry = (window.bits, now);
            if window.bits == 0 && evict_aged_out {
                return false; // aged out: identical to never having been seen
            }
            if aggr(window) {
                ans.push(neighbor);
            }
            true
        });

        ans.sort_unstable();
        ans
    }

    /// Get the current neighbors of a node (filtered by aggr function).
    ///
    /// Hands back a copy rather than a borrow on purpose: the callers in
    /// `temporal_graph.rs` iterate this while mutating other nodes through the same
    /// `Vec`, which a borrow would forbid. See [`Self::neighbors_slice`] for the
    /// allocation-free form.
    pub fn get_neighbors(&self) -> Vec<T> {
        self.adjacent.clone()
    }

    /// Number of currently adjacent neighbors. Reads the per-snapshot cache, so this
    /// is a length lookup rather than a rescan of the presence bits.
    pub fn degree(&self) -> usize {
        self.adjacent.len()
    }

    /// This node's coreness given what it currently believes about its neighbors.
    ///
    /// An h-index over the neighbor values: the largest `k` such that at least `k`
    /// neighbors are believed to have a value of `k` or more. Neighbors nothing is
    /// known about yet count as this node's own degree, which is the loosest
    /// admissible upper bound, so the estimate only ever descends towards the true
    /// coreness as real values arrive.
    ///
    /// Returns `usize::MAX` when no neighbor qualifies, i.e. the coreness is
    /// unknown rather than zero.
    pub fn compute_coreness(&self) -> usize {
        let deg = self.degree();
        // Collect values, mapping usize::MAX to deg, without touching self.estimate
        let mut vals: Vec<usize> = self
            .estimate
            .values()
            .map(|&v| if v.0 == usize::MAX { deg } else { v.0 })
            .collect();

        // Sort descending
        vals.sort_unstable_by(|a, b| b.cmp(a));

        // Find the largest k such that there are at least k entries ≥ k
        let mut k = 0;
        for (i, &v) in vals.iter().enumerate() {
            let idx = i + 1;
            if v >= idx {
                k = idx;
            } else {
                break;
            }
        }
        if k == 0 { usize::MAX } else { k }
    }

    /// Baseline send: hands over this node's coreness to be broadcast to every
    /// neighbor, and clears its pending flags.
    ///
    /// `None` if there is nothing to announce (no id, or coreness still unknown).
    pub fn send_coreness_backup(&mut self) -> Option<i32> {
        if self.id.is_none() || self.coreness == usize::MAX {
            return None;
        }
        self.changed = false;
        self.active = true;

        Some(self.coreness as i32)
    }

    /// Baseline receive: accepts a neighbor's coreness and lowers this node's own
    /// if that makes it drop.
    ///
    /// Monotone by construction — values are only ever accepted downwards, so the
    /// round converges from above.
    pub fn receive_coreness_update_backup(&mut self, from: T, cness: usize) {
        let mut less_than = false;
        match self.estimate.get(&from) {
            Some(&est) => {
                if cness <= est.0 {
                    less_than = true;
                }
            }
            None => less_than = true,
        }

        if less_than {
            self.estimate.insert(from, (cness, self.time, false));
        }

        let new_coreness = self.compute_coreness();
        if new_coreness < self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        }
    }

    // -----------------------------------------------------------------------
    // Exact method. None of the following is used by the baseline or by the
    // heuristic; see `TemporalGraph::run_exact_coreness` for how it fits together.
    // -----------------------------------------------------------------------

    /// The ceiling this node converged on at the end of the previous snapshot.
    pub fn previous_coreness(&self) -> usize {
        self.previous_coreness
    }

    /// Freezes the current ceiling as the previous snapshot's answer. Called once
    /// per node at the end of a snapshot, after the exact method has converged.
    pub fn commit_previous_coreness(&mut self) {
        self.previous_coreness = self.coreness;
    }

    /// Neighbors that entered the aggregated adjacency at the latest snapshot.
    pub fn arrivals(&self) -> &[T] {
        &self.arrivals
    }

    pub fn has_arrivals(&self) -> bool {
        !self.arrivals.is_empty()
    }

    /// Opens a snapshot, forgetting that this node was ever part of a reset region.
    pub fn begin_snapshot_region(&mut self) {
        self.in_region = false;
    }

    /// Restores this node's ceiling to its degree if — and only if — it could possibly
    /// have risen, deciding that from its own state and without a single message.
    ///
    /// The whole of [`AbsorbRule::Local`]. Where [`Self::apply_reset`] is something done
    /// *to* a node by a flood that had to find it first, this is something a node does to
    /// itself, and the two differ in three ways that all follow from that:
    ///
    /// 1. **It is conditional.** `apply_reset` is applied unconditionally because by then
    ///    the flood has already decided; here the condition *is* the decision, and
    ///    [`Self::can_rise`] is exact, so restricting to it loses no riser.
    /// 2. **It takes the degree, not the h-index of what survives.** `apply_reset` can
    ///    afford `compute_coreness()` because it has just blanked everything stale. Here
    ///    nothing has been blanked and nothing may be: a neighbor that is resetting in the
    ///    same breath is about to rise above the value this node holds for it, and reading
    ///    that value would put this node's ceiling *below* its own truth, where the monotone
    ///    descent could never lift it again. The degree needs no estimates at all.
    /// 3. **It marks the node changed.** `apply_reset` stays silent because the token its
    ///    caller queues carries the value anyway. There is no token here, so the
    ///    announcement is the node's own — one broadcast, which
    ///    `TemporalGraph::announce_local_resets` sends with install-don't-merge semantics
    ///    because a raise on the monotone path would simply be refused.
    ///
    /// Estimates are deliberately left alone, which is the other half of the saving. A
    /// neighbor this node hears nothing from during the snapshot did not reset, so it is
    /// saturated, so `prev >= deg >= truth` and the value already stored for it is a valid
    /// bound. Silence is informative here, where on the flood path it had to be paid for
    /// with a boundary announcement.
    ///
    /// Returns whether this node reset.
    pub fn apply_local_reset(&mut self) -> bool {
        if self.id.is_none() || !self.can_rise() {
            return false;
        }
        let deg = self.degree();
        if deg == 0 {
            return false;
        }
        self.in_region = true;
        self.coreness = deg;
        self.changed = true;
        trace_node!(self, "local reset to my own degree {deg}");
        true
    }

    /// Whether this node has to announce its ceiling during a local reset.
    ///
    /// Two disjoint reasons, and the second is easy to miss:
    ///
    /// 1. **It reset**, so its ceiling went up and every neighbor is holding a value that is
    ///    now too low. A monotone receive would refuse the correction, so it has to be
    ///    installed.
    /// 2. **It has an arrival**, whether it reset or not. A newly adjacent neighbor holds
    ///    `usize::MAX` for this node — that is how `add_neighbor_latest_timestamp` seeds the
    ///    entry — and [`Self::compute_coreness`] reads an unknown entry as the *holder's own
    ///    degree*. That is a sound upper bound but a very loose one, and nothing else would
    ///    ever tighten it, so the newcomer converges above the truth and stays there.
    ///
    /// The second reason is why "only can-rise nodes ever speak" is wrong. A node can *swap*
    /// a neighbor — one arrives as another leaves — leaving its degree, and therefore
    /// [`Self::can_rise`], completely unmoved. It genuinely does not need resetting, since
    /// `prev >= deg >= truth` still holds and its own ceiling is fine. It still has to be
    /// heard, by a neighbor that has never heard it. Under `union` with a memory window of 1
    /// the whole adjacency is rebuilt every snapshot, so this is the common case rather than
    /// a corner, and the sweep failed 110 snapshots on it — every one of them converged
    /// *above* the truth, which is the signature of a belief nobody ever corrected.
    ///
    /// What it announces is its current ceiling either way, which is a valid bound in both
    /// cases: a degree for a node that just reset, and last snapshot's answer for a saturated
    /// node that did not.
    pub fn owes_local_announcement(&self) -> bool {
        self.id.is_some() && (self.in_region || self.has_arrivals())
    }

    /// Whether this node's coreness could possibly be higher than last snapshot's answer.
    ///
    /// A coreness never exceeds a degree, so a node already at its degree has nowhere to go
    /// but down. That makes this an exact test rather than a heuristic one: writing `R` for
    /// the nodes that rise, `v` in `R` implies `prev(v) < truth(v) <= deg(v)`, so `R` is
    /// contained in the can-rise set and nothing that rises is excluded.
    ///
    /// A node with no previous coreness at all has never converged, so it is treated as
    /// able to rise — the conservative direction, and the one that keeps a node being seen
    /// for the first time inside the flood.
    pub fn can_rise(&self) -> bool {
        self.previous_coreness == usize::MAX || self.previous_coreness < self.degree()
    }

    /// Takes the ceiling a reset token carried and lowers this node's own ceiling if
    /// that follows.
    ///
    /// The tighter form of [`Self::forget_estimate_of`], and its replacement on the
    /// exact path. A token used to say only "forget me, I may have risen", leaving the
    /// receiver to substitute its own degree and wait for a second message with the
    /// actual number; carrying the number costs nothing extra and skips that second
    /// message entirely. Both are over-estimates — a sender inside the region holds a
    /// ceiling at or above its coreness by the region's invariant, and one outside it
    /// has just reset to a bound on its degree — so the descent's precondition survives
    /// either way, and `usize::MAX` is simply the loosest choice.
    ///
    /// The write is **unconditional**, unlike the monotone
    /// [`Self::receive_coreness_update_backup`]: a sender that has just reset may be on
    /// its way *up*, and refusing the higher value would leave a floor the descent
    /// could never lift. Recomputing afterwards is what makes the value do work rather
    /// than merely sit in the map.
    ///
    /// `saturated` is the sender's claim that its ceiling equals its own degree, which
    /// earns the entry a pin: unlike an ordinary token value, it stays readable after the
    /// next reset. Recorded here rather than by `note_saturation` because the write above
    /// is unconditional, so the stored value is always exactly what was announced.
    /// Overwrites what this node believes about one neighbor, unconditionally, and says
    /// whether the entry existed to be written.
    ///
    /// The shared half of [`Self::install_ceiling_from`] and
    /// [`Self::install_announced_ceiling`], which differ only in whether they act on the
    /// new belief immediately.
    /// Records a neighbor's announced ceiling and does **nothing else** — no recompute, no
    /// lowering.
    ///
    /// For the local-reset announcement round, where acting on each value as it lands is
    /// actively wrong. Every can-rise node announces in the same round, so while the round
    /// is in progress a node's map is part fresh and part last snapshot's, and last
    /// snapshot's value for a neighbor that is *also* resetting is below where that neighbor
    /// is heading. An h-index taken over the mixture can fall below this node's own truth —
    /// and once it has, the monotone descent refuses every higher value that follows, so the
    /// node is stuck below the answer for good.
    ///
    /// Measured, not hypothesised: on the `k4_minus_edge` fixture under `union` memsize 1,
    /// installing eagerly left all four nodes of a completed K4 at 2 instead of 3, because
    /// node 1 recomputed over `{3, 2, 2}` the moment node 2's announcement arrived and then
    /// refused nodes 3 and 4.
    ///
    /// The recompute is not skipped, only deferred: `TemporalGraph::run_local_reset` runs one
    /// pass over every node once the whole round has landed, at which point every entry is
    /// at or above its owner's true coreness and the h-index is a sound bound again.
    pub fn install_announced_ceiling(&mut self, neighbor: T, ceiling: usize) {
        // Only a *current* neighbor may be written: one that is not has no say in this
        // node's h-index, and inserting it would give it one.
        if let Some(entry) = self.estimate.get_mut(&neighbor) {
            entry.0 = ceiling;
            entry.1 = self.time;
            entry.2 = false;
        }
    }

    /// Recomputes this node's ceiling from what it currently believes and lowers it if
    /// that is lower.
    ///
    /// A node whose own degree fell has a reason for its ceiling to fall that no
    /// message will ever carry — its neighbors may all be perfectly stable and have
    /// nothing to send it. Only the node itself can notice.
    ///
    /// Must run *after* the reset flood, never before: run first, it would lower
    /// itself using stored values for neighbors that are about to rise, and being
    /// monotone the descent could never undo that.
    pub fn lower_after_departure(&mut self) {
        if self.id.is_none() || self.coreness == usize::MAX {
            return;
        }
        let recomputed = self.compute_coreness();
        if recomputed < self.coreness {
            self.coreness = recomputed;
            self.changed = true;
        }
    }
}

impl<T> std::fmt::Display for TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + Ord + std::fmt::Debug + std::fmt::Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.id.is_none() {
            return Ok(());
        }

        writeln!(f, "TemporalNode {{")?;
        writeln!(f, "  id:         {:?}", self.id.unwrap())?;
        writeln!(f, "  time:       {}", self.time)?;
        writeln!(f, "  changed:       {}", self.changed)?;
        writeln!(f, "  degree: {}", self.degree())?;
        writeln!(
            f,
            "  coreness:   {}",
            if self.coreness == usize::MAX {
                "∞".to_string()
            } else {
                self.coreness.to_string()
            }
        )?;
        writeln!(f, "  neighbors [{}]:", self.get_neighbors().len())?;
        for nbr in &self.get_neighbors() {
            writeln!(f, "    {:?}", nbr)?;
        }
        writeln!(f, "  estimates [{}]:", self.estimate.len())?;
        for (nbr, &est) in &self.estimate {
            let est_str = if est.0 == usize::MAX {
                "∞".to_string()
            } else {
                est.0.to_string() + ", " + &est.1.to_string()
            };
            writeln!(f, "    {:?}: {}", nbr, est_str)?;
        }
        write!(f, "}}")
    }
}

// Provide a Default impl so all fields, including `aggr`, have defaults
impl<T> Default for TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    fn default() -> Self {
        Self {
            id: None,
            neighbors: HashMap::new(),
            estimate: HashMap::new(),
            changed: false,
            aggr: default_aggr,
            time: 0,
            memory_size: 5,
            coreness: usize::MAX,
            active: false,
            previous_coreness: usize::MAX,
            arrivals: vec![],
            in_region: false,
            adjacent: vec![],
        }
    }
}
