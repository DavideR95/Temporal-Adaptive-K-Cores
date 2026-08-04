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

#![allow(dead_code)]
use std::collections::HashMap;
use std::collections::HashSet;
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

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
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

/// Whether the exact method's reset flood may stop at nodes outside the disturbed
/// k-shell, instead of covering the whole connected component.
///
/// This is where all of the method's locality comes from: with it off the flood
/// covers the whole component and the exact method costs about what the baseline
/// costs. See [`TemporalNode::absorbs_reset_token`] for the rule it enables.
///
/// It is only sound in combination with the boundary discipline in
/// [`TemporalNode::send_degree_backup`] — an absorbing node must announce a bound
/// that cannot be too low. Announcing its coreness instead deadlocks the growth loop;
/// `DIARY.md` records the counterexample.
pub const SHELL_ABSORPTION: bool = true;

/// Which rule decides where the reset flood stops.
///
/// Both are sound — by the completeness theorem in `DIARY.md` the absorb test is a cost
/// dial, not a correctness mechanism, because the growth loop re-seeds from any node left
/// above where the previous snapshot put it. They differ only in how much of the graph the
/// flood touches on the way to the same answer.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AbsorbRule {
    /// A token for shell `k` is absorbed by every node not in shell `k`. Measured at a
    /// region of 85% of as-733 at interval 7.
    Shell,
    /// A token is absorbed by every node that cannot rise, i.e. whose previous coreness
    /// already equals its degree.
    ///
    /// Complete for rises, and the argument is short. If `v` rises then
    /// `prev(v) < truth(v) <= deg(v)`, so every risen node can rise; and the completeness
    /// theorem gives any riser a path to an arrival lying entirely inside `G_new[R]`. Since
    /// `R` is contained in the can-rise set, that path never leaves it — so a flood that
    /// stops at saturated nodes still reaches every node of `R`.
    ///
    /// The point is the bound this puts on the region: it can never exceed the can-rise
    /// population, whatever the graph's diameter or degree distribution.
    CanRise,
    /// No flood at all: every can-rise node resets *itself*, and nothing else is reset.
    ///
    /// Not a third way of stopping a flood but the observation that under [`Self::CanRise`]
    /// there is nothing left for the flood to decide. The absorb test became a purely local
    /// predicate — [`TemporalNode::can_rise`] reads only this node's own previous coreness
    /// and its own degree — so the region it would eventually settle on is nameable for
    /// free, and every message spent discovering it was spent discovering something already
    /// known. Measured on as-733 at interval 7: the flood plus two growth rounds cost 5,735
    /// messages per snapshot to arrive at a region of 3,805 nodes, of which 2,911 provably
    /// could not rise, while the can-rise population itself is 894.
    ///
    /// The correctness argument is shorter than the one the flood needs, and unconditional
    /// where that one is topological. The descent requires every ceiling to start at or
    /// above the truth, and that holds node by node with no reference to connectivity:
    ///
    /// - A node that resets holds its degree, and `truth <= deg` always.
    /// - A node that does **not** reset is saturated, so `prev >= deg_now >= truth_now`, and
    ///   the ceiling it is already sitting on is a valid bound. It needs no reset, no token,
    ///   and no announcement.
    ///
    /// So the completeness theorem is not needed here. It is needed to show a *flood* finds
    /// every riser; resetting the whole can-rise set contains `R` outright, since a riser has
    /// `prev < truth <= deg`.
    ///
    /// What this buys beyond the message count is that the growth loop, the boundary
    /// discipline, the degree announcement, the tightening pass, the shell arithmetic and
    /// pinning all become unnecessary rather than merely cheaper — and with them goes the
    /// failure mode they exist to contain. Because every riser resets and every reset node
    /// announces once, no node anywhere can be left holding a stale-low estimate of a riser,
    /// which is the leak the flood path has never fully closed.
    Local,
}

/// Prints a trace line for a node listed in [`NODES_TO_CHECK`], with a newline.
macro_rules! trace_node {
    ($node:expr, $($arg:tt)*) => {
        if NODES_TO_CHECK.contains(&$node.id.unwrap().into()) {
            println!($($arg)*);
        }
    };
}

/// Like [`trace_node!`] but without a trailing newline, for trace lines that are
/// assembled from several calls.
macro_rules! trace_node_p {
    ($node:expr, $($arg:tt)*) => {
        if NODES_TO_CHECK.contains(&$node.id.unwrap().into()) {
            print!($($arg)*);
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
    /// Neighbors that became adjacent at the latest timestamp and have not been
    /// reconciled yet; their presence is what triggers degree exchanges.
    new_neighbors: Vec<T>,
    /// True if at least one neighbor was lost at the last timestamp.
    lost_neighbor: bool,
    /// This node's own coreness estimate; `usize::MAX` if unknown or isolated.
    coreness: usize,
    /// Neighbors that sent a degree which did not move this node's coreness, and
    /// are therefore owed a coreness reply on the next send.
    selected_update: HashSet<T>,
    /// Suppresses exactly one send. Never set to true anywhere — the experiment
    /// that used it is disabled — so this branch is currently unreachable.
    paused: bool,
    /// The ceiling this node had converged on at the *end of the previous
    /// snapshot*, held unchanged for the whole of the current one.
    ///
    /// Used only by the exact method, which needs the previous snapshot's answer as
    /// a stable reference while the current one is in flight: it is both the shell
    /// number the reset absorb test compares against and the value the growth check
    /// measures a rise from. `usize::MAX` before the first snapshot converges.
    previous_coreness: usize,
    /// Neighbors that entered the aggregated adjacency at the latest snapshot.
    ///
    /// The exact method's equivalent of `new_neighbors`, kept separate on purpose:
    /// `new_neighbors` doubles as the heuristic's "queued to contact" list (see
    /// `check_if_missing_ping`), so it cannot be read as a record of arrivals.
    arrivals: Vec<T>,
    /// Reset tokens this node still has to broadcast, one per shell number.
    pending_resets: Vec<usize>,
    /// Whether this node has already restored its ceiling during the current reset
    /// round. Stops a flood from cycling back through nodes it has already visited.
    reset_this_round: bool,
    /// Whether this node has been reset at any point during the current snapshot,
    /// across all rounds of the growth loop. Unlike `reset_this_round` this is not
    /// cleared between rounds.
    in_region: bool,
    /// True when this node has announced a degree in place of a coreness during a
    /// growth round, and therefore still owes its neighbors the real value.
    owes_announcement: bool,
    /// The shells this node has already forwarded a reset token for during the current
    /// snapshot, across all rounds of the growth loop. Forwarding the same shell twice
    /// reaches nobody it did not reach the first time.
    forwarded_shells: Vec<usize>,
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
    /// The neighbors whose stored estimate came from that neighbor announcing it sits at
    /// its own degree, and which therefore survives a reset.
    ///
    /// The only cross-snapshot state in the protocol, and it is sound because such a
    /// value can never become an under-estimate. Let `u` have announced
    /// `prev(u) = deg_{t-k}(u)`. If `u` has gained no neighbor since, its degree is
    /// non-increasing, so `truth_t(u) <= deg_t(u) <= deg_{t-k}(u)` and the stored value
    /// still bounds the truth from above. If `u` *lost* a neighbor then, being at its
    /// degree, its coreness had to fall, so it announced again and refreshed this entry.
    /// If it gained one it has an arrival, so it is a flood source and announces anyway.
    /// Every path either refreshes the entry or leaves it a valid upper bound, for any
    /// number of intervening snapshots.
    ///
    /// Pruned in [`Self::finalize_update`] alongside the estimate it annotates: a
    /// neighbor that leaves the adjacency and later returns must earn its pin again.
    ///
    /// **Held to one side rather than left in `estimate`.** A pin is a bound on its
    /// neighbor's coreness *as of when it was announced*, and a saturated node that later
    /// gains a neighbor of its own rises above it. Such a node is in `R`, so it is in the
    /// region and does broadcast — but not necessarily before this node has already
    /// recomputed, and the descent is monotone, so one premature read of a stale pin sinks
    /// the value permanently. Keeping pins out of `estimate` during the growth phase makes
    /// them unreadable exactly while they are untrustworthy; [`Self::restore_pins`] puts
    /// them back for the tightening pass, by which point every riser has spoken.
    pinned: HashMap<T, usize>,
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

    /// Creates a node with the given id.
    pub fn with_id(id: T, function: fn(Window) -> bool, msize: usize) -> Self {
        Self {
            id: Some(id),
            neighbors: HashMap::new(),
            changed: false,
            estimate: HashMap::new(),
            aggr: function,
            time: 0,
            memory_size: msize,
            new_neighbors: vec![],
            lost_neighbor: false,
            coreness: usize::MAX,
            selected_update: HashSet::new(),
            paused: false,
            active: false,
            previous_coreness: usize::MAX,
            arrivals: vec![],
            pending_resets: vec![],
            reset_this_round: false,
            in_region: false,
            owes_announcement: false,
            forwarded_shells: vec![],
            adjacent: vec![],
            pinned: HashMap::new(),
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

    /// Remove the node's id.
    pub fn clear_id(&mut self) {
        self.id = None;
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

    /// Forgets only what this node was told *before* the current snapshot, keeping
    /// everything it has heard during this one.
    ///
    /// Used by [`Self::apply_reset`] in place of [`Self::clear_estimate`]. Every value
    /// received during the current snapshot is already a valid over-estimate of its
    /// sender's new coreness — a node inside the region announces a ceiling, which the
    /// region keeps at or above the truth; a node outside it announces its degree; and
    /// the tightening pass only lets provably unaffected nodes speak, whose previous
    /// coreness bounds their current one. Only a value carried over from an *earlier*
    /// snapshot can be stale-low, and that is the one case the flood has to blank.
    ///
    /// A neighbor that resets after this point broadcasts a token, and the token blanks
    /// this entry again, so keeping it here cannot turn into a floor the descent is
    /// unable to lift.
    ///
    /// Pinned values are **not** exempt: they are blanked here like anything else stale,
    /// and live on in `pinned` until [`Self::restore_pins`] puts them back. Exempting them
    /// here instead is unsound, and the sweep says so — a pinned neighbor that gains a
    /// neighbor of its own rises above its pin, and reading the pin before its refreshing
    /// token arrives sinks this node below the truth for good.
    pub fn clear_stale_estimates(&mut self) {
        let now = self.time;
        self.estimate.values_mut().for_each(|e| {
            if e.1 < now {
                e.0 = usize::MAX;
            }
        });
    }

    /// Whether this node's ceiling equals its own degree, so that it can only ever fall.
    ///
    /// The sender-side half of pinning. A coreness never exceeds a degree, so such a node
    /// is at the top of its range: no arrival can lift it without lifting its degree too,
    /// and any departure forces it down — where, by rule R7, it is the only node that can
    /// notice, and it does.
    pub fn is_saturated(&self) -> bool {
        self.coreness != usize::MAX && self.coreness == self.degree()
    }

    /// Records what a neighbor's announcement said about its own saturation, keeping the
    /// announced value aside when it can be reused after a reset.
    ///
    /// Pins only the value the neighbor actually stated, and only when the estimate map
    /// agrees with it: a monotone receive may have refused the write and kept something
    /// lower, and a lower number carries none of the guarantee the pin asserts.
    pub fn note_saturation(&mut self, from: T, announced: usize, saturated: bool) {
        let stored_matches = matches!(self.estimate.get(&from), Some(e) if e.0 == announced);
        if saturated && stored_matches && announced != usize::MAX {
            self.pinned.insert(from, announced);
        } else {
            self.pinned.remove(&from);
        }
    }

    /// Whether this node is holding `neighbor`'s value across resets, and therefore does
    /// not need it announced again.
    ///
    /// Asked of the *sender* of a reset token about the node that absorbed it, which is
    /// the only party that knows. Letting the absorbing node decide from its own record of
    /// having announced would be unsound: its value may have been refused by a monotone
    /// receive, so believing itself pinned everywhere it is not would leave the sender
    /// converged above the truth with nothing to correct it.
    pub fn holds_pin_for(&self, neighbor: T) -> bool {
        self.pinned.contains_key(&neighbor)
    }

    /// Puts pinned values back into the estimate map, ready for the tightening pass.
    ///
    /// Sound only *after* the region has stopped growing. At that point every node whose
    /// coreness rose is in the region and has broadcast, so a pinned neighbor that has
    /// still said nothing did not rise, and its pin — announced when it sat at its own
    /// degree — bounds its current coreness from above. Restoring earlier is the bug this
    /// whole arrangement exists to avoid.
    ///
    /// Only fills entries this snapshot has heard nothing about; anything heard is fresher
    /// than a pin and wins. Recomputes afterwards and lowers, since a restored value is
    /// tighter than the degree that stood in for it and may well pull this node down —
    /// which is the work the boundary's announcement would otherwise have done.
    ///
    /// Returns whether this node's own ceiling moved.
    pub fn restore_pins(&mut self) -> bool {
        if self.id.is_none() || self.pinned.is_empty() {
            return false;
        }
        let now = self.time;
        for (neighbor, &value) in &self.pinned {
            if let Some(entry) = self.estimate.get_mut(neighbor)
                && (entry.1 < now || entry.0 == usize::MAX)
            {
                entry.0 = value;
                entry.1 = now;
                entry.2 = false;
            }
        }
        if self.coreness == usize::MAX {
            return false;
        }
        let recomputed = self.compute_coreness();
        if recomputed < self.coreness {
            self.coreness = recomputed;
            self.changed = true;
            trace_node!(self, "restored pins lowered me to {recomputed}");
            return true;
        }
        false
    }

    pub fn get_estimate(&self) -> &HashMap<T, (usize, usize, bool)> {
        &self.estimate
    }

    pub fn set_changed(&mut self, changed: bool) {
        self.changed = changed;
    }

    /// Whether this node still has something to send, for the baseline algorithm:
    /// only an actual change of coreness counts.
    pub fn has_changed_backup(&self) -> bool {
        self.id.is_some() && self.changed
    }

    /// Whether this node still has something to send, for the adaptive algorithm.
    ///
    /// Deliberately broader than [`Self::has_changed_backup`]: a node is also
    /// scheduled when it has unreconciled new neighbors or owes a reply to a
    /// degree it received, so it can be active even while its coreness is stable.
    pub fn has_changed(&self) -> bool {
        self.id.is_some()
            && (self.changed || !self.new_neighbors.is_empty() || !self.selected_update.is_empty())
    }

    pub fn has_new_neighbors(&self) -> bool {
        !self.new_neighbors.is_empty()
    }

    /// True when neighbors were lost and none were gained, i.e. the neighborhood
    /// only shrank — the case where this node's coreness can only go down.
    pub fn has_lost_neighbors(&self) -> bool {
        self.lost_neighbor && !self.has_new_neighbors()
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
        self.new_neighbors.clear();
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
                self.new_neighbors.push(v);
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
        self.lost_neighbor = false;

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
                // The pin annotates the estimate, so it goes with it. A neighbor that
                // leaves the adjacency and later comes back arrives as an arrival, and
                // has to earn its pin again — keeping the old one would vouch for a value
                // measured against a degree from before the gap.
                self.pinned.remove(&v);
                self.lost_neighbor = true;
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

    /// The current neighbors without copying them, for callers that only read.
    pub fn neighbors_slice(&self) -> &[T] {
        &self.adjacent
    }

    pub fn clear_new_neighbors(&mut self) {
        self.new_neighbors.clear();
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
        self.new_neighbors.clear();
        self.lost_neighbor = false;
        self.active = true;

        Some(self.coreness as i32)
    }

    /// Like [`Self::send_coreness_backup`] but announces this node's **degree**
    /// instead of its coreness, and is used only by the exact method's growth rounds.
    ///
    /// A node outside the reset region has not yet been established as unaffected:
    /// its coreness is last snapshot's answer, which an arrival elsewhere may have
    /// left *below* the truth. Announcing it would pin a resetting neighbor below the
    /// truth, and the descent, being monotone, could never lift it again — that is
    /// exactly the deadlock recorded in `DIARY.md`. The degree is an upper bound on
    /// any coreness unconditionally, so it can never pin anyone too low, while still
    /// being tighter than saying nothing at all (silence reads as the receiver's own
    /// degree, the loosest bound there is).
    ///
    /// The price is that the region converges *above* the truth, which the exact
    /// method pays off in a final tightening pass once the region has stopped growing.
    ///
    /// The flags are cleared before the degree is even looked at: leaving `changed`
    /// set while returning `None` would stop the descent from terminating.
    pub fn send_degree_backup(&mut self) -> Option<i32> {
        self.id?;
        self.changed = false;
        self.new_neighbors.clear();
        self.lost_neighbor = false;
        self.active = true;

        let deg = self.degree();
        if deg == 0 {
            return None;
        }
        // Whatever this node was about to say is now unsaid: the flags are cleared and
        // a degree went out in place of the value. Recording the debt is what makes the
        // substitution a deferral rather than a loss — a node whose coreness *fell*
        // during a growth round would otherwise never tell anyone.
        self.owes_announcement = true;
        Some(self.fresh_degree_bound() as i32)
    }

    /// The tightest bound on this node's coreness that it can state without relying on
    /// last snapshot's answer.
    ///
    /// The degree is the bound of last resort, and on a graph with hubs it is a very
    /// loose one: a node of degree 500 whose neighbors are mostly leaves has a coreness
    /// in the single digits, and announcing 500 tells its neighbors nothing they can use.
    /// The h-index over what it has heard *this snapshot* is at most the degree and
    /// usually far below it, and it is still an unconditional bound: every value heard
    /// this snapshot is at or above its sender's true coreness, an entry not heard this
    /// snapshot is replaced by this node's own degree, and the h-index of a multiset of
    /// `deg` entries is unchanged by capping any entry at `deg` — so the result cannot
    /// drop below the h-index of the true values, which is the coreness itself.
    ///
    /// Read-only on purpose. Blanking the stale entries for real would be simpler, but
    /// this node still needs them to notice its *own* coreness falling, and nothing
    /// would refill them.
    pub fn fresh_degree_bound(&self) -> usize {
        let deg = self.degree();
        let now = self.time;
        let mut vals: Vec<usize> = self
            .estimate
            .values()
            .map(|&e| {
                if e.1 == now && e.0 != usize::MAX {
                    e.0
                } else {
                    deg
                }
            })
            .collect();
        vals.sort_unstable_by(|a, b| b.cmp(a));

        let mut k = 0;
        for (i, &v) in vals.iter().enumerate() {
            let idx = i + 1;
            if v >= idx {
                k = idx;
            } else {
                break;
            }
        }
        k
    }

    /// Whether this node still owes its neighbors a real coreness after standing in a
    /// degree for it. Cleared by [`Self::settle_announcement`].
    pub fn owes_announcement(&self) -> bool {
        self.owes_announcement
    }

    /// Pays off the debt recorded by [`Self::send_degree_backup`]: schedules the real
    /// announcement and forgets the debt.
    pub fn settle_announcement(&mut self) {
        self.owes_announcement = false;
        self.schedule_announce();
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

    /// Adaptive send: decides *what* this node should say and *to whom*.
    ///
    /// Returns `(payload, recipients)`, where an empty recipient list means
    /// "broadcast to all neighbors" and a non-empty one is a targeted multicast.
    /// The payload is one of three things, in priority order:
    ///
    /// 1. **A degree, to the new neighbors only** — when this node has new
    ///    neighbors alongside established ones. Newcomers need a bound on this
    ///    node before they can say anything useful, and the established neighbors
    ///    already know its coreness, so there is no reason to disturb them.
    /// 2. **A negated coreness, to the neighbors owed a reply** — when degrees
    ///    arrived that did not move this node's own coreness. The negative sign is
    ///    what tells the recipient to read the payload as a coreness.
    /// 3. **Its coreness, broadcast** — the ordinary case.
    ///
    /// `None` if there is nothing to say (no id, coreness unknown, or the send is
    /// suppressed). Sending clears the flags that scheduled it, so a node that
    /// returns a value here will not be rescheduled for the same reason.
    pub fn send_coreness(&mut self) -> Option<(i32, Vec<T>)> {
        if self.id.is_none() || self.coreness == usize::MAX {
            return None;
        }

        if self.paused {
            self.paused = false;
            return None;
        }

        trace_node_p!(self, "node {}: ", self.id.unwrap());

        self.active = true;

        // Case 1: some neighbors are new and some are not, so send a degree to
        // the newcomers instead of a coreness to everyone.
        if !self.new_neighbors.is_empty()
            && self
                .estimate
                .keys()
                .any(|k| !self.new_neighbors.contains(k))
        {
            self.changed = false;
            self.lost_neighbor = false;
            trace_node!(
                self,
                "sending degree {} to new neighbors {:?}",
                self.degree(),
                self.new_neighbors
            );
            return Some((self.degree() as i32, self.new_neighbors.clone()));
        } else if self.estimate.keys().all(|k| self.new_neighbors.contains(k)) {
            // Every neighbor is new: there is no established neighborhood to
            // distinguish them from, so treat them as ordinary recipients.
            trace_node_p!(self, "clearing new neighbors: all estimates are new ");
            self.new_neighbors.clear();
        }

        let mut to_send: i32 = self.coreness as i32;

        // Case 2: reply to the neighbors whose degree did not move our coreness.
        // The negated payload marks it as a coreness rather than a degree.
        if !self.selected_update.is_empty() && !self.changed {
            to_send = -to_send;
            trace_node!(
                self,
                "sending coreness {to_send} to selected updates {:?}",
                self.selected_update
            );

            return Some((to_send, self.selected_update.drain().collect()));
        }

        // Case 3: ordinary broadcast of the current coreness.
        self.changed = false;
        self.lost_neighbor = false;
        trace_node!(
            self,
            "sending coreness {} to {:?}",
            self.coreness,
            self.new_neighbors
        );
        Some((to_send, self.new_neighbors.clone()))
    }

    /// Adaptive receive of a neighbor's coreness, recomputing this node's own.
    ///
    /// Unlike the baseline, a *higher* value is accepted when it is also newer
    /// than what is on file, and the coreness is allowed to move in either
    /// direction. That is what lets the estimate recover after the graph thins
    /// out, instead of being pinned low forever by a stale value.
    pub fn receive_coreness_update(&mut self, from: T, cness: usize) {
        let mut less_than = false;
        // Praticamente 145 e 237 si rimbalzano il valore se metto less than sempre true (4-3-4-3-4-3 ecc)
        //
        // 1784 non parla con 6115 perché non sono nuovi vicini reciproci. Però poi
        // 6115 manda un update che viene buttato via perché più alto della stima che 1784 aveva.
        // Quindi bisogna introdurre il timestamp, e accettare update con cness maggiore
        // e timestamp maggior o uguale rispetto alla stima che avevamo dentro estimate!
        match self.estimate.get(&from) {
            Some(&est) => {
                if cness <= est.0 || (cness > est.0 && est.1 < self.time) {
                    less_than = true;
                }
            }
            None => less_than = true,
        }

        trace_node!(self, "recv coreness update from {from}: {cness}");

        if !self.new_neighbors.is_empty() && self.new_neighbors.contains(&from) {
            self.new_neighbors.retain(|&n| n != from);
        }

        if less_than {
            self.estimate.insert(from, (cness, self.time, false));
        }

        let new_coreness = self.compute_coreness();
        trace_node!(
            self,
            "recomputed coreness {new_coreness} (was {})",
            self.coreness
        );

        if new_coreness != self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        }
    }

    /// Adaptive receive of a neighbor's *degree*, sent during a new-neighbor
    /// exchange, and always trusted as the newest thing known about that neighbor.
    ///
    /// Returns whether the caller should leave this node's `new_neighbors` alone.
    /// `false` — only possible once `dry_run` is set and the degree left the
    /// coreness unchanged — asks the caller to clear them instead, which stops a
    /// pair of nodes from trading the same non-news indefinitely.
    pub fn receive_degree_update(&mut self, from: T, deg: usize, dry_run: bool) -> bool {
        trace_node!(self, "recv degree update from {from}: {deg}");

        if !self.new_neighbors.is_empty() && self.new_neighbors.contains(&from) {
            self.new_neighbors.retain(|&n| n != from);
        }
        self.estimate.insert(from, (deg, self.time, true));
        let new_coreness = self.compute_coreness();
        trace_node!(
            self,
            "[deg] recomputed coreness {new_coreness} (was {})",
            self.coreness
        );
        if new_coreness != self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        } else if !self.changed {
            self.selected_update.insert(from);
            trace_node!(
                self,
                "queued {from} in selected updates, now {:?}",
                self.selected_update
            );
            if dry_run {
                return false;
            }
        }
        true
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

    /// Opens a reset round, clearing the record of who has already been reset.
    pub fn begin_reset_round(&mut self) {
        self.reset_this_round = false;
    }

    pub fn was_reset_this_round(&self) -> bool {
        self.reset_this_round
    }

    /// Claims this node for the current reset round, returning `false` if it has
    /// already been claimed.
    ///
    /// Separating "the flood has reached me this round" from "I restored my ceiling"
    /// is what lets a node forward a token without acting on it. Forwarding is what
    /// terminates and what keeps the region connected; restoring is a loosening the
    /// node may not need.
    pub fn begin_visit(&mut self) -> bool {
        if self.reset_this_round || self.id.is_none() {
            return false;
        }
        self.reset_this_round = true;
        true
    }

    /// Opens a snapshot, forgetting that this node was ever part of a reset region.
    pub fn begin_snapshot_region(&mut self) {
        self.in_region = false;
        self.owes_announcement = false;
        self.forwarded_shells.clear();
    }

    /// Claims the right to forward a token for shell `k`, returning `false` if this node
    /// has already forwarded that shell during the current snapshot.
    ///
    /// **Currently unused: measured, and a large loss.** Replacing the per-round
    /// [`Self::begin_visit`] gate with this at the forwarding site is sound — by the
    /// completeness theorem in `DIARY.md` the flood decides only how fast the region is
    /// found, never whether it is found — and it does collapse the growth loop to about
    /// one round, bringing the iteration count down to the baseline's. But it also lets a
    /// node forward one token per *distinct shell* it hears rather than one per round, and
    /// as-733 has enough distinct shells for that to nearly triple the message count. Kept
    /// because the round-collapsing effect is real and may be worth having behind a cap on
    /// the number of shells forwarded at once.
    pub fn claim_forward(&mut self, k: usize) -> bool {
        if self.id.is_none() || self.forwarded_shells.contains(&k) {
            return false;
        }
        self.forwarded_shells.push(k);
        true
    }

    /// Whether this node has been reset at some point during the current snapshot.
    pub fn is_in_region(&self) -> bool {
        self.in_region
    }

    /// Restores this node's ceiling to the loosest bound available — its degree —
    /// and forgets everything it believed about its neighbors.
    ///
    /// This is the whole point of the reset: it re-establishes `ceiling ≥ coreness`
    /// for a node whose neighborhood grew, so that the monotone descent afterwards
    /// is once again descending from above the answer. It is applied
    /// *unconditionally*, not only when the node can see a reason to rise —
    /// checking first is what makes the heuristic's version unable to escape a
    /// too-low fixed point.
    ///
    /// Only for a node the region has not reached yet. A node already in the region
    /// holds a value at or above its coreness already — that is the invariant the
    /// region maintains — so restoring it to the degree would throw away a perfectly
    /// good bound and make the next descent start over from the top. Call
    /// [`Self::begin_visit`] first to claim the node for the round.
    ///
    /// Returns whether anything happened.
    pub fn apply_reset(&mut self) -> bool {
        if self.id.is_none() {
            return false;
        }
        self.in_region = true;

        let deg = self.degree();
        if deg == 0 {
            self.coreness = usize::MAX;
            self.changed = false;
            return true;
        }

        self.clear_stale_estimates();
        // Not the degree but the h-index of what survives, which is at most the degree
        // and equals it when nothing survives. Both bound the coreness from above, so
        // the descent's precondition holds either way; this one just starts the descent
        // closer to where it is going, and every step it saves is a broadcast.
        //
        // Safe against pinning because `clear_stale_estimates` has just blanked the pinned
        // entries along with the rest: nothing carried over from an earlier snapshot is
        // readable at this point, so there is no stale-low value for the h-index to trust.
        self.coreness = self.compute_coreness();
        // Deliberately *not* marking the node changed. Every call site queues a reset
        // token immediately afterwards, and the token carries this ceiling with it, so
        // scheduling an announcement as well would send the same number twice.
        trace_node!(self, "reset ceiling to {} (degree {deg})", self.coreness);
        true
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

    /// Queues a reset token for shell `k` to be broadcast to this node's neighbors.
    /// Queueing is independent of whether this node reset itself, because a node can
    /// sit outside the shell a token is travelling through and still have to pass it
    /// on.
    pub fn queue_reset_token(&mut self, k: usize) {
        if !self.pending_resets.contains(&k) {
            self.pending_resets.push(k);
        }
    }

    /// Takes the next reset token this node owes its neighbors.
    pub fn take_pending_reset(&mut self) -> Option<usize> {
        self.pending_resets.pop()
    }

    /// Whether this node absorbs a reset token rather than acting on it and passing
    /// it on. Absorbing ends the flood along that branch, so this predicate alone
    /// decides how local the algorithm is.
    ///
    /// A token for shell `k` is absorbed by every node that was not in shell `k` at
    /// the previous snapshot: an edge appearing between two nodes of coreness `k` or
    /// more can only disturb the nodes that were sitting exactly at `k`. A token
    /// carrying `None` is universal and absorbed by nobody — used when an endpoint
    /// has no previous coreness to speak of, i.e. a node being seen for the first
    /// time, where no shell can be inferred.
    ///
    /// **A node already in the region never absorbs**, whatever shell the token
    /// names. It has been established as affected once already, and having risen
    /// during this snapshot it no longer sits in the shell `previous_coreness`
    /// records, so testing against that number would exclude it from exactly the
    /// flood it now belongs to. Skipping this is what makes a growing region stall
    /// one short of the answer.
    ///
    /// Absorbing is not free: see [`Self::schedule_announce`].
    ///
    /// Gated on [`SHELL_ABSORPTION`], which is **on**. With it off this returns `false`
    /// for everyone, the flood covers the whole connected component, and the method is
    /// exact but not local.
    ///
    /// The rule is deliberately *optimistic*: taken alone it absorbs tokens that should
    /// have travelled. That is sound only because the growth loop in
    /// `TemporalGraph::run_exact_coreness` re-seeds from any node that ended above where
    /// the previous snapshot left it, and the completeness theorem in `DIARY.md` shows the
    /// loop cannot halt while a risen node is still outside the region. So this predicate
    /// is a **cost dial, not a correctness mechanism** — which is exactly why the growth
    /// loop must never be gated on the same evidence this test uses.
    pub fn absorbs_reset_token(&self, shell: Option<usize>, rule: AbsorbRule) -> bool {
        if !SHELL_ABSORPTION {
            return false;
        }
        if self.in_region {
            return false;
        }
        match rule {
            AbsorbRule::CanRise => !self.can_rise(),
            AbsorbRule::Shell => match shell {
                None => false,
                Some(k) => self.previous_coreness != k,
            },
            // Unreachable rather than merely unused: under `Local` no token is ever put on
            // the wire, so there is nothing to absorb. Answering `true` would be the safer
            // -looking default and is the wrong one — if a flood ever did run under this
            // rule, absorbing everywhere would silently strand it at the sources.
            AbsorbRule::Local => false,
        }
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

    /// Discards what this node believed about one neighbor, leaving it unknown.
    ///
    /// The dual of [`Self::schedule_announce`], and required of every node a reset
    /// token reaches, absorbing or not. A neighbor that has just reset may be about to
    /// move *up*, and the descent only ever accepts values that move down, so a stored
    /// value for it would be a floor that no later message could lift. Unknown is safe
    /// because [`Self::compute_coreness`] substitutes this node's own degree for it,
    /// which bounds any coreness from above.
    pub fn forget_estimate_of(&mut self, neighbor: T) {
        if let Some(entry) = self.estimate.get_mut(&neighbor) {
            entry.0 = usize::MAX;
        }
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
    fn write_ceiling_from(&mut self, neighbor: T, ceiling: Option<usize>, saturated: bool) -> bool {
        let value = ceiling.unwrap_or(usize::MAX);
        match self.estimate.get_mut(&neighbor) {
            Some(entry) => {
                entry.0 = value;
                entry.1 = self.time;
                entry.2 = false;
            }
            // Not a current neighbor: it has no say in this node's h-index, and
            // inserting it would give it one.
            None => return false,
        }
        if saturated && value != usize::MAX {
            self.pinned.insert(neighbor, value);
        } else {
            self.pinned.remove(&neighbor);
        }
        true
    }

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
    pub fn install_announced_ceiling(&mut self, neighbor: T, ceiling: Option<usize>) {
        self.write_ceiling_from(neighbor, ceiling, false);
    }

    pub fn install_ceiling_from(&mut self, neighbor: T, ceiling: Option<usize>, saturated: bool) {
        if !self.write_ceiling_from(neighbor, ceiling, saturated) {
            return;
        }

        let recomputed = self.compute_coreness();
        if recomputed < self.coreness {
            self.coreness = recomputed;
            self.changed = true;
            trace_node!(self, "token from a neighbor lowered me to {recomputed}");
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

    /// Schedules this node to announce its coreness during the next descent, without
    /// changing that coreness.
    ///
    /// Needed by the nodes that absorb a reset token. The neighbor that sent it has
    /// just cleared every estimate it held, including the one for this node, and a
    /// cleared estimate reads as this node's ceiling being as high as the neighbor's
    /// own degree. Nothing else would prompt this node to correct that — it is
    /// outside the reset region precisely because it has no reason to change — so the
    /// resetting neighbor would converge too high. One announcement per absorbing
    /// node fixes it, and the absorbing nodes are the region's boundary, so the cost
    /// scales with the region rather than the graph.
    ///
    /// Does nothing for a node with no coreness to announce: `send_coreness_backup`
    /// declines to send in that case and would never clear the flag, which would stop
    /// the descent from terminating.
    pub fn schedule_announce(&mut self) {
        if self.id.is_some() && self.coreness != usize::MAX {
            self.changed = true;
        }
    }

    /// Looks for neighbors that have gone quiet and schedules contact with them if
    /// staleness might be holding this node's coreness down.
    ///
    /// For each neighbor not heard from this snapshot, it speculatively raises the
    /// stored value and checks whether that would raise this node's coreness. If
    /// so the neighbor is queued in `new_neighbors` to be contacted; either way
    /// the stored value is restored, so this leaves `estimate` untouched.
    ///
    /// The returned list — neighbors whose stored value is a stale *degree* rather
    /// than a coreness, and so should be pinged — **is currently discarded by the
    /// only caller**; the effect that matters is the queueing into
    /// `new_neighbors`.
    ///
    /// 3602 e 6327 entrano in loop per via di questo, si scambiano sempre nuovi mess
    pub fn check_if_missing_ping(&mut self) -> Vec<T> {
        if self.id.is_none() {
            return vec![];
        }
        let mut to_return = vec![];
        if self.new_neighbors.is_empty() {
            trace_node!(self, "entering missing-ping check");
            let mut keys: Vec<T> = self.estimate.keys().cloned().collect();
            keys.sort_unstable();
            for neighbor in keys {
                trace_node!(self, "checking neighbor {neighbor}");
                if self.estimate[&neighbor].1 < self.time {
                    if self.estimate[&neighbor].2 {
                        // What we hold is a degree, so we should ask for a ping
                        trace_node!(
                            self,
                            "requesting ping from {neighbor}: stored value is a stale degree"
                        );
                        to_return.push(neighbor);
                    }
                    let old = self.estimate[&neighbor]; // save the current (coreness, timestamp)
                    self.estimate
                        .insert(neighbor, (old.0 + 1, self.time, false));
                    trace_node_p!(self, "computing coreness... ");
                    let new_coreness = self.compute_coreness();
                    if new_coreness > self.coreness {
                        self.new_neighbors.push(neighbor);
                        trace_node!(self, " inserted.");
                    }
                    // restore previous estimate if coreness did not increase
                    self.estimate.insert(neighbor, old);
                }
            }
        }
        to_return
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
        writeln!(f, "  new neighs: {:?}", self.new_neighbors)?;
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
            new_neighbors: vec![],
            lost_neighbor: false,
            coreness: usize::MAX,
            selected_update: HashSet::new(),
            paused: false,
            active: false,
            previous_coreness: usize::MAX,
            arrivals: vec![],
            pending_resets: vec![],
            reset_this_round: false,
            in_region: false,
            owes_announcement: false,
            forwarded_shells: vec![],
            adjacent: vec![],
            pinned: HashMap::new(),
        }
    }
}
