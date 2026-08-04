# Distributed coreness on temporal graphs

The domain language for this simulator. It exists because two terms in the code
mean two different things each, and the confusion tracks the algorithm's known
correctness problems.

## Language

**Coreness**:
The true k-core number of a node in the current aggregated graph. A property of the
graph, not of any node's belief about it — known only once an algorithm has
converged.
_Avoid_: core number, degeneracy (that is a graph-level quantity).

**Ceiling**:
The upper bound on its own coreness that a node currently holds. This is what the
`coreness` field on `TemporalNode` actually stores while an algorithm is running.
The correctness condition for every method here is one sentence: *the ceiling never
drops below the coreness*.
_Avoid_: estimate (reserved for beliefs about neighbours), coreness (reserved for
the truth).

**Estimate**:
What a node last heard about a *neighbour's* ceiling, together with when it heard
it. Never about itself.

**Snapshot**:
One aggregation bucket of the edge stream. Buckets are not a fixed time grid — one
closes when an edge arrives at least `snaplen` after the edge that opened it, so
gaps in the data shift the boundaries.

**Memory window**:
The last `memory_size` snapshots, over which `aggr` decides adjacency.

**Adjacency**:
Whether two nodes count as neighbours *now*, decided by applying `aggr` to a
neighbour's presence bits over the memory window. Never the same thing as appearing
in the current snapshot's edge list.

**Arrival** / **Departure**:
A neighbour entering or leaving the aggregated adjacency at this snapshot.
_Avoid_: new neighbour — in the heuristic path `new_neighbors` means both "a
neighbour just arrived" and "a node I have queued to contact", which are unrelated;
also avoid edge insertion/deletion, which are about raw edges rather than about the
window-aggregated graph the coreness is defined on.

## Algorithm terms

**Descent**:
The monotone phase: ceilings only ever move down. Correct because it starts above
the coreness and the h-index operator is monotone, so downward iteration lands on
the greatest fixed point, which is the coreness.

**Reset token**:
The message that forces a node to restore its ceiling to its degree. Structural —
a node acts on it whether or not it can see a reason to rise, which is what
distinguishes it from announcing a raised ceiling.

**Local reset**:
Restoring one's own ceiling on the strength of a local test, with no token and nothing
to propagate. The alternative to a flood rather than a variety of one: since a node
can only rise if it is *can-rise*, and that is decided from its own degree and its own
previous answer, the set a flood would eventually settle on is nameable without
sending anything.
_Avoid_: self-reset, which suggests a node choosing when to reset; the test is
obligatory, not discretionary.

**Deferred recompute**:
Installing an announced ceiling without reacting to it, and taking the h-index once
afterwards instead. Not an optimisation: during a round in which many nodes announce at
once, every map is part fresh and part stale, and an h-index over one of those can land
*below* the holder's own coreness — which the monotone descent then refuses to correct.
The recompute is safe only once the whole round has landed.
_Avoid_: batching, which suggests the motive is cost rather than correctness.

**Affected region**:
The set of nodes whose coreness can change at this snapshot, and therefore the set
a reset has to reach. Under a flood it is *discovered*, one growth round at a time,
and can overshoot badly; under a local reset it is *named* — the can-rise set — and
overshoots only by the nodes that could have risen and did not.
_Avoid_: subcore.

**Announce set**:
The nodes that speak during a reset, which is **not** the same as the nodes that
reset. A node also has to be heard when a neighbour has just arrived, because a new
neighbour holds no value for it at all and reads its absence as the loosest possible
bound — and that is true whether or not the node itself needed resetting.
_Avoid_: treating "reset" and "announced" as one event; keeping them apart is what
makes silence safe to interpret.

**k-shell**:
The nodes whose coreness is exactly k. The absorb test for a reset token is stated
in terms of shells: a node forwards the token if it is in shell k and absorbs it
otherwise.

**Saturated**:
A node whose *previous* coreness is at least its *current* degree — the complement of
can-rise. A coreness never exceeds a degree, so `prev ≥ degree ≥ coreness`: such a
node's stored ceiling already bounds its coreness, and it needs no reset and no
communication to establish that.
_Avoid_: full, maxed — and do not say "in its own shell", which is about k-shells. Do
not conflate with **degree-saturated**, which is a different comparison.

**Degree-saturated**:
A node whose *current* ceiling equals its *current* degree, so it sits at the top of
its range and can only ever fall. Distinct from *saturated*, which compares the
previous coreness against the current degree; the two agree only where the ceiling has
not moved this snapshot. This is the sender-side condition for a pinned estimate and is
what `is_saturated()` tests — dormant under the local reset, which runs no pinning.

**Can-rise**:
A node with no previous coreness at all, or whose previous coreness is below its
current degree. Exact rather than heuristic: a node that rises satisfies
`prev < truth ≤ degree`, so every risen node is can-rise, and a flood that travels
only through can-rise nodes still reaches all of them. Its complement is *saturated*.
_Avoid_: defining it as "not degree-saturated" — that is measured against the current
ceiling rather than the previous coreness, and the two predicates differ.

**Pinned estimate**:
An estimate a neighbour vouched for by declaring itself degree-saturated, held aside so that
it outlives a reset. The only state in the protocol that crosses a snapshot boundary.
A pin is a bound on its neighbour's coreness *as of when it was announced*, so it is
trustworthy only once every node that could have risen has spoken.
_Avoid_: cached estimate, sticky estimate.

**Boundary**:
The nodes just outside the affected region — those that absorbed a reset token, plus
any node outside the region whose own ceiling moved. They are the only nodes outside
the region that ever speak, which is where the exact method's locality comes from.
A flood-only notion: a local reset has no frontier to hold, so nothing outside the
region speaks at all except on account of an arrival.

**Degree announcement**:
What a node outside the region says while the region is still growing: its degree in
place of its ceiling. An unconditional upper bound on any coreness, and therefore
incapable of pinning a region node below the truth — which its *ceiling* could do,
since last snapshot's answer only bounds a node already known to be unaffected.
_Avoid_: describing it as the degree handshake, which is an unrelated mechanism in the
heuristic path.

**Tightening pass**:
The last thing a snapshot does in the exact method. Degree announcements leave the
region converged above the truth, so once the region stops growing — at which point
every node outside it is established as unaffected — the boundary announces its real
ceiling and one plain descent runs. Paying this off is what turns "above the truth"
into "the truth".

**Growth round**:
One iteration of the loop that widens the affected region: flood, descend, then pull in
the outside neighbours of any region node that ended above where the previous snapshot
left it. It is the only thing that corrects an over-optimistic absorb decision, so it
must never be gated on the same evidence the absorb test uses.

**Baseline** / **Heuristic** / **Exact**:
The three methods run in lockstep. Baseline is `run_full_coreness`, recomputed from
scratch each snapshot and treated as ground truth. Heuristic is `run_new_coreness`,
the original incremental method, which is cheap and inexact. Exact is the
invariant-restoring incremental method.
_Avoid_: "new method" — it meant the heuristic in the original code and is now
ambiguous.
