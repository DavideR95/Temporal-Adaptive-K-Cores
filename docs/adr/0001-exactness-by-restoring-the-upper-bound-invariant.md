# Exactness by restoring the upper-bound invariant, not by patching the heuristic

`compute_coreness` is the h-index operator **H**, which is monotone, so its fixed
points form a lattice and the true coreness is the **greatest** fixed point. Lower
fixed points are self-consistent and locally undetectable: a triangle whose three
nodes all hold 1 sees `{1,1}` everywhere, computes h = 1, agrees with itself, and
falls silent, while the truth is 2. `run_full_coreness` is correct only because it
starts at `deg(v)` — pointwise above the truth — and moves only downward, so
downward iteration lands exactly on the greatest fixed point. `run_new_coreness`
gives up both halves: it starts from the previous snapshot's value, which any
arrival can push below the truth, and accepts moves in either direction.

We therefore **restore the invariant `ceiling(v) ≥ coreness(v)` and then reuse the
baseline's descent unchanged**, rather than continuing to patch the bidirectional
heuristic. Exactness follows from the proof already in hand; nothing new needs
proving about the descent. Departures need no restoration at all, since deletion
only lowers coreness and the previous value stays a valid upper bound. Arrivals
need a *structural* reset — a node acts on a reset token whether or not it can see a
reason to rise — because a value-driven raise deadlocks at the lower fixed point
for exactly the same lattice reason.

## Considered options

Patching the heuristic was rejected on evidence, not taste. Its escape mechanisms
each fail in a way traceable to the missing invariant: the staleness rule at
`temporal_node.rs:486` and `check_if_missing_ping` produce the oscillation and
starvation recorded in the comments at `:478` and `:480`, and
`check_if_missing_ping` perturbs one neighbour at a time so it cannot detect a rise
that requires several neighbours to rise jointly. The confirmed counterexample is
K₄ minus an edge, where two of the four nodes gain no edge and must still rise;
measured, the heuristic gets 45.9% of node-snapshots wrong on random streams.

Approximation with a proven error bound was also available and was rejected: the
goal is a like-for-like message-count comparison against a correct result.

## Consequences

The savings, not the correctness, are what is at risk. The degenerate absorb test —
never absorb, reset the whole component — *is* the baseline, so exactness is always
reachable and each loosening of the absorb test costs only efficiency. There is no
fallback to full recompute (see the decision on that), so snapshots whose affected
region is large will cost more messages than the baseline, and the measurement is
expected to show it. One inserted edge can tip an entire k-shell, so this is
intrinsic rather than an implementation defect; the claim to make is average-case
savings at exactness, not worst-case.

### Superseded from here: the flood mechanism

Everything below described how the reset was *delivered* — a token flooded outward from the
endpoints of new edges, with an absorb test deciding where it could stop. That mechanism was
replaced by the local reset (see `docs/exact-method.md`, and the amendment at the foot of this
file). The decision recorded above is unchanged; only the delivery is. It is kept because the
counterexamples and the negative result below are still the reasons the design is what it is.

The k-shell absorb test is proven only for a single insertion, so for a batch mixed with
deletions its soundness rests on the growth loop rather than on the theorem. That
division of labour was, at the time, explicit and load-bearing: **the absorb test is allowed to
be optimistic because the growth loop corrects it, which means the growth loop must never
be gated on the same evidence.** Both halves were established by counterexample — a
stale-low boundary announcement deadlocks the loop, and gating the loop's seeding on the
absorb test's own support count starves it. `DIARY.md` records both witnesses.

What makes the optimism safe is a discipline on what the boundary may say while the
region is still growing: a node outside the region announces its **degree**, never its
coreness. `deg(v) ≥ coreness(v)` holds unconditionally, whereas `previous_coreness(v)`
bounds only a node already known to be unaffected — the very thing in dispute. A bound
that cannot be too low cannot pin the region, so the region rises, the growth trigger
fires, and the boundary is pulled in. The region then converges *above* the truth, which
a final tightening pass pays off: once the region stops growing, every node it did not
reach is established as unaffected, so the boundary announces for real and one plain
descent lands on the truth. That final pass is deliberately the *unguarded* descent, so
the proof above applies to it verbatim.

The savings are a function of the shell distribution and of how many arrivals a snapshot
brings, and the spread is wide: measured 80% fewer messages than the baseline on a fixture
with many distinct shells and one arrival per snapshot, and roughly twice the baseline's
messages on a homogeneous random graph where one shell holds 80% of the nodes. Both exact.
The second case is intrinsic rather than an implementation defect — when the disturbed
shell's connected component is the whole graph there is no locality to find, and each
growth round costs a further descent.

The dataset run makes the cost structure legible, and it is sharper than "average-case
savings". On as-733 at interval 7 the exact method is exact — 0 mismatches over 534 502
node-snapshot comparisons — and the per-snapshot columns split cleanly in two:

- **Snapshots with no arrivals cost almost nothing**: 27–133 messages against the
  baseline's ~3800, i.e. 97–99% saved. Departures really are free, exactly as the
  invariant argument predicts, and this is where an incremental method should win.
- **Snapshots with arrivals cost several times the baseline**, because the flood plus one
  descent per growth round adds up to 20-odd iterations where the baseline needs 8.

So the honest claim is not a single savings figure but a conditional one: the method is
cheap in proportion to how much of the graph has genuinely grown, and expensive when a
snapshot's arrivals span shells whose components cover the graph. Which regime a dataset
falls in is decided by the grouping interval as much as by the graph, since the interval
sets how many arrivals land in one snapshot — making the interval an experimental variable
that the savings figure cannot be quoted without.

One negative result worth keeping, because the intuition points the wrong way. Adding the
standard support pruning to the absorb test (a shell-`k` node needs `k + 1` neighbours at
`k` or above to leave the shell) is sound and makes the results *worse* in both regimes.
Absorbing earlier leaves a looser boundary around a smaller region, the region converges
further above the truth, more nodes look as though they rose, and the growth loop drags in
more than the absorptions saved. Locality bought at the boundary is paid for in growth
rounds.

## Amendment, 2026-08-02: the flood was doing no work

The decision this file records — restore `ceiling(v) ≥ coreness(v)` and reuse the baseline's
descent, rather than patch the heuristic — stands and is what makes the method exact. What
changed is the mechanism that restores the invariant.

The flood, the absorb test, the boundary discipline, the growth loop and the tightening pass
have all been removed from the exact path. They are replaced by a **local reset**: every node
independently raises its ceiling to its own degree if its previous answer was below that degree,
and does not otherwise.

The reason is that once the absorb test was stated as "can this node rise at all", the test
became purely local — it reads a node's own degree and its own previous answer, nothing else —
and at that point there was nothing left for a flood to discover. The set it would eventually
settle on could be named for free.

Three claims in the text above no longer describe the code:

- **The division of labour between an optimistic absorb test and a corrective growth loop.**
  Neither exists. Nothing is optimistic and nothing needs correcting, because no node makes a
  decision on another node's behalf.
- **The completeness theorem** (a riser always has a path to an arrival inside the affected
  region) was what licensed a flood to stop early. It is not used. The correctness argument is
  now node-by-node and unconditional: a can-rise node holds its degree and `core ≤ deg`; a
  saturated node holds `prev ≥ deg ≥ core`. It assumes nothing about connectivity, diameter, or
  any other node behaving correctly.
- **The boundary discipline** — outside nodes announcing degrees rather than coreness — was a
  guard on a growing region. There is no growing region, so nothing outside the reset set speaks
  at all, except a node whose neighbour has just arrived and holds nothing for it.

What survives unchanged is the framing: the invariant is the thing being maintained, and the
descent is reused rather than reinvented.

Measured on as-733 at interval 7, the local reset costs 199,327 messages against the flood's
743,964 for the same exact answer — 3.7× cheaper — and the "several times the baseline on
snapshots with arrivals" behaviour described above is gone with it. The conditional-claim
paragraph is still right in spirit, but the numbers in it were measured on the flood and should
not be quoted.

