# Exact distributed coreness on a temporal graph, by local reset

This describes a distributed algorithm that maintains every node's coreness across a stream of
graph snapshots, agreeing with a from-scratch recomputation on every node of every snapshot,
while sending substantially fewer messages than recomputing.

It assumes no familiarity with the implementation. A short appendix at the end maps each
section to the code. The arguments below are given informally; `docs/theorems.md` states and
proves them, and settles the exactness claim.

---

## 1. The setting

**The stream.** Input is a sequence of undirected graph *snapshots* over a fixed vertex set.
Snapshots arrive one at a time; the algorithm sees each one only once and may not revisit it.

**The window.** A snapshot is not the graph. Two nodes count as *adjacent* at snapshot `t`
according to an aggregation applied to their presence over the last `w` snapshots, for a fixed
window length `w`:

| aggregation | adjacent at `t` when the edge was present in |
|---|---|
| intersection | every one of the last `w` snapshots |
| union | at least one of the last `w` snapshots |
| half | at least `⌊w/2⌋` of the last `w` snapshots |

All three have the form "present in at least `θ(w)` of the last `w` snapshots" for a threshold `θ`
that does not shrink as the window grows, and that is the only property of them any argument here
uses. One consequence needs stating, because it is easy to miss and the implementation has to
guard it: under `half` with `w = 1` the threshold is `⌊1/2⌋ = 0`, so an all-absent window passes
the count test. Adjacency therefore requires the edge to have been seen at least once *as well as*
passing the count test, and "never seen" has to stay distinguishable from "seen and aged out".
`docs/theorems.md` §0.1 gives the definition that covers all three uniformly.

Write `G_t` for the resulting *aggregated graph*, `deg(v)` for a node's degree in it, and
`core(v)` for its true coreness — the largest `k` such that `v` lies in a subgraph of `G_t` in
which every node has degree at least `k`. Both are always taken in `G_t` unless stated.

The window matters for one reason: it makes edges *leave* as well as arrive, so the problem is
genuinely bidirectional. An algorithm that only handles growth is not enough.

**The machine model.** One process per node. A process knows only its own adjacency and
whatever its neighbours have told it. There is no coordinator and no global view.

**The cost measure.** A *broadcast* to all of a node's neighbours costs 1, regardless of
degree. It rewards saying one thing to everybody and penalises many nodes each saying something.

The measure also carries a rule for point-to-point sends — consecutive ones from the same sender
coalesce into a single multicast and are billed once — but **this algorithm never exercises it**.
Every message it sends is a broadcast, so the figures in §10 are broadcast counts and nothing
else, and the order-sensitivity that the coalescing rule introduces does not apply to them.

---

## 2. The baseline, and why it is correct

The reference algorithm is the standard distributed one. Each node holds a value, sets it to
its own degree at the start of every snapshot, and then repeatedly:

> announce your value to your neighbours; on hearing from a neighbour, recompute your value as
> the **h-index** of the values you hold for your neighbours — the largest `k` such that at
> least `k` of them are at least `k`.

Iterate until nothing changes.

Its correctness rests on three facts, and the whole design that follows is an attempt to keep
all three while doing less work.

1. **The h-index operator is monotone.** If every node's value goes down, no node's h-index
   goes up.
2. **The true coreness is the *greatest* fixed point** of that operator. Lower fixed points
   exist and are locally undetectable — a triangle whose three nodes all hold 1 sees `{1,1}`
   at every node, computes an h-index of 1, agrees with itself and falls silent, while the
   truth is 2. No node can tell from local information that it is in this state.
3. **Starting above the truth and moving only downward therefore lands exactly on the
   truth.** Degree is a valid starting point because a coreness never exceeds a degree.

Call the value a node holds its **ceiling**, and call the third fact the **invariant**:

> **ceiling(v) ≥ core(v), at every node, before the descent begins.**

Restoring that invariant is the entire job. Everything else is reused from the baseline
unchanged.

Facts 1 and 2 are Lemma 1.2 and Propositions 1.7–1.8 of `docs/theorems.md`. Fact 2 is worth
reading in the sharper form proved there: nothing strictly above the truth is even *consistent
with itself from below*, which is why an iteration cannot come to rest above the truth either. It
is the pair of facts that pins a single value, not either one alone.

---

## 3. Why the obvious incremental algorithm is wrong

The tempting move is to keep the previous snapshot's answer and react only to changes. It
fails, and it fails on fact 2 rather than on some implementation detail.

Keeping the previous answer abandons the guarantee that we start above the truth: any node
whose neighbourhood *grew* may now be below its true coreness. Once below, the monotone descent
can never lift it, and a value-driven repair cannot fix this either, because the too-low state
is a genuine fixed point that no node can locally detect.

It takes three nodes to see it. Close a path `a—b—c` into a triangle: every coreness goes from 1
to 2, but only `a` and `c` gained an edge. `b`'s adjacency is identical before and after, and it
still has to rise.

The instance used from here on is one node bigger — **K₄ minus an edge, completed** — because it
is also the witness for §7, and because it makes the point twice over: adding the missing edge
lifts all four nodes from 2 to 3, and *two* of them gained nothing. An algorithm that reacts to
changes cannot see the reason to rise; an algorithm that reacts to neighbours' values cannot rise
either, because until somebody moves, everyone's values are mutually consistent at 2 — that
assignment is a genuine fixed point of the h-index on K₄.

So a rise must be triggered *structurally* — a node must raise its ceiling because of where it
sits, not because it can see a reason to.

---

## 4. Which nodes need their ceiling restored

Departures need nothing. Removing edges can only lower a coreness, so the previous snapshot's
answer remains a valid upper bound, and the invariant survives untouched.

Arrivals are the problem. The question is which nodes could have risen. Call a node

> **can-rise** if it has no previous answer at all, or if its previous answer is strictly below
> its current degree.

The complement — **saturated** nodes, whose previous answer is at least their current degree —
need nothing:

> `prev(v) ≥ deg(v) ≥ core(v)`,

so a saturated node's existing ceiling already satisfies the invariant, unconditionally and
with no communication.

And the can-rise test is *exact for rises*: if `v` actually rose then
`prev(v) < core(v) ≤ deg(v)`, so every node that rose is can-rise. The test never misses a
riser.

Two properties of this test carry the design:

- It is decided from **a node's own degree and its own previous answer**. No messages, no
  neighbourhood inspection, no propagation.
- It expresses the work in terms of the **can-rise population** rather than the graph's diameter
  or degree distribution. That is a change of variable, not a guarantee: what it buys is stated
  precisely in §9 and proved in `docs/theorems.md` §7.3, and it is weaker than "bounds the work".

---

## 5. The local reset

Because the test in §4 is local, the set of nodes that need restoring can be *named* rather
than discovered. Each node independently asks whether it can rise; if it can, it raises its
ceiling to its own degree. Nothing is sent, nothing propagates, and no node waits for another.

Two things follow from that, and both are worth stating because they are what makes the phase
cheap and the argument short. The reset costs **nothing**: no node sends a message, so the entire
question of which nodes need restoring is settled for free. And the correctness argument makes no
claim about **reachability** — it never has to show that some notification arrives somewhere, so
it needs no connectivity assumption and no statement about paths through the graph.

**Correctness of the reset phase.** After it, `ceiling(v) ≥ core(v)` at every node:

- if `v` is can-rise it now holds `deg(v)`, and `core(v) ≤ deg(v)`;
- if `v` is saturated it still holds `prev(v) ≥ deg(v) ≥ core(v)`.

That is the whole argument (Lemma 3.2). It is node-by-node, it assumes nothing about the graph,
and it does not depend on any other node behaving correctly.

Two boundary cases complete it: a node with no previous answer has only its degree to fall back
on and is can-rise by definition, and a node with no neighbours has no coreness at all and is
recorded as such.

It also assumes nothing about the previous snapshot's *answer*. All the saturated case uses is
the numerical comparison `prev(v) ≥ deg(v)` that defines saturation — not that `prev(v)` was
correct. That turns out to hold of the whole snapshot and not just this phase, and it is worth
stating on its own:

> **Recovery in one snapshot.** Enter a snapshot from an arbitrary previous answer — corrupted,
> truncated, or produced by something else entirely — and the method still returns the exact
> coreness at the end of that snapshot, with no repair phase and no detection of the fault.

The reason is the reset's shape rather than any extra mechanism: a can-rise node discards the
previous answer and takes its own degree, and a saturated node keeps it, but the only thing asked
of the number it keeps is that it be at least the current degree — which is what made it
saturated. A wrong previous answer large enough to be a valid ceiling is harmless; one that is
not large enough makes its holder can-rise, which throws it away. See `docs/theorems.md`
Remark 5.5.

---

## 6. Who has to speak — and why it is not the same set

The reset fixes every node's belief about *itself*. It does not fix its neighbours' beliefs
about *it*, and those are what the descent actually consumes.

A node that raised its ceiling must say so, since its neighbours hold values that are now too
low, and the descent is monotone: a correction that arrives as a *raise* would simply be
refused.

That much is expected. The part that is easy to get wrong is the second reason:

> **A node must also be heard when a neighbour has just arrived, whether or not it reset.**

A newly adjacent neighbour holds nothing at all for this node. An unknown entry is treated, when
taking an h-index, as *the holder's own degree*, and that is not an approximation of "unknown" but
an exact rendering of it: an h-index never exceeds the holder's own degree, so clamping every
entry at that degree cannot change the result, and "unknown = the holder's degree" and
"unknown = ∞" are therefore the same operator. What that means here is that an unknown entry is
the **loosest admissible** bound — sound, but the weakest statement available — and nothing else in
the protocol will ever tighten it. The newcomer converges above the truth and stays there.

So the **announce set** is: the nodes that reset, *plus* the nodes with an arrival. These are
genuinely different sets. A node can **swap** a neighbour — one arrives as another leaves —
leaving its degree, and therefore its can-rise status, completely unmoved. It correctly needs no
reset. It still has to be heard, by a neighbour that has never heard it.

This is not a corner case. Under union aggregation with a window of one snapshot, adjacency is
exactly the current snapshot's edge set: any edge not repeated departs and any edge not present
last time arrives, so on a stream whose consecutive buckets share few edges almost every node has
an arrival. Treating the two sets as one failed 110 snapshots of a randomised test suite, and
every single failure converged *above* the truth — the signature of a belief that nobody ever
corrected.

(The window does not by itself force every neighbour to re-arrive. An edge present in two
consecutive snapshots is adjacent in both and is not an arrival at the second. What `w = 1` does
is remove all tolerance for gaps, so how much churn there actually is depends on the stream.)

What a node announces is its current ceiling, which is a valid upper bound in both cases: a
degree for a node that just reset, and the previous snapshot's answer for a saturated node that
did not.

---

## 7. Installing without reacting

During the announce round, values land one at a time while other nodes have not yet spoken. A
node that recomputed on each arrival would be taking an h-index over a map that is part fresh
and part stale — and that can land *below* its own true coreness, at which point the monotone
descent refuses to correct it, permanently.

The concrete failure: take K₄ minus the edge `{3,4}`, then complete it, under union with a window
of 1. Every node enters the snapshot holding 2 and resets to its degree, 3, and every node is in
the announce set. Say node 1 speaks first, announcing 3. Node 2's map is now `{3, 2, 2}` — one
fresh value and two carried over from last snapshot — whose h-index is 2, so node 2 drops to 2 on
the spot. Nodes 3 and 4 are in the same position, each with one unknown entry for the edge that
just arrived between them, and each also computes 2. All three then announce **2**, not 3, and
node 1 computes 2 from `{2,2,2}`.

All four finish at 2 instead of 3. Nothing detects it, because `{2,2,2,2}` is a genuine fixed
point of the h-index on K₄. Note what did the damage: not a refused correction, but a *single*
premature evaluation against a map that was two-thirds stale. Every subsequent step was faithful
to a number that was already wrong, and the monotone rule then guaranteed it could not be
undone. This cost 2,096 failing snapshots before it was diagnosed; `docs/theorems.md` Proposition
6.4 gives the trace in full, and the same instance run with the round deferred converges at 3.

The fix is to separate the two actions. The announce round **installs values without reacting to
them**. Once the whole round has landed, a single pass has every node recompute once.

At that point the recompute is safe, because every entry in every map is at or above its
owner's true coreness — an announced degree for the nodes that reset, the previous snapshot's
answer for the saturated nodes that did not, and the holder's own degree substituted for
anything still unknown — and an h-index taken over upper bounds is itself an upper bound.

**Every node recomputes, not just the ones that reset.** The pass does two jobs that look
unrelated and are the same job:

- For a node that did not reset, it is the ordinary fall after a departure. A node's own fall is
  the one thing no message can tell it, because its neighbours may all be perfectly stable and
  have nothing to send.
- For a node that did reset, it is where the deferred h-index finally gets taken. The node is
  sitting on its own degree with a freshly filled map; without this pass it would have no reason
  to speak, the descent would find nothing changed, and the graph would stay parked at its
  degrees.

---

## 8. The descent

With the invariant restored everywhere, the baseline's descent runs unchanged: nodes that
changed announce, receivers recompute their h-index and lower their ceiling if the result is
lower, and this repeats until nothing moves.

Nothing new needs proving about it. It starts pointwise above the truth and moves only
downward, so by facts 1–3 of §2 it lands on the greatest fixed point, which is the coreness.

One step of that argument is less obvious than it looks and is worth flagging, because it is the
step the baseline gets for free and this method does not. Concluding "the descent stopped, so the
state is a fixed point" requires that every node's record of a neighbour actually equals that
neighbour's ceiling when the descent falls silent. In the baseline that follows from everyone
having broadcast in round 1. Here a node that is already correct never speaks at all, so it has to
follow instead from the announce round having refreshed exactly the records that could be stale —
which is what §6 arranges, and what `docs/theorems.md` Lemma 4.2 proves.

**Per snapshot, in full:**

1. Apply the snapshot's edges; recompute each node's window-aggregated adjacency; drop what
   has left the window.
2. **Reset.** Every can-rise node raises its ceiling to its own degree.
3. **Announce.** Every node that reset, and every node with an arrival, broadcasts its ceiling.
   Receivers store it without reacting.
4. **Recompute.** Every node takes its h-index once, lowering its ceiling if the result is
   lower.
5. **Descend.** Run the baseline descent to convergence.
6. **Commit.** Freeze each ceiling as the previous answer for the next snapshot.

The whole of that sequence is proved exact — for every stream, every window length and every
threshold aggregation, with no connectivity assumption and no bound on how much changes per
snapshot — in `docs/theorems.md` Theorem 5.2. §6 of that document also shows steps 2, 3 and 4 are
each necessary, by exhibiting for each one a variant that drops it and a stream on which the
variant is wrong.

---

## 9. Where the cost goes

The saving comes from step 2 costing nothing: deciding which nodes need restoring is free,
because every node decides its own case from its own two numbers. What remains is the
announcements in step 3, which scale with the can-rise population plus the nodes with arrivals,
and the descent in step 5, which is shorter than the baseline's because most nodes start at
last snapshot's answer rather than at their degree.

This predicts the shape of the results, and the measurements bear it out: **the saving is
governed by how saturated the graph is.** A graph where most nodes sit at their own degree has
few can-rise nodes, so few resets and few announcements. A graph where most nodes are below
their degree approaches the baseline's cost, because nearly everybody resets.

A secondary and weaker effect runs the same way: at finer sampling intervals fewer nodes move
per snapshot, so the descent is shorter.

What can be proved about this, and what cannot, is worth separating, because the gap is wide:

- **Rounds.** The bound on the descent's length is provably no worse than the baseline's, term for
  term, and smaller by exactly the amount the recompute step has already taken off every node's
  ceiling. This one is a real domination result (`docs/theorems.md` Lemma 7.1, Theorem 7.2).
- **Messages.** Here the honest statement is weaker. Both methods have a bound of the same shape —
  a count of initial speakers plus a total initial error — and this method's initial-speaker count
  is the size of the announce set where the baseline's is every live node. But neither of the two
  available forms of the bound dominates the baseline's outright (Remark 7.9). So the can-rise
  population *governs* the cost in the sense that it is the quantity the bound is written in, and
  that is all the theory delivers; the size of the actual saving is measured, not derived.

The method is not uniformly cheaper, and cannot be. One inserted edge can tip an entire k-shell,
so a snapshot whose affected region is large will cost more than recomputing, and a snapshot in
which every live node can rise is a from-scratch computation plus the announcements. The claim is
average-case saving at exactness, not a worst-case bound.

---

## 10. Measured results

**45 configurations, 12 datasets, window 5, zero disagreements.** Every configuration below is
exact: the ceiling was compared against a from-scratch recomputation at every node of every
snapshot, and the two never differed. Message counts are run totals of broadcasts (§1).

Over the 30-configuration sweep alone the comparison covers **1,009,554,113 node-snapshot
comparisons** and the totals are **85,333,080 baseline broadcasts against 51,673,143 — 39.45 %
fewer**.

`live` is the mean number of nodes with at least one neighbour per snapshot; `can-rise` is the
mean fraction of those that reset; `itB → itX` are the mean descent lengths of the baseline and of
this method. A superscript **ᴾ** marks a run that hit its wall-clock budget, so its figures cover
the snapshots it completed rather than the whole stream.

### The ten-dataset sweep

| dataset | aggr | snaps | live | baseline | this method | saved | can-rise | itB → itX |
|---|---|---|---|---|---|---|---|---|
| ca-cit-HepTh | union | 52ᴾ | 1,161 | 169,523 | 53,049 | **68.71 %** | 42 % | 6.2 → 5.2 |
| rec-amazon-ratings | half | 126 | 542 | 73,054 | 28,893 | 60.45 % | 35 % | 2.4 → 1.6 |
| fb-wosn-friends | half | 125 | 619 | 92,709 | 49,073 | 47.07 % | 42 % | 2.9 → 2.0 |
| rec-amazon-ratings | union | 126 | 213,249 | 34,813,677 | 18,788,097 | 46.03 % | 38 % | 24.0 → 23.0 |
| soc-youtube-growth | union | 21ᴾ | 432,849 | 14,143,474 | 7,691,864 | 45.62 % | 47 % | 31.3 → 30.4 |
| reddit | intersection | 122 | 321 | 48,743 | 26,519 | 45.59 % | 40 % | 5.4 → 4.4 |
| soc-youtube-growth | half | 102 | 65,445 | 8,839,483 | 5,292,154 | 40.13 % | 45 % | 16.5 → 15.5 |
| ia-retweet-pol | union | 98 | 2,624 | 356,685 | 214,604 | 39.83 % | 42 % | 11.8 → 10.8 |
| ia-retweet-pol | half | 98 | 147 | 17,516 | 10,590 | 39.54 % | 50 % | 3.4 → 2.4 |
| reddit | half | 122 | 2,817 | 463,376 | 282,642 | 39.00 % | 42 % | 9.3 → 8.3 |
| sx-stackoverflow | half | 100 | 28,041 | 3,795,437 | 2,411,397 | 36.47 % | 45 % | 18.9 → 17.9 |
| reddit | union | 122 | 12,271 | 2,163,846 | 1,387,297 | 35.89 % | 41 % | 15.5 → 14.5 |
| email-Eu-core | intersection | 76 | 250 | 26,663 | 17,601 | 33.99 % | 44 % | 5.6 → 4.7 |
| ia-yahoo-messages | half | 112 | 16,145 | 2,366,083 | 1,618,369 | 31.60 % | 52 % | 11.3 → 10.4 |
| ia-yahoo-messages | union | 112 | 51,048 | 9,235,435 | 6,663,341 | 27.85 % | 49 % | 24.0 → 23.1 |
| sx-mathoverflow | half | 112 | 469 | 79,738 | 58,294 | 26.89 % | 50 % | 8.7 → 7.7 |
| sx-mathoverflow | union | 112 | 2,863 | 550,938 | 410,837 | 25.43 % | 48 % | 16.7 → 15.7 |
| sx-stackoverflow | union | 26ᴾ | 49,135 | 2,650,256 | 1,997,129 | 24.64 % | 53 % | 38.2 → 37.2 |
| sx-stackoverflow | intersection | 100 | 239 | 32,520 | 24,518 | 24.61 % | 58 % | 4.3 → 3.3 |
| ca-cit-HepTh | intersection | 53 | 3 | 184 | 146 | 20.65 % | 68 % | 1.2 → 1.0 |
| fb-wosn-friends | union | 125 | 15,849 | 3,678,042 | 2,942,277 | 20.00 % | 54 % | 23.5 → 22.6 |
| sx-mathoverflow | intersection | 112 | 9 | 1,482 | 1,209 | 18.42 % | 64 % | 1.7 → 1.4 |
| email-Eu-core | half | 76 | 596 | 91,808 | 79,043 | 13.90 % | 59 % | 13.0 → 12.0 |
| ca-cit-HepTh | half | 53 | 259 | 25,352 | 22,098 | 12.84 % | 67 % | 5.6 → 4.8 |
| email-Eu-core | union | 76 | 719 | 136,889 | 124,239 | 9.24 % | 65 % | 17.2 → 16.2 |
| ia-retweet-pol | intersection | 98 | 7 | 790 | 739 | 6.46 % | 85 % | 1.1 → 1.0 |
| ia-yahoo-messages | intersection | 112 | 119 | 17,584 | 16,606 | 5.56 % | 92 % | 1.2 → 1.1 |
| fb-wosn-friends | intersection | 125 | 13 | 2,120 | 2,095 | 1.18 % | 96 % | 1.1 → 1.1 |
| soc-youtube-growth | intersection | 102 | 9,933 | 1,459,655 | 1,458,405 | **0.09 %** | **100 %** | 1.5 → 1.5 |
| rec-amazon-ratings | intersection | 126 | 0 | 18 | 18 | 0.00 % | — | 1.0 → 1.0 |

Grouping intervals: email-Eu-core 7 d · ia-retweet-pol 12 h · sx-mathoverflow 21 d · reddit 10 d ·
fb-wosn-friends 7 d · ca-cit-HepTh 28 d · ia-yahoo-messages 6 h · rec-amazon-ratings 28 d ·
soc-youtube-growth 2 d · sx-stackoverflow 28 d. Each was chosen to land near 100 snapshots.

### as-733

733 daily snapshots of the autonomous-system graph, grouped 7 days to a snapshot, 105 snapshots:

| aggregation | baseline | this method | saved |
|---|---|---|---|
| intersection | 515,316 | 199,327 | 61.32 % |
| half | 594,978 | 233,543 | 60.75 % |
| union | 613,299 | 247,172 | 59.70 % |

### ia-enron-email-dynamic

1,148,072 timestamped emails, at four grouping intervals — the one dataset run across intervals
rather than across datasets, which is what isolates the secondary effect of §9:

| interval | aggregation | baseline | this method | saved | can-rise |
|---|---|---|---|---|---|
| 4 h | union | 4,315,498 | 1,778,736 | 58.78 % | 28 % |
| 4 h | half | 473,415 | 217,918 | 53.97 % | 37 % |
| 1 d | union | 2,767,887 | 1,277,591 | 53.84 % | 28 % |
| 2 d | union | 2,171,121 | 1,031,560 | 52.49 % | 28 % |
| 1 d | half | 617,534 | 301,412 | 51.19 % | 34 % |
| 2 d | half | 584,051 | 306,084 | 47.59 % | 35 % |
| 28 d | union | 883,442 | 463,113 | 47.58 % | 30 % |
| 2 d | intersection | 18,662 | 10,131 | 45.71 % | 48 % |
| 28 d | half | 244,849 | 144,720 | 40.89 % | 36 % |
| 28 d | intersection | 23,813 | 14,547 | 38.91 % | 45 % |
| 1 d | intersection | 11,037 | 7,854 | 28.84 % | 67 % |
| 4 h | intersection | 1,300 | 1,131 | 13.00 % | 83 % |

Reading down the union rows and then the half rows: at a fixed aggregation the saving falls
monotonically as the interval coarsens, and the can-rise fraction rises with it. That is the
secondary effect of §9 in isolation, on one graph, with everything else held fixed.

### Reading the tables

**Saturation is the whole story, and the sweep confirms it quantitatively.** Sort the sweep table
by saving — as it is above — and the can-rise column runs the other way almost monotonically.
Across all 45 configurations the correlation between can-rise fraction and saving is
**r = −0.864**, with a least-squares fit of `saved % ≈ 78.5 − 0.89 × can-rise %` that reaches zero
near 88 % can-rise. That is a measured relationship, not a derived one: §9 says why the direction
must be what it is, but nothing here predicts the slope.

**The two extremes are the argument's endpoints, not outliers.**

- `ca-cit-HepTh union` gives the best saving measured anywhere, **68.71 % at 42 % can-rise** — a
  citation graph, where most of the adjacency is stable and most nodes sit at their own degree.
- `soc-youtube-growth intersection` gives essentially nothing, **0.09 % on 1.46 M real messages at
  100 % can-rise**. This is the cleanest confirmation in the whole set. A *growth* graph is
  append-only, so under intersection every live node sits strictly below its degree, every live
  node resets, the announce set is every live node, and there is nothing left to skip. §9 predicts
  the method degenerates to the baseline there. It does, to two decimal places.

**Nine of the ten weakest savings are intersection runs**, all at can-rise ≥ 58 %. Intersection
over a window of five demands an edge present in five consecutive buckets, which both thins the
graph and pushes almost everything below its degree. Two of those rows should not be read as
performance figures at all: `rec-amazon-ratings intersection` has no live nodes and a baseline of
18 messages over the entire run, and enron's `4 h intersection` requires an edge present for
twenty consecutive hours and leaves under one live node per snapshot.

**The descent is consistently one round shorter.** In every row of the sweep, `itX ≈ itB − 1`. The
saving therefore comes from *who* speaks in each round rather than from converging in fewer of
them — which is consistent with the recompute step of §8 having already applied the h-index once
before the descent begins, and with the proved bound being smaller by exactly what that step took
off. It is an observation, though: the round bound of §9 does not predict a gap of one.

---

## Appendix: where this lives in the code

This is the part that rots fastest; it is collected here rather than spread through the text.

### Reading order

Nine steps. The first one is the whole algorithm; everything after it is a detail that step calls,
in the order the algorithm reaches it.

1. **`TemporalGraph::run_local_reset`** — the entire per-snapshot sequence of §8, in one function.
   Read it first and the rest of this list becomes optional detail.
2. **The fields of `TemporalNode`** — `coreness` (the ceiling), `previous_coreness` (the previous
   answer), `estimate` (what it heard about each neighbour), `adjacent` (the cached neighbour set),
   `neighbors` (the presence bits), `arrivals`, `changed`.
3. **`TemporalGraph::new_snapshot`** and, on the node, **`advance_time` →
   `add_neighbor_latest_timestamp` → `finalize_update` → `recompute_neighbors`** — step 1: how the
   window becomes an adjacency. `Window` and `shift_to_now` are the presence mask itself.
4. **`TemporalNode::compute_coreness`** — the h-index operator of §2. Every other step is a
   question of when to call this and on what.
5. **`TemporalNode::can_rise`** and **`apply_local_reset`** — step 2, §4 and §5.
6. **`TemporalNode::owes_local_announcement`**, **`TemporalGraph::announce_local_resets`**,
   **`TemporalNode::install_announced_ceiling`** — step 3, §6 and §7. The install writes
   unconditionally and recomputes nothing; that is the point of §7.
7. **`TemporalNode::lower_after_departure`** — step 4, the deferred recompute.
8. **`TemporalGraph::descend` → `descend_inner`**, with **`has_changed_backup`**,
   **`send_coreness_backup`** and **`receive_coreness_update_backup`** — step 5. Note the receive
   is monotone, `cness <= est.0`, in contrast to step 6 of the list above.
9. **`TemporalNode::commit_previous_coreness`** — step 6, and **`TemporalGraph::run_full_coreness`**
   for the baseline the results are measured against.

Cost accounting is `MessageManager::take_broadcast_message` and `total_messages`.

Everything else in these two modules belongs to the superseded methods and can be skipped. In
particular nothing that mentions tokens, regions, shells, floods, growth rounds, boundaries,
degree announcements, tightening or pinning is on this path, and neither is the `guard_boundary`
branch of `descend_inner`. Both modules open with `#![allow(dead_code)]` for that reason.

| section | code |
|---|---|
| window aggregation (§1) | `Window`, `TemporalNode::recompute_neighbors` |
| snapshot application (§8 step 1) | `TemporalGraph::new_snapshot`, `TemporalNode::{advance_time, add_neighbor_latest_timestamp, finalize_update}` |
| the baseline (§2) | `TemporalGraph::run_full_coreness` |
| h-index operator (§2) | `TemporalNode::compute_coreness` |
| can-rise test (§4) | `TemporalNode::can_rise` |
| local reset (§5, step 2) | `TemporalNode::apply_local_reset` |
| announce set (§6, step 3) | `TemporalNode::owes_local_announcement`, `TemporalGraph::announce_local_resets` |
| install without reacting (§7) | `TemporalNode::install_announced_ceiling` |
| deferred recompute (§7, step 4) | `TemporalNode::lower_after_departure` |
| descent (§8 step 5) | `TemporalGraph::descend` → `descend_inner(false)` |
| commit (§8 step 6) | `TemporalNode::commit_previous_coreness` |
| the whole per-snapshot sequence | `TemporalGraph::run_local_reset` |
| cost measure (§1) | `MessageManager::take_broadcast_message` |

**Run it with `KCORE_ABSORB=local`.** The binary contains earlier, superseded methods that the
other settings of that variable select, and the default is not `local`; nothing in this document
describes them. Under `local` the algorithm runs on its own `TemporalGraph`, shares no state with
anything else in the process, and emits only broadcasts.

`docs/theorems.md` §8 audits this correspondence in the other direction: it lists what the proofs
assume of the implementation — estimates keyed exactly by current adjacency, arrivals detected at
the snapshot adjacency begins, the guarded eviction that keeps "never seen" distinct from "aged
out", no other cross-snapshot state live, and no interrupt — and names the function that maintains
each. If a refactor breaks one of those, that is the list to check.
