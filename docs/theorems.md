# Theorems and proofs

Theoretical results for the exact method: the local-reset algorithm that maintains coreness
across a stream of window-aggregated snapshots. Statements and proofs only; the algorithm is
described informally in `docs/exact-method.md`, the vocabulary is fixed in `CONTEXT.md`, and the
correspondence with the implementation is in §8.

References to *the paper* are to Montresor, De Pellegrini and Miorandi, *Distributed k-Core
Decomposition* (arXiv:1103.5320v2), whose results hold for a static graph. Where one of them is
used here it is restated in this document's notation and its transplant to the temporal setting
is justified explicitly. Where a transplant fails, that is said rather than glossed.

---

## 0. Setting, notation, hypotheses

### 0.1 The stream and the aggregated graph

A **stream** is a finite sequence of snapshots indexed by `t = 1, 2, …`. Each snapshot supplies a
set of node pairs. Adjacency at snapshot `t` is not that set: it is decided by an aggregation
over a sliding window of the last `w` snapshots, `w ≥ 1` fixed.

For an ordered pair `(v, u)` write `b_t(v, u) ∈ {0,1}^{w_t}` for the **presence bits** — bit `i`
is 1 iff the pair appeared in the snapshot `t − i` — where the **window length** is
`w_t = min(w, t)`. Presence is symmetric by construction, so `b_t(v,u) = b_t(u,v)`.

**Definition 0.1 (threshold aggregation).** An aggregation is a **threshold aggregation** if
there is a function `θ : ℕ → ℕ`, non-decreasing, such that a pair counts as adjacent at `t`
exactly when

> the pair has appeared in at least one snapshot `≤ t`, **and** `|b_t(v,u)| ≥ θ(w_t)`,

where `|·|` is the number of 1 bits.

The second conjunct is the aggregation proper. The first is not redundant: `θ(w_t) = 0` is
permitted, and then an all-absent window satisfies the second conjunct, so without the first a
pair that has never appeared would count as adjacent. The three aggregations in use are
threshold aggregations:

| aggregation | adjacent when | `θ(w)` |
|---|---|---|
| intersection | present in every snapshot of the window | `w` |
| union | present in at least one snapshot of the window | `1` |
| half | present in at least `⌊w/2⌋` snapshots of the window | `⌊w/2⌋` |

each `θ` non-decreasing. Only `half` attains `θ(w) = 0`, at `w = 1`.

Write `G_t = (V, E_t)` for the resulting undirected **aggregated graph**, `N_t(v)` for the
neighbours of `v` in it, `deg_t(v) = |N_t(v)|`, and `core_t(v)` for the true coreness of `v` in
`G_t` — the largest `k` such that `v` belongs to a subgraph of `G_t` of minimum degree `≥ k`. A
node is **live** at `t` if `deg_t(v) ≥ 1`; write `W_t` for the live nodes, `n_t = |W_t|`,
`Δ_t` and `δ_t` for the maximum and minimum degree over `W_t`, and `M_t = |E_t|`.

`v` **arrives** at `u` at snapshot `t` if `v ∈ N_t(u)` and `v ∉ N_{t-1}(u)`; write `Arr_t(u)` for
the set of such `v`, taking `N_0(u) = ∅`.

### 0.2 Distributed state

One process per node. Node `v` holds:

- a **ceiling** `c(v) ∈ {⊥} ∪ ℕ_{≥1}`, its current upper bound on its own coreness. `⊥` denotes
  "no value";
- a **previous ceiling** `prev(v) ∈ {⊥} ∪ ℕ_{≥1}`, the ceiling frozen at the end of snapshot
  `t − 1`;
- an **estimate map** `x_v : N_t(v) → {⊤} ∪ ℕ_{≥1}`, one entry per current neighbour, holding
  what `v` last heard about that neighbour's ceiling. `⊤` denotes "not known";
- a flag `changed(v) ∈ {true, false}`.

A process reads only its own state and messages sent to it. There is no coordinator.

**Definition 0.2 (h-index operator).** For a value assignment `y` on `N_t(v)`,

> `H_v(y) = max { k ≥ 1 : |{ u ∈ N_t(v) : y(u) ≥ k }| ≥ k }`,

and `H_v(y) = ⊥` when no `k ≥ 1` qualifies. Entries equal to `⊤` are read as `deg_t(v)`.
Comparisons treat `⊥` as `0` and `⊤` as `+∞` unless stated otherwise.

### 0.3 The cost measure

A **broadcast** — one node sending one value to all of its current neighbours — costs 1,
independently of degree. The algorithm below sends nothing else, so the cost of a snapshot is
the number of broadcasts performed during it. Where the paper's per-link counting is followed
(§7.3) the quantity counted is instead the number of **deliveries**, one per recipient.

### 0.4 The algorithm

Per snapshot `t`, in order:

> **S1 — Apply.** Compute `G_t`. For each `v`: if `deg_t(v) = 0` set `c(v) := ⊥` and
> `changed(v) := false`; otherwise, if `c(v) = ⊥`, set `c(v) := deg_t(v)` and
> `changed(v) := true`. Restrict `x_v` to `N_t(v)`, discarding entries for departed neighbours;
> for each `u ∈ Arr_t(v)` create `x_v(u) := ⊤`.
>
> **S2 — Reset.** Call `v` **can-rise** if `prev(v) = ⊥` or `prev(v) < deg_t(v)`, and
> **saturated** otherwise. For each live can-rise `v`: `c(v) := deg_t(v)`, `changed(v) := true`.
>
> **S3 — Announce.** Let `A_t = { v live : v can-rise } ∪ { v live : Arr_t(v) ≠ ∅ }`. Each
> `v ∈ A_t` broadcasts `c(v)`; every `u ∈ N_t(v)` sets `x_u(v) := c(v)` **unconditionally and
> without recomputing anything**. Each announcer sets `changed(v) := false`.
>
> **S4 — Recompute.** For each `v` with `c(v) ≠ ⊥`: let `r = H_v(x_v)`; if `r < c(v)` then
> `c(v) := r` and `changed(v) := true`.
>
> **S5 — Descend.** Repeat rounds until no node has `changed` set. In a round: every `v` with
> `changed(v)` broadcasts `c(v)` and sets `changed(v) := false`; on delivery of `c(v)` at
> `u ∈ N_t(v)`, `u` sets `x_u(v) := min(x_u(v), c(v))`, computes `r = H_u(x_u)`, and if
> `r < c(u)` sets `c(u) := r` and `changed(u) := true`.
>
> **S6 — Commit.** `prev(v) := c(v)` for every `v`.

Write `c^res(v)` for the ceiling after S2, `c⁰(v)` for the ceiling after S4 (the ceiling
entering the descent), and `c*(v)` for the ceiling when S5 terminates. Write
`L_t = { v : S4 lowered c(v) }`.

### 0.5 Standing hypotheses

- **(H1)** The aggregation is a threshold aggregation (Definition 0.1).
- **(H2)** `x_v` is keyed exactly by `N_t(v)` from the end of S1 to the end of S5.
- **(H3)** Every broadcast is delivered to every current neighbour before the phase that sent it
  ends; the run is not truncated.
- **(H4)** No state other than `prev` and `x` crosses a snapshot boundary.

§8 discharges each of these against the implementation.

---

## 1. The h-index operator

**Lemma 1.1 (the h-index is bounded by the degree).** `H_v(y) ≤ deg_t(v)` for every `y`.

*Proof.* If `H_v(y) = k ≥ 1` then at least `k` elements of `N_t(v)` satisfy `y(u) ≥ k`, so
`k ≤ |N_t(v)| = deg_t(v)`. If `H_v(y) = ⊥` the claim is `0 ≤ deg_t(v)`. ∎

**Lemma 1.2 (monotonicity).** If `y ≤ y'` pointwise then `H_v(y) ≤ H_v(y')`.

*Proof.* For every `k`, `{u : y(u) ≥ k} ⊆ {u : y'(u) ≥ k}`, so every `k` admissible for `y` is
admissible for `y'`. ∎

**Lemma 1.3 (degree substitution).** Let `y ∧ d` denote `y` with every entry replaced by
`min(y(u), deg_t(v))`. Then `H_v(y) = H_v(y ∧ d)`.

*Proof.* Let `D = deg_t(v)`. For `k ≤ D` and any `u`, `y(u) ≥ k` iff `min(y(u), D) ≥ k`, so
`{u : y(u) ≥ k}` and `{u : (y ∧ d)(u) ≥ k}` coincide, hence the same `k ≤ D` are admissible for
both. By Lemma 1.1 neither operator returns a value exceeding `D`, so no `k > D` is admissible
for either. ∎

**Corollary 1.4.** Reading `⊤` as `+∞` and reading `⊤` as `deg_t(v)` define the same operator
`H_v`. Consequently "not known" may be treated as an unconstrained upper bound without
weakening any statement below, and the implementation's substitution of the holder's own degree
for an unknown entry is not an approximation but the same function.

**Lemma 1.5 (no spurious `⊥`).** If every entry of `y` is `⊤` or `≥ 1`, then `H_v(y) = ⊥` if and
only if `deg_t(v) = 0`.

*Proof.* If `deg_t(v) = 0` the defining set is empty for every `k ≥ 1`. If `deg_t(v) ≥ 1` then
some `u ∈ N_t(v)` exists with `y(u) ≥ 1` (an entry `⊤` is read as `deg_t(v) ≥ 1`), so `k = 1` is
admissible. ∎

**Lemma 1.6 (values are `⊤` or `≥ 1`).** From the end of S1 to the end of S5, every `c(v)` is `⊥`
or `≥ 1`, every `x_v(u)` is `⊤` or `≥ 1`, and `c(v) = ⊥` if and only if `deg_t(v) = 0`.

*Proof.* Induction over the writes. S1 assigns `⊥` exactly to the nodes with `deg_t(v) = 0`, and
`deg_t(v) ≥ 1` to a live node that had none, which is `≥ 1`. S2 assigns `deg_t(v) ≥ 1`. S3
installs an announced ceiling; only nodes in `A_t` announce and every such node is live, so by
the previous two sentences its ceiling is `≥ 1`. S4 and S5 assign `H_v(x_v)`, which for a live
`v` is `≥ 1` by Lemma 1.5 and the induction hypothesis, and they only assign it when it is
strictly smaller than the current ceiling, hence never `⊥` for a live node. New entries created
in S1 are `⊤`. Departed neighbours are removed, not zeroed. ∎

Lemma 1.6 is what makes the two sentinels safe to overload: `⊥` occurs only on isolated nodes,
which have no neighbours and therefore never appear in any `x_v`.

### 1.1 The fixed points of `H`

**Proposition 1.7 (locality; the paper, Theorem 1).** For every `v` live at `t`,
`core_t(v) = H_v(core_t)`, where `core_t` is the assignment `u ↦ core_t(u)`.

*Proof.* This is Theorem 1 of the paper, whose statement — `k(v) = k` iff `v` has at least `k`
neighbours of coreness `≥ k` and not `k+1` neighbours of coreness `≥ k+1` — is Definition 0.2
applied to `core_t`. It is a statement about a single fixed undirected graph and involves no
algorithm, no initialisation and no communication, so it applies verbatim to each `G_t`. ∎

**Proposition 1.8 (everything consistent from below is below the truth).** Let `c` assign to each
live `v` a value `c(v) ≥ 1` with

> `c(v) ≤ H_v(c)`  for all live `v`.

Then `c(v) ≤ core_t(v)` for every live `v`.

*Proof.* Fix a live `v` and let `k = c(v) ≥ 1`. Put `S = { u ∈ W_t : c(u) ≥ k }`; `v ∈ S`. Let
`u ∈ S`. Then `H_u(c) ≥ c(u) ≥ k`, so by Definition 0.2 there is some `k' ≥ k` with at least `k'`
neighbours `z ∈ N_t(u)` satisfying `c(z) ≥ k'`. Each such `z` has `c(z) ≥ k' ≥ k ≥ 1`, so `z` is
live and `z ∈ S`; hence `u` has at least `k' ≥ k` neighbours in `S`. So the subgraph of `G_t`
induced by `S` has minimum degree `≥ k` and contains `v`, whence `core_t(v) ≥ k = c(v)`. ∎

**Corollary 1.9.** `core_t` is the greatest fixed point of `H` on the live nodes, and indeed the
greatest assignment satisfying `c ≤ H(c)`.

The weaker hypothesis is worth having: the terminal state of the algorithm is reached by nodes
that only ever *lower* their ceilings towards their own h-index, so what the descent establishes
directly is `c ≤ H(c)`, not equality. Proposition 1.8 is stated to consume exactly that.

Propositions 1.7 and 1.8 are the two halves the rest of the document leans on, and they pull in
opposite directions. 1.7 says the truth *is* consistent with itself, so an iteration starting
above the truth can never be pushed below it. 1.8 says nothing strictly above the truth is
consistent with itself from below, so an iteration cannot come to rest above it either. Neither
alone gives exactness; together they pin a single value.

---

## 2. The window

**Lemma 2.1 (arrivals occur only at a snapshot of presence).** Under (H1), if `u ∈ N_t(v)` and
the pair `(v,u)` did not appear in snapshot `t`, then `u ∈ N_{t-1}(v)`.

*Proof.* Write `p = |b_t(v,u)|` and `p' = |b_{t-1}(v,u)|`. The pair did not appear at `t`, so
`b_t(v,u)` is `b_{t-1}(v,u)` shifted by one position, which can only remove 1 bits: `p ≤ p'`.
Window lengths satisfy `w_{t-1} ≤ w_t`, so `θ(w_{t-1}) ≤ θ(w_t)` because `θ` is non-decreasing.
From `u ∈ N_t(v)` we have `p ≥ θ(w_t)`, hence

> `p' ≥ p ≥ θ(w_t) ≥ θ(w_{t-1})`.

The pair has appeared in some snapshot `≤ t`, and not at `t`, so it has appeared in some snapshot
`≤ t − 1`. Both conjuncts of Definition 0.1 hold at `t − 1`, so `u ∈ N_{t-1}(v)`. ∎

**Corollary 2.2.** If `u ∈ Arr_t(v)` then the pair `(v,u)` appeared in snapshot `t`.

**Corollary 2.3 (arrivals are mutual).** `u ∈ Arr_t(v)` if and only if `v ∈ Arr_t(u)`.

*Proof.* `b_t(v,u) = b_t(u,v)` and `w_t` is global, so Definition 0.1 gives `u ∈ N_t(v)` iff
`v ∈ N_t(u)`, at every `t`. Arrival is defined from adjacency at `t` and `t − 1` alone. ∎

Corollary 2.3 is used only once, in Lemma 4.2, and it is where the argument would break under an
aggregation that could see an edge from one end and not the other.

Lemma 2.1 fails without monotonicity of `θ`: a `θ` that decreased with the window length could
make a pair adjacent at `t` on the strength of a longer window alone, with no presence at `t`
and no adjacency at `t − 1`, and nothing in the algorithm would notice the arrival.

---

## 3. The reset

**Lemma 3.1 (can-rise is exact for rises).** Let `v` be live at `t` with `prev(v) ≠ ⊥` and
`prev(v) < core_t(v)`. Then `v` is can-rise.

*Proof.* `core_t(v) ≤ deg_t(v)`, since a subgraph of minimum degree `k` containing `v` gives `v`
at least `k` neighbours. So `prev(v) < core_t(v) ≤ deg_t(v)`. ∎

The contrapositive is the form used below: a saturated node satisfies
`prev(v) ≥ deg_t(v) ≥ core_t(v)`, so its stored ceiling already bounds its coreness, whatever
that coreness has become.

**Lemma 3.2 (the reset restores the ceiling invariant).** After S2, `c(v) ≥ core_t(v)` for every
live `v`.

*Proof.* Two cases. If `v` is can-rise, S2 sets `c(v) = deg_t(v) ≥ core_t(v)`. If `v` is
saturated then `prev(v) ≠ ⊥`, so S1 did not overwrite its ceiling and S2 did not touch it; by
(H4) it still holds the value committed at the end of `t − 1`, namely `prev(v)`, and saturation
gives `prev(v) ≥ deg_t(v) ≥ core_t(v)`. ∎

**Remark 3.3.** The proof of Lemma 3.2 uses no property of `prev` beyond the numerical
comparison `prev(v) ≥ deg_t(v)` that defines saturation. In particular it does **not** assume
that `prev(v)` was the correct coreness at `t − 1`. The reset phase is therefore sound with
respect to an arbitrary previous state. The same turns out to be true of the whole snapshot; see
Remark 5.5.

**Remark 3.4.** Lemma 3.2 is node-local: the case analysis for `v` refers only to `prev(v)`,
`deg_t(v)` and `core_t(v)`. No node's conclusion depends on another node behaving correctly, and
nothing is transmitted. This is the property that replaces the reachability argument a
propagating reset would require.

---

## 4. The announce round

Two invariants govern the estimate maps. The first is about agreement between a node's ceiling
and its neighbours' record of it; the second is about soundness of that record. They are proved
separately because they hold over different intervals, and that difference is the reason S3 and
S4 are distinct phases.

**Lemma 4.1 (ordering).** From the end of S3 to the end of S5, no ceiling increases.

*Proof.* S4 and S5 assign to `c(v)` only values strictly smaller than the current one. S1, S2 and
S3 have ended. ∎

**Lemma 4.2 (agreement modulo a pending announcement).** Assume that at the end of snapshot
`t − 1` every adjacent pair satisfied `x_v(u) = c(u)`. Then from the end of S3 of snapshot `t` to
the end of S5, every adjacent pair `(v, u)` satisfies

> `x_v(u) ≥ c(u)`,  with equality unless `changed(u) = true`.

*Proof.* First at the end of S3, by cases on `u`.

- `u ∈ A_t`. Then `u` broadcast `c(u)` and every neighbour installed it unconditionally, so
  `x_v(u) = c(u)`; `u` then set `changed(u) := false`. Equality holds.
- `u ∉ A_t`. Then `u` is saturated and `Arr_t(u) = ∅`. By Corollary 2.3, `v ∉ Arr_t(u)` implies
  `u ∉ Arr_t(v)`, so the pair was adjacent at `t − 1` and S1 neither created nor discarded
  `x_v(u)`. Being saturated, `u` has `prev(u) ≠ ⊥`, so S1 and S2 left `c(u)` at the value
  committed at the end of `t − 1`. By assumption `x_v(u)` equals that value. Equality holds.
  Whether `changed(u)` is set is immaterial.

So equality holds for every adjacent pair at the end of S3. Now the two clauses are preserved by
every subsequent write.

- A write to `c(u)` in S4 or S5 lowers it and sets `changed(u) := true`. The inequality is
  preserved because the left side is unchanged and the right side decreased; the equality clause
  is vacated, correctly, by the flag.
- A broadcast by `u` in S5 sets `x_v(u) := min(x_v(u), c(u))` at every neighbour and clears
  `changed(u)`. By the inequality clause `x_v(u) ≥ c(u)`, so the minimum is `c(u)` and equality
  is restored — the monotone install never refuses a value `u` actually holds.
- No other write touches `x_v(u)` or `c(u)`: S5 installs at `u`'s neighbours only values
  broadcast by `u`, and by (H2) no entry is created or destroyed after S1.

Both clauses therefore hold from the end of S3 to the end of S5. ∎

**Lemma 4.3 (estimate soundness at the end of S3).** Under the assumption of Lemma 4.2, at the
end of S3 every adjacent pair satisfies `x_v(u) ≥ core_t(u)`.

*Proof.* By cases on `u`.

- (a) `u ∈ A_t`: then `x_v(u) = c(u)` by Lemma 4.2, and `c(u) ≥ core_t(u)` by Lemma 3.2, since
  S3 does not alter the announcer's own ceiling.
- (b) `x_v(u) = ⊤`: immediate, `⊤` being read as `+∞` (Corollary 1.4).
- (c) `u ∉ A_t` and `x_v(u) ≠ ⊤`: as in Lemma 4.2, `u` is saturated and `x_v(u) = c(u) = prev(u)`,
  and saturation gives `prev(u) ≥ deg_t(u) ≥ core_t(u)`. ∎

Note which hypothesis this does *not* use. Case (c) needs `prev(u)` to be numerically at least
`deg_t(u)` — the definition of saturation — and nothing more; it does not need `prev(u)` to have
been the correct coreness at `t − 1`. See Remark 5.5.

**Lemma 4.4 (the deferral interval).** Between the first write of S2 and the end of S3, the
conclusion of Lemma 4.3 may fail.

*Proof.* Let `u` be can-rise with `core_{t-1}(u) < core_t(u)`, and let `v` be a neighbour of `u`
with `u ∉ Arr_t(v)`, so that `x_v(u)` was neither created nor discarded by S1. At the start of S3,
`x_v(u)` still holds the ceiling `u` committed at the end of `t − 1`, which by Corollary 5.3 is
`core_{t-1}(u) < core_t(u)`. Witness W₁ of §6 is such an instance: there `u` may be taken to be
node 3, `v` to be node 1, and `core_{t-1}(3) = 2 < 3 = core_t(3)`. ∎

**Corollary 4.5 (why S4 is a separate phase).** No node may evaluate `H_v(x_v)` and act on the
result before S3 has ended.

*Proof.* Lemma 5.1 below derives `c(v) ≥ core_t(v)` from `x_v ≥ core_t` pointwise. During the
interval of Lemma 4.4 that premise can fail, and then `H_v(x_v) < core_t(v)` is possible by
Lemma 1.2. A ceiling written below `core_t(v)` is never repaired: by Lemma 4.1 ceilings do not
increase for the rest of the snapshot, and S5 installs a received value only through a minimum,
so no later message can lift it. ∎

**Lemma 4.6 (the ceiling stays at or below the current h-index).** From the end of S4 to the end
of S5, `c(v) ≤ H_v(x_v)` for every live `v`.

*Proof.* Call an *evaluation* at `v` a computation of `r = H_v(x_v)` followed by the assignment
`c(v) := min(c(v), r)`. S4 performs one evaluation at every live `v`, and in S5 every write to
`x_v` is immediately followed by one. So consider any time `τ` from the end of S4 onwards and let
`ε` be the last evaluation at `v` before `τ`; it exists, and no write to `x_v` occurred between
`ε` and `τ`, since such a write would have carried its own evaluation. Hence `H_v(x_v)` at time
`τ` equals the value `r` computed by `ε`, and `c(v) ≤ r` immediately after `ε`. Between `ε` and
`τ` the ceiling can only have been lowered — by Lemma 4.1, and lowering happens only at
evaluations, of which there are none in that interval, so in fact `c(v)` is unchanged. Either
way `c(v) ≤ r = H_v(x_v)` at `τ`. ∎

---

## 5. Exactness

**Lemma 5.1 (soundness is preserved by the descent).** Suppose that at the end of S3 every live
`v` has `c(v) ≥ core_t(v)` and every adjacent pair has `x_v(u) ≥ core_t(u)`. Then both hold at
every point of S4 and S5.

*Proof.* Consider the writes in order. A write to `c(v)` assigns `H_v(x_v)`. By hypothesis
`x_v ≥ core_t` pointwise on `N_t(v)`, so by Lemma 1.2 and Proposition 1.7,

> `H_v(x_v) ≥ H_v(core_t) = core_t(v)`,

so the new ceiling is still `≥ core_t(v)`. A write to `x_v(u)` in S5 assigns
`min(x_v(u), c(u))`, and both arguments are `≥ core_t(u)` — the first by hypothesis, the second
because it is `u`'s ceiling, which the previous sentence keeps above `core_t(u)`. The two claims
are therefore maintained simultaneously by every write. ∎

**Theorem 5.2 (exactness).** Under (H1)–(H4), for every stream, every window length `w ≥ 1` and
every threshold aggregation, the algorithm of §0.4 satisfies, for every snapshot `t` and every
node `v`:

> S5 terminates, and at that point `c(v) = core_t(v)` if `v` is live, `c(v) = ⊥` otherwise.
> Moreover every adjacent pair satisfies `x_v(u) = c(u)`.

*Proof.* By induction on `t`. The induction hypothesis is **only the third conclusion** at
`t − 1`: that every pair adjacent at `t − 1` satisfied `x_v(u) = c(u)` when that snapshot ended.
For `t = 1` it holds vacuously, since `N_0(v) = ∅` and there are no pairs to agree about.

*Isolated nodes.* S1 sets `c(v) := ⊥` and `changed(v) := false` for every `v` with
`deg_t(v) = 0`. Such a `v` has no neighbours, so it receives nothing, is skipped by S4 by Lemma
1.6, and never appears in any `x_u`. Its ceiling is `⊥` at the end. The remaining claims concern
live nodes only.

*Preconditions.* The induction hypothesis is exactly the premise of Lemma 4.2, which is in turn
the only premise of Lemma 4.3. Hence at the end of S3, `x_v(u) ≥ core_t(u)` for every adjacent
pair, and `c(v) ≥ core_t(v)` for every live `v` by Lemma 3.2, which S3 does not disturb. By Lemma
5.1 both hold throughout S4 and S5.

*Termination.* By Lemma 5.1, `c(v) ≥ core_t(v) ≥ 1` at all times, and by Lemma 4.1 ceilings
never increase, so each `c(v)` can strictly decrease at most `c^res(v) − core_t(v)` times in
total across S4 and S5. In a round of S5 a node sets `changed` only when its ceiling strictly
decreases, and every node that entered the round with `changed` set clears it by broadcasting.
So a round after which some node still has `changed` set is a round in which at least one
ceiling strictly decreased. Only finitely many strict decreases are available, so after finitely
many rounds no node has `changed` set and S5 terminates.

*Agreement at termination.* At termination no node has `changed` set, so by Lemma 4.2 every
adjacent pair satisfies `x_v(u) = c*(u)`. That is the third conclusion, and it also re-establishes
the agreement premise for `t + 1`. Hence for every live `v`, `x_v` is the restriction of `c*` to
`N_t(v)` and contains no `⊤`.

*The terminal state is consistent from below.* By Lemma 4.6, `c*(v) ≤ H_v(x_v)` for every live
`v`, and by the previous paragraph `H_v(x_v) = H_v(c*)`. So

> `c*(v) ≤ H_v(c*)`  for every live `v`.

*Conclusion.* Every value of `c*` on the live nodes is `≥ 1` (Lemma 1.6), so Proposition 1.8
applies and gives `c*(v) ≤ core_t(v)`. Lemma 5.1 gives `c*(v) ≥ core_t(v)`. Therefore
`c*(v) = core_t(v)`. ∎

**Corollary 5.3.** At the start of snapshot `t + 1`, `prev(v) = core_t(v)` for every `v`.

*Proof.* S6 copies `c*` into `prev` and Theorem 5.2 identifies `c*` with `core_t`. ∎

**Remark 5.4.** The exact method and a from-scratch computation on `G_t` therefore agree at every
node of every snapshot of every stream, both being `core_t` by Theorem 5.2 and Corollary 1.9.

**Remark 5.5 (recovery in one snapshot).** The induction of Theorem 5.2 carries agreement and
nothing else. Correctness of `prev` is never used: Lemma 3.2 needs only the numerical comparison
`prev(v) ≥ deg_t(v)` that defines saturation, and Lemma 4.3 case (c) needs only the same. So the
theorem has a stronger reading. Suppose snapshot `t` is entered from an *arbitrary* assignment of
`prev` — corrupted, truncated by an interrupt, or produced by some other algorithm — subject to
two conditions only: each ceiling equals the node's own `prev`, as S6 leaves them, and each
estimate agrees with its owner's ceiling, as Theorem 5.2's third conclusion leaves them. Then the
conclusion of Theorem 5.2 holds at `t` unchanged: the answer is exact after a single snapshot,
with no repair phase and no detection of the fault.

This is a property of the reset rather than a design goal. A can-rise node discards `prev`
entirely and takes its own degree; a saturated node keeps `prev`, and the only thing asked of the
number it keeps is that it be at least the current degree — which is what made it saturated. A
wrong `prev` that happens to be large enough is a valid ceiling, and a wrong `prev` that is not
large enough makes its holder can-rise, which discards it.

**Remark 5.6 (what the theorem does not assume).** No connectivity, no bound on how much the
graph changes between snapshots, no bound on degree or coreness, and no relation between `w` and
the stream. The first snapshot is a special case rather than an assumption: `prev(v) = ⊥`
everywhere makes every live node can-rise, so S2 sets every ceiling to its degree and snapshot 1
coincides with a from-scratch computation.

---

## 6. Sharpness

Theorem 5.2 shows the three phases S2, S3 and S4 are sufficient. This section shows each is
necessary, by exhibiting for each a variant algorithm that drops it and a stream on which that
variant is inexact. In every case the failure mode is *termination at a value no node can detect
is wrong*, never a failure to terminate.

All three use **union** aggregation with `w = 1`, under which adjacency at `t` is exactly the set
of pairs appearing in snapshot `t`. That choice is only for legibility: it makes `G_t` readable
off the snapshot, and by Definition 0.1 it is a threshold aggregation like any other.

**Witness W₁.** `G_{t-1} = K_4` minus the edge `{3,4}` on `{1,2,3,4}`; `G_t = K_4`. Then
`core_{t-1} ≡ 2` — the whole of `G_{t-1}` has minimum degree 2, and no 3-core exists because
nodes 3 and 4 have degree 2 — and `core_t ≡ 3`. Every node of `G_t` has degree 3, so by Corollary
5.3 every node enters snapshot `t` with `prev(v) = 2 < 3 = deg_t(v)`: all four are can-rise, and
`Arr_t` is empty except for the pair `{3,4}`.

**Proposition 6.1 (a reset is necessary).** No algorithm that (i) initialises each ceiling at
snapshot `t` to `prev(v)` and (ii) never increases a ceiling during a snapshot is exact.

*Proof.* On W₁, (i) starts every ceiling at 2 and (ii) forbids any ceiling from exceeding 2, but
`core_t ≡ 3`. ∎

**Remark 6.2 (why dropping (ii) does not help).** The tempting repair is to let a ceiling rise
when a node observes a reason to. On W₁ there is no such reason to observe. Nodes 3 and 4 gained
a neighbour, but nodes 1 and 2 did not: their adjacency at `t` equals their adjacency at `t − 1`,
so no locally visible change occurred at them at all, while their coreness rose from 2 to 3. Nor
is the state inconsistent: with every ceiling at 2 on `K_4`, every node holds `{2,2,2}`, whose
h-index is 2, so the assignment `c ≡ 2` satisfies `c(v) = H_v(c)` at every node. It is a genuine
fixed point of the whole system, distinct from `core_t ≡ 3` — which is exactly what Proposition
1.8 permits, and which no test on local state can distinguish from the correct one. A rise must
therefore be triggered by position rather than by observation, and this is what S2 does.

**Proposition 6.3 (the announce set must include arrivals).** Let the announce set be
`A'_t = { v : v can-rise }` instead of `A_t`, everything else as in §0.4. The resulting algorithm
is not exact.

*Proof.* Witness W₂, on `{u, v, p, q, r, s, y, z}` with union aggregation and `w = 1`:

> snapshot `t − 1`:  `{v,z}`, `{u,y}`
> snapshot `t`:      `{u,v}`, `{u,p}`, `{u,q}`, `{p,r}`, `{p,s}`, `{r,s}`

In `G_{t-1}` the live nodes are `v, z, u, y`, each of degree 1, so `core_{t-1} ≡ 1` there and, by
Corollary 5.3, `prev(v) = prev(u) = 1` entering snapshot `t`. The nodes `p, q, r, s` are not live
at `t − 1`, so `prev(p) = prev(q) = prev(r) = prev(s) = ⊥`.

In `G_t`: `deg_t(u) = 3` (neighbours `v, p, q`), `deg_t(p) = 3` (`u, r, s`),
`deg_t(v) = deg_t(q) = 1`, `deg_t(r) = deg_t(s) = 2`, and `y, z` are isolated. The 2-core of
`G_t` is the triangle `{p,r,s}`: removing the degree-1 nodes `v` and `q` leaves `u` with degree
1, and removing `u` leaves the triangle. So

> `core_t(p) = core_t(r) = core_t(s) = 2`,  `core_t(u) = core_t(v) = core_t(q) = 1`.

Now classify. `prev(v) = 1 ≥ 1 = deg_t(v)`, so **`v` is saturated**, hence `v ∉ A'_t`.
`prev(u) = 1 < 3 = deg_t(u)`, so `u` is can-rise; `p, q, r, s` have `prev = ⊥` and are can-rise.
The pair `{u,v}` is absent at `t − 1` and present at `t`, so `u ∈ Arr_t(v)` and, by Corollary
2.3, `v ∈ Arr_t(u)`; S1 therefore creates `x_u(v) := ⊤`.

S2 sets `c(u) = 3`, `c(p) = 3`, `c(r) = c(s) = 2`, `c(q) = 1`, and leaves `c(v) = prev(v) = 1`.
S3 has `A'_t = {u,p,q,r,s}` announce, so `x_u` becomes `{ v: ⊤, p: 3, q: 1 }` — the entry for `v`
is never written, because `v` is silent and nothing else writes it: S5 would require `v` to
broadcast, and `v` broadcasts only on a strict decrease of `c(v)`, whereas `H_v(x_v)` over the
single entry `{u: 3}` is 1, equal to `c(v)`.

By Corollary 1.4, `x_u(v) = ⊤` is read as `deg_t(u) = 3`, so at S4 node `u` evaluates the h-index
of `{3, 3, 1}`, which is 2: two entries are `≥ 2`, and only two are `≥ 3`. So `c(u) := 2`. In S5,
`u` broadcasts 2 and `p` broadcasts 2 (its own S4 evaluation over `{3,2,2}` gives 2); the
resulting maps are `x_u = {⊤, 2, 1}` with h-index 2, `x_p = {2,2,2}` with h-index 2, and
`x_r = x_s = {2,2}` with h-index 2. Nothing decreases further, so S5 terminates with
`c*(u) = 2 > 1 = core_t(u)`.

Under the announce set `A_t` of §0.4, `v ∈ A_t` on account of its arrival and announces
`c(v) = 1`. Then `x_u = {1, 3, 1}`, whose h-index is 1 — only one entry is `≥ 2` — so `c(u) := 1`
at S4, and the run is exact.

The defect is therefore attributable to nothing but `v`'s silence, and `v` was silent because it
is saturated: `v` swapped a neighbour, `z` for `u`, leaving its degree and hence its can-rise
status untouched. It correctly needed no reset. It still had to be heard. ∎

**Proposition 6.4 (the recompute must be deferred).** Let S3 be replaced by an eager round in
which each installation `x_u(v) := c(v)` is immediately followed by `u` evaluating `H_u(x_u)` and
lowering `c(u)` to it if smaller, everything else as in §0.4. The resulting algorithm is not
exact.

*Proof.* Witness W₁, with the announcers speaking in index order — one schedule suffices, since
an exact algorithm would have to be exact under every schedule.

After S2 every ceiling is 3. The maps carry last snapshot's values except for the arrived pair:
`x_1 = {2:2, 3:2, 4:2}`, `x_2 = {1:2, 3:2, 4:2}`, `x_3 = {1:2, 2:2, 4:⊤}`,
`x_4 = {1:2, 2:2, 3:⊤}`. Each `⊤` is read as 3, the holder's degree.

- Node 1 announces 3. Node 2's map becomes `{3,2,2}`, h-index 2, so `c(2) := 2`. Node 3's becomes
  `{3, 2, ⊤→3}` = `{3,2,3}`, h-index 2, so `c(3) := 2`. Node 4's likewise, `c(4) := 2`.
- Node 2 announces its ceiling, which the previous step has already reduced to 2. Node 1's map is
  unchanged at `{2,2,2}`, but this is node 1's first evaluation and the h-index is 2, so
  `c(1) := 2`. Nodes 3 and 4 re-evaluate to 2 and stay there.
- Nodes 3 and 4 announce 2, replacing the two `⊤` entries. Every map is now an arrangement of
  values `≤ 3` with at most two entries `≥ 3`, so every h-index is 2 and no ceiling moves.

S4 finds every h-index equal to the ceiling, S5 finds nothing changed, and the run terminates
with every ceiling at 2 while `core_t ≡ 3`. As in Remark 6.2, `c ≡ 2` is a fixed point of `H` on
`K_4`, so nothing detects the error.

Under the deferred S3 of §0.4 the same instance is exact: no node recomputes during the round, so
all four maps end it at `{3,3,3}`, whose h-index is 3, and S4 leaves every ceiling at 3.

This is the interval of Lemma 4.4 being read. When node 2 evaluated, `x_2(3) = 2 < 3 = core_t(3)`,
so the premise of Lemma 5.1 failed and its conclusion `H_2(x_2) ≥ core_t(2)` was unavailable. ∎

**Remark 6.5.** Propositions 6.3 and 6.4 fail in opposite directions — above the truth and below
it — and only the second is unrecoverable in principle, since by Lemma 4.1 nothing can lift a
ceiling once the snapshot is under way. That asymmetry is why S3 installs unconditionally while
S5 installs through a minimum: an unconditional install can only raise an entry, which by Lemma
5.1 is harmless, whereas an install that refused a raise would make Proposition 6.4's failure
reachable from S3 as well.

---

## 7. Complexity

All statements are per snapshot and follow the flow of §4.2 and §4.3 of the paper. Two
differences from the static setting are load-bearing and are flagged where they arise: the
descent does not start from the degrees, and a node that is already correct never speaks at all.

Throughout, `E^res_t = Σ_{v ∈ W_t} [ c^res_t(v) − core_t(v) ]` and
`E⁰_t = Σ_{v ∈ W_t} [ c⁰_t(v) − core_t(v) ]` are the total initial error measured from the reset
ceiling and from the descent's starting ceiling. For the from-scratch computation on `G_t` the
corresponding quantity is `E^base_t = Σ_{v ∈ W_t} [ deg_t(v) − core_t(v) ]`, and this is the
quantity the paper's Theorem 4 is stated in.

**Lemma 7.1 (the descent starts at or below the degrees).** `c⁰_t(v) ≤ deg_t(v)` for every live
`v`, and hence `E⁰_t ≤ E^base_t`.

*Proof.* S4 evaluates `r = H_v(x_v)` at every live `v` — Lemma 1.6 guarantees `c(v) ≠ ⊥` there —
and sets `c(v) := min(c(v), r)`. By Lemma 1.1, `r ≤ deg_t(v)`, so `c⁰_t(v) ≤ r ≤ deg_t(v)`. ∎

Lemma 7.1 is the only place the *existence* of S4 is used for cost rather than for correctness,
and it is what keeps the bounds below from being weaker than the from-scratch ones. Note that
`c^res_t(v) ≤ deg_t(v)` is **false** in general: a saturated node carries `prev(v)`, which may
exceed its current degree by any amount.

### 7.1 Rounds, from the initial error

**Theorem 7.2.** The number of rounds of S5 is at most `1 + E⁰_t`, and therefore at most
`1 + E^base_t`.

*Proof.* Every node entering a round with `changed` set clears it by broadcasting, and `changed`
is set again only by a strict decrease of that node's ceiling. So if some node has `changed` set
after a round, at least one ceiling strictly decreased during it. By Lemma 5.1 and Lemma 4.1,
ceiling `c(v)` can strictly decrease at most `c⁰_t(v) − core_t(v)` times during S5, so at most
`E⁰_t` rounds are rounds in which a decrease occurred. A round in which none occurred leaves no
node with `changed` set and is therefore the last. Hence at most `E⁰_t + 1` rounds. The second
bound follows from Lemma 7.1. ∎

The corresponding statement for the from-scratch computation is `1 + E^base_t`, which is the
paper's Theorem 4 instantiated on `G_t`: it initialises every live ceiling to `deg_t(v)` and runs
the same descent, so the argument above applies verbatim with `c⁰` replaced by `deg_t`. So the
bound of Theorem 7.2 dominates it, term by term, with slack exactly
`Σ_{v ∈ W_t} [ deg_t(v) − c⁰_t(v) ]`.

### 7.2 Rounds, from the graph size

This is the paper's Theorem 5 and Corollary 1. Its proof leans on two properties of the static
initialisation that the temporal setting does not supply directly; both substitutions are marked
below, and the second one shortens the argument rather than lengthening it.

Let `A(r)` be the set of live nodes whose ceiling equals their coreness at the end of round `r`
of S5, with `A(0)` the set at the start of S5. Let `K_t = |{ v ∈ W_t : deg_t(v) = δ_t }|`.

**Lemma 7.3.** `A(0) ⊇ { v ∈ W_t : deg_t(v) = δ_t }`, so `|A(0)| ≥ K_t ≥ 1`.

*Proof.* Let `deg_t(v) = δ_t`. The subgraph induced by `W_t` has minimum degree `δ_t`, so it
witnesses `core_t(v) ≥ δ_t`; and `core_t(v) ≤ deg_t(v) = δ_t`. Hence `core_t(v) = δ_t`. By Lemma
7.1, `c⁰_t(v) ≤ deg_t(v) = δ_t`, and by Lemma 5.1, `c⁰_t(v) ≥ core_t(v) = δ_t`. ∎

This is where the first substitution happens. The paper obtains the analogous statement at the
end of round 1, from the fact that every node broadcasts its degree in round 1. Here it holds
already at round 0, because S4 has run.

**Lemma 7.4.** `A(r) ⊆ A(r+1)` for all `r`, and a node in `A(r)` broadcasts in no round after
`r + 1`.

*Proof.* If `c(v) = core_t(v)` then by Lemma 5.1 it can never go lower and by Lemma 4.1 never
higher, so `v ∈ A(r')` for all `r' ≥ r` and `changed(v)` is never set again. It may already have
been set when `v` entered `A(r)`, which accounts for one broadcast in round `r + 1`. ∎

**Lemma 7.5.** If `A(r) ≠ W_t` then `A(r+1) ⊋ A(r)`.

*Proof.* Let `m = min { core_t(u) : u ∈ W_t \ A(r) }` and `M = { u ∈ W_t \ A(r) : core_t(u) = m }`,
so `M ≠ ∅`. By Lemma 7.4 it suffices to derive a contradiction from the assumption that no node
of `M` lies in `A(r+1)`.

*Step 1: every node of `M` has `m + 1` neighbours holding a high value.* Fix `v ∈ M`. By
assumption `c(v) ≠ core_t(v)` at the end of round `r + 1`, and by Lemma 5.1 `c(v) ≥ core_t(v)`, so
`c(v) > m`. By Lemma 4.6, `c(v) ≤ H_v(x_v)`, hence `H_v(x_v) > m`: at least `m + 1` distinct
neighbours `u` satisfy `x_v(u) ≥ m + 1`.

*Step 2: each of those neighbours is in `M` or has coreness `≥ m + 1`.* Suppose `u` is one of
them with `u ∈ A(r)` and `core_t(u) ≤ m`. Then `c(u) = core_t(u) ≤ m` at the end of round `r`, and
by Lemma 7.4 it stays there. By Lemma 4.2, either `x_v(u) = c(u) ≤ m` — contradicting
`x_v(u) ≥ m + 1` — or `changed(u)` was set at the end of round `r`, in which case `u` broadcast
`c(u) ≤ m` during round `r + 1` and Lemma 4.2 gives `x_v(u) = c(u) ≤ m` at the end of round
`r + 1`, the same contradiction. So each of the `m + 1` neighbours has `u ∉ A(r)` or
`core_t(u) ≥ m + 1`; and `u ∉ A(r)` forces `core_t(u) ≥ m` by minimality of `m`, so such a `u`
is either in `M` or has `core_t(u) ≥ m + 1`.

This is the second substitution. The paper reaches the corresponding point by observing that a
node which has attained its correct value has *broadcast* it and will therefore not contradict it
later. That reasoning is unavailable here, because a node correct at the start of S5 may never
broadcast at all. Lemma 4.2 supplies the stronger fact directly: its neighbours already hold its
value, broadcast or not.

*Step 3: the contradiction.* For each node `u` with `core_t(u) ≥ m + 1` that is a neighbour of
some node of `M`, fix an `(m+1)`-core `H_u ∋ u`, and put

> `U = M ∪ ⋃ { H_u : u a neighbour of some node of M, core_t(u) ≥ m + 1 }`.

Every node of some `H_u` has at least `m + 1` neighbours inside `H_u ⊆ U`. And by Steps 1 and 2,
every `v ∈ M` has `m + 1` distinct neighbours each of which lies in `M ⊆ U` or in its own
`H_u ⊆ U` — so all `m + 1` of them lie in `U`. Hence the subgraph of `G_t` induced by `U` has
minimum degree `≥ m + 1` and contains `M`, giving `core_t(v) ≥ m + 1` for every `v ∈ M` and
contradicting `core_t(v) = m`. ∎

**Note on the shape of Step 3.** It is shorter than the paper's corresponding step, which builds a chain of
nodes each waiting on the next, extracts a cycle from its finiteness, and counts each cycle node's
high-coreness neighbours plus its successor. That construction is needed there because the
hypothesis being contradicted is about individual nodes waiting forever. Here the hypothesis is
about the whole set `M` at one round, so `M` itself can go into `U` and every high-value neighbour
lands in `U` by one case or the other. No cycle is required, and in particular no case analysis on
how many of a node's high-value neighbours are in `M`.

**Theorem 7.6.** The number of rounds of S5 is at most `n_t − K_t + 1`, and therefore at most
`n_t`.

*Proof.* Let `T` be the least `r` with `A(T) = W_t`. By Lemma 7.5 the sets `A(0) ⊊ A(1) ⊊ … ⊊
A(T)` are strictly increasing, so `T ≤ |W_t| − |A(0)| ≤ n_t − K_t` by Lemma 7.3. Once every live
node is correct, no ceiling can change again (Lemma 7.4), so at most one further round runs — the
one in which the nodes that entered `A(T)` with `changed` set clear it. Hence at most `T + 1`
rounds. `K_t ≥ 1` gives the second bound. ∎

**Remark 7.7.** The paper tightens `N` to `N − 1` by a case analysis on round `N − 2`, and
exhibits a family attaining `N − 1`. Neither is transplanted here: the refinement of Theorem 7.6
already comes from `A(0)` rather than `A(1)`, and a worst-case family for the temporal setting
would have to specify the whole stream, not one graph. Nothing below depends on it.

### 7.3 Messages

**Theorem 7.8 (broadcasts).** The number of broadcasts in a snapshot is at most

> `|A_t| + E^res_t`,   and also at most   `|A_t| + |L_t| + E⁰_t`.

*Proof.* A node broadcasts once in S3 if it is in `A_t`, and once per round of S5 in which it
entered with `changed` set. `changed(v)` is set only by a strict decrease of `c(v)` in S4 or S5,
and each broadcast clears it, so the number of S5 broadcasts by `v` is at most the number of
strict decreases of `c(v)` across S4 and S5. By Lemma 5.1 and Lemma 4.1 that number is at most
`c^res_t(v) − core_t(v)`, giving the first bound. Splitting the decreases into the one performed
by S4, if any, and those performed by S5 gives at most `1[v ∈ L_t] + (c⁰_t(v) − core_t(v))`,
which is the second. ∎

For the from-scratch computation the same argument gives at most `n_t + E^base_t` broadcasts:
every live node starts with `changed` set, which is the analogue of `A_t = W_t`, and the initial
error is `E^base_t`.

**Remark 7.9 (the comparison, precisely).** Neither bound of Theorem 7.8 dominates
`n_t + E^base_t` in general.

- In the second form the error term does dominate, `E⁰_t ≤ E^base_t` by Lemma 7.1, but the
  leading term `|A_t| + |L_t|` can exceed `n_t`, since `A_t` and `L_t` are independent subsets of
  `W_t`. A node that both announces and is lowered by S4 pays two broadcasts before the error
  term begins to count, where the from-scratch computation pays one.
- In the first form the leading term does dominate, `|A_t| ≤ n_t`, but `E^res_t` need not be
  below `E^base_t`, because `c^res_t(v) ≤ deg_t(v)` fails for saturated nodes.

So no worst-case saving follows from these bounds, and none should: a single arrival can lift an
entire `k`-shell, and a snapshot in which every live node can rise is a from-scratch computation
plus the announcements. What the two bounds do isolate is *which* quantity governs the cost. The
from-scratch computation is controlled by `n_t` together with `Σ_v [deg_t(v) − core_t(v)]`; the
exact method is controlled by

> `|A_t| = |{ v : v can-rise } ∪ { v : Arr_t(v) ≠ ∅ }|`

together with the same sum taken from a starting ceiling that never exceeds the degree. The
leading term satisfies `|A_t| ≤ n_t` always, with equality exactly when every live node either can
rise or has an arrival — the degenerate snapshot in which nothing has been saved. This is the
sense, and the only sense these bounds support, in which the can-rise population governs the
cost.

**Theorem 7.10 (deliveries; the paper's Corollary 2).** Counting one unit per recipient rather
than per broadcast, a snapshot costs at most

> `Σ_{v ∈ A_t} deg_t(v)  +  Σ_{v ∈ W_t} deg_t(v) · [ c^res_t(v) − core_t(v) ]`.

*Proof.* Each broadcast by `v` is delivered to `deg_t(v)` recipients. Apply Theorem 7.8's
per-node count: `1[v ∈ A_t]` broadcasts in S3 and at most `c^res_t(v) − core_t(v)` in S5. ∎

The from-scratch instance of the same count is `Σ_v deg_t(v) · [1 + deg_t(v) − core_t(v)]`. This
is the paper's Corollary 2 up to how the first round is accounted: their per-link form is
`Σ_{(u,v) ∈ E_t} [(deg_t(u) − core_t(u)) + (deg_t(v) − core_t(v))]`, which equals
`Σ_v deg_t(v)·[deg_t(v) − core_t(v)] ≤ Σ_v deg_t(v)² − 2M_t` using `core_t(v) ≥ 1`, i.e. their
`Σ d² − 2M`; the term `Σ_v deg_t(v) = 2M_t` above is the initial broadcast round, which they do
not count separately. Either way the bound is `O(Δ_t · M_t)` with `Δ_t` and `M_t` taken in `G_t`,
and that reading carries over to the exact method unchanged: it is not asymptotically cheaper in
the worst case, and Remark 7.9 says why it cannot be.

---

## 8. The hypotheses against the implementation

The theorems above are about §0.4. This section discharges (H1)–(H4) for the code as it stands,
so that Theorem 5.2 applies to it. The subject is `TemporalGraph::run_local_reset`, selected by
`KCORE_ABSORB=local`, together with `TemporalGraph::new_snapshot` and the per-snapshot methods of
`TemporalNode`. It runs on its own `TemporalGraph`, sharing no state with any other graph in the
process.

**Phase correspondence.**

| §0.4 | code |
|---|---|
| S1 apply | `new_snapshot` → `advance_time`, `add_neighbor_latest_timestamp`, `finalize_update`; then the bootstrap loop of `run_local_reset` |
| S2 reset | `apply_local_reset`, gated on `can_rise` |
| S3 announce | `announce_local_resets`, installing via `install_announced_ceiling` |
| S4 recompute | the `lower_after_departure` loop of `run_local_reset` |
| S5 descend | `descend` → `descend_inner(false)`, receiving via `receive_coreness_update_backup` |
| S6 commit | `commit_previous_coreness` |
| `H_v` | `compute_coreness` |
| `⊥` | `coreness == usize::MAX` |
| `⊤` | an `estimate` value of `usize::MAX` |

The last two rows are the same sentinel in two different fields. Lemma 1.6 is what makes that
safe: `⊥` occurs only on isolated nodes, and an isolated node appears in no `estimate` map, so no
code path ever has to tell the two readings apart.

**(H1) threshold aggregation.** The three aggregations are `Window::all`, `Window::any` and
`count_ones() >= len()/2`, which are `|b| ≥ w`, `|b| ≥ 1` and `|b| ≥ ⌊w/2⌋`; each `θ` is
non-decreasing. The "appeared at least once" conjunct of Definition 0.1 is maintained by
`recompute_neighbors`, which evicts an all-zero window only when `evict_aged_out` — that is, only
when an all-zero window is not itself adjacent. Without that guard, `half` at `w = 1` (where
`θ(1) = 0`) would conflate "never seen" with "seen and aged out", and Lemma 2.1's hypothesis
would not describe the code.

**(H2) estimates keyed by current adjacency.** `finalize_update` sets `adjacent` from
`recompute_neighbors` and then removes every `estimate` key not in `adjacent`, so keys ⊆
adjacency. For the converse: `add_neighbor_latest_timestamp` inserts an entry whenever the pair
appears and the window then satisfies `aggr`, and it evaluates `aggr` on the same bits and window
length that `recompute_neighbors` will evaluate a moment later, so the two agree. By Lemma 2.1 a
pair that is adjacent at `t` either appeared at `t` — in which case the entry exists, having been
inserted then or earlier — or was adjacent at `t − 1`, in which case the entry survived pruning.
Hence keys = adjacency. This is what makes `compute_coreness`, which iterates `estimate.values()`,
an h-index over exactly `N_t(v)` and so bounded by `deg_t(v)` as Lemma 1.1 requires.

`arrivals` is cleared by `advance_time` and appended to only inside the `or_insert_with` that
creates an estimate entry, so it holds exactly the neighbours whose entry was created at `t`,
which by the previous paragraph is `Arr_t(v)`. `owes_local_announcement` is
`in_region || has_arrivals()`, and `in_region` is cleared each snapshot by
`begin_snapshot_region` and set only by `apply_local_reset` returning `true`, which requires an
id, `can_rise`, and a non-zero degree. So `in_region` is "live and can-rise" and
`owes_local_announcement` is membership of `A_t`.

Lemma 7.1 additionally needs S4 to run at *every* live node. `lower_after_departure` returns early
only when `id.is_none()` — a node with no id has no adjacency and so is not live — or when
`coreness == usize::MAX`, which by Lemma 1.6 happens only for isolated nodes.

**(H3) delivery and no truncation.** `announce_local_resets` and `descend_inner` each drain their
broadcast queue before returning, delivering to `get_neighbors()`. Truncation is the interrupt
path: `INTERRUPTED` is polled inside every loop, and on interrupt `new_snapshot` can return
before `finalize_update`, `run_local_reset` can leave phases partly applied, and `descend_inner`
exits with nodes still flagged. Theorem 5.2 says nothing about an interrupted run, and the code
does not claim otherwise — a truncated run writes a CSV marked `_partial`.

**(H4) nothing else crosses a snapshot boundary.** The fields surviving a snapshot are
`previous_coreness` (= `prev`), `coreness` (= `c`), `estimate` (= `x`) and the presence bits. The
one further piece of cross-snapshot state in `TemporalNode`, the `pinned` map, is inert here:
`set_absorb_rule` forces `pinning` false under `AbsorbRule::Local`, so `note_saturation` is never
called from `descend_inner`, `install_announced_ceiling` passes `saturated = false`, and
`restore_pins` is reached only from the tightening pass, which this path does not run.

**Two further correspondences the proofs rely on.**

- S5 must install through a minimum and S3 must not. `receive_coreness_update_backup` accepts
  only `cness <= est.0`; `install_announced_ceiling` writes unconditionally and recomputes
  nothing. This is Remark 6.5.
- The descent must not substitute degrees for ceilings. `run_local_reset` calls `descend()`,
  which is `descend_inner(false)`, so `send_degree_backup` and the `guard_boundary` branch are
  unreachable on this path and no proof above has to account for them.
