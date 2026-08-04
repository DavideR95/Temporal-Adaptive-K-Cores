# Logic diary

Every change that can move a coreness value or a message count gets an entry here.
Refactors, formatting and comment-only edits do not.

Newest entries at the top.

---

## 2026-08-04 (branch `exact_output`) — Everything but the baseline and the exact method deleted

**Files:** `src/main.rs`, `src/temporal_graph.rs`, `src/temporal_node.rs`,
`src/message_manager.rs`, `src/tests.rs`, `CLAUDE.md`, `docs/exact-method.md`,
`docs/theorems.md`

Strictly a deletion, on its own branch. Nothing reachable from `run_full_coreness` or
`run_local_reset` was touched, and the entry is here because the *shape* of the code changed
enough that a reader of the older entries needs to know what is no longer there — not because a
value moved. Nothing did: see the verification below.

### What went

The heuristic (`run_new_coreness` and its whole message vocabulary: `send_coreness`,
`receive_coreness_update`, `receive_degree_update`, `check_if_missing_ping`, the
`new_neighbors` / `selected_update` / `paused` fields, and the sign-is-semantic point-to-point
path in `message_manager.rs`). The flood implementation of the exact method
(`run_exact_coreness`, `flood_reset`, `AbsorbRule`, `SHELL_ABSORPTION`, the reset-token
encoding, `apply_reset`, `queue_reset_token`, `absorbs_reset_token`, `begin_visit`,
`claim_forward`, the growth loop, the boundary discipline, `send_degree_backup`,
`fresh_degree_bound`, the tightening pass). Pinning in full (`enable_pinning`,
`note_saturation`, `holds_pin_for`, `restore_pins`, `is_saturated`, the `pinned` map). Plus 34
node methods and 8 struct fields that nothing else read.

`#![allow(dead_code)]` is gone from both `temporal_node.rs` and `temporal_graph.rs`, which is
the part worth keeping: the compiler now refuses anything unreachable from the two algorithms,
so a second unused method cannot grow back unnoticed. Clippy went from 6 warnings to 0.

Line counts: `main.rs` 872 → 599, `temporal_graph.rs` 1198 → 424, `temporal_node.rs` 1615 →
747, `message_manager.rs` 190 → 72. `Cargo.toml` was already free of `bitvec`.

### Two behaviour-preserving simplifications worth naming

**`Message` lost three of its five fields.** `to`, `ceiling` and `saturated` all existed for
paths that no longer exist. The announce round used to carry its ceiling in the dedicated
`ceiling` field alongside an unread reset-token payload in `content`; it now puts the ceiling in
`content`. Identical by inspection: `announce_local_resets` skips any node whose coreness is
`usize::MAX`, so the value was always `Some(finite)`, and `write_ceiling_from` did
`ceiling.unwrap_or(usize::MAX)` on it.

**`descend_inner(guard_boundary)` collapsed into `descend()`.** The `guard_boundary` arm was
only ever reached from the flood's growth rounds; `run_local_reset` and `run_full_coreness` both
called it with `false`. Removing the parameter removes the branch on which a degree could stand
in for a ceiling, which is what `docs/theorems.md` Lemma 5.1 assumes and previously had to
exclude by hand.

### The CSV schema changed

Eleven columns went (`iters_new`, `total_msg_new`, `pings`, `activated_new`,
`msg_per_iter_new`, `total_errors`, `errors_per_iter`, `lower_bound`, `isolated`,
`convergence_speed`, `growth_rounds`) and two arrived (`activated_exact`,
`total_errors_exact`). The one that matters for tooling: `convergence_speed` was a quoted,
comma-bearing bracketed list, so the old files needed a real CSV parser. Every field is now a
plain number and a naive split on commas works.

### Verification

as-733, interval 7, intersection, memory 5, before and after:

| | messages | errors | comparisons | iters |
|---|---|---|---|---|
| Montresor, both builds | 515 316 | — | — | 7.70 |
| exact, before | 199 327 | 0 | 534 502 | 6.72 |
| exact, after | 199 327 | 0 | 534 502 | 6.72 |

Reset region 878.91 nodes both times, and the phase split 92 480 announcements + 106 847
descent = 199 327 both times. All 13 CSV columns that survive the schema change are identical
on all 105 rows. `cargo test --release` is green: 9 tests, one of them new.

### One test was replaced rather than deleted

`harness_detects_heuristic_divergence` asserted that the comparison machinery can actually
*find* a wrong answer, using the heuristic as its source of wrongness. Every other exactness
test asserts an absence of mismatches, so all of them would pass just as loudly if
`exact_mismatches` were broken. With no divergent method left, the disagreement has to be
manufactured: `the_comparison_detects_an_injected_error` runs a fixture that agrees, corrupts
one node of one snapshot, and requires the comparison to report exactly that node and no other.

### Recovery

Nothing is lost. The full pre-trim tree, including all three methods, is tagged:

```
git show pre-trim-full                       # the commit
git show pre-trim-full:src/temporal_node.rs  # any single file
```

---

## 2026-08-02 (step 5c) — An interrupted descent never returned

**Files:** `src/temporal_graph.rs`

### The bug

`descend_inner`'s outer loop was `while go_on`, with `INTERRUPTED` checked only inside the
loops nested within it. That is not enough, and the failure is self-sustaining:

1. The alarm fires and sets `INTERRUPTED`.
2. The send pass `for node in &mut self.nodes { ... }` breaks after the first node, so every
   other node keeps its `changed` flag.
3. The drain loop `while let Some(msg) = ...` breaks at its first check, leaving the queue
   full.
4. `go_on = self.nodes.iter().any(|n| n.has_changed_backup())` is therefore still `true`.
5. Back to 2, forever, at full CPU, making no progress and never returning.

So a run that tripped its alarm inside a descent did not exit — it hung. The whole point of
the alarm is to bound what a run can cost, and this made it unbounded in the one case it
existed for.

**Found in the field, not by reasoning.** The ten-dataset sweep stalled on `ca-cit-HepTh` at
a 28-day interval under `union` — the densest configuration attempted — for **7 h 44 m
against a 600-second budget**, blocking every run queued behind it. Diagnosis was from
`/proc`: `SigCgt` confirmed SIGALRM was caught and `SigPnd` was empty, so the signal had
been delivered and handled long before; the progress counter showed 52 of 53 snapshots
done, placing the process inside the last and densest snapshot when the alarm landed.

### The fix

The interrupt check moves into the loop *condition*:

```rust
while go_on && !INTERRUPTED.load(Ordering::Relaxed) {
```

The flood's token loop had the same shape — `if !queued_any { return }`, where `queued_any`
can be left set by a scan that was abandoned part-way — and got the same treatment. It is on
the superseded path and cannot be reached under `local`, but the argument for fixing it is
the same and it costs nothing.

Audited the other two unbounded loops (`run_new_coreness`'s convergence loop, the growth
loop): both already break on `INTERRUPTED` as their first statement. Only these two were
wrong.

### Why it is in this diary

On an uninterrupted run `INTERRUPTED` is false throughout, so the added conjunct is a no-op
and nothing moves — confirmed, as-733 at interval 7 still byte-identical under all three
aggregations. But on an interrupted run it is the difference between no output and a partial
CSV, and the message counts in that CSV are the point of step 5b.

### Verification

`KCORE_TIMEOUT=20` on the exact configuration that hung now exits **at 20 s** and writes
`ca-cit-HepTh_5_union_2419200_30_partial.csv`, 30 rows. Suite 11/11.

---

## 2026-08-02 (step 5b) — A partial CSV instead of no CSV

**Files:** `src/main.rs`

### The change

A run that tripped the alarm printed its statistics and then returned before the write, so
an hour of compute produced nothing. It now writes the snapshots it finished, to
`<stem>_<mem>_<func>_<snaplen>_<completed>_partial.csv`.

Four coupled pieces:

1. **A `completed` counter**, incremented as the last statement of the snapshot loop body.
   The loop has nine early `break`s, so on an interrupt the per-snapshot vectors are ragged —
   some hold `i + 1` entries and some `i`. The write loop indexes three of them directly
   (`pings_per_iter`, `convergence_per_run`, `buckets`), so writing `buckets.len()` rows
   would have panicked rather than truncated. Rows are now `0..completed`.
2. **The run-wide total columns read the running tallies** `seen_msgs_new/_old/_exact`
   instead of `MessageManager::total_messages()`, and `total_edges` sums only the processed
   buckets. On a complete run these are *identical* — the tally after the last snapshot is
   the total — but on a partial run the manager also holds the messages of the snapshot that
   was in flight when the alarm landed, which no row accounts for.
3. **The sum-equals-total assertions stay gated** behind not-interrupted, for the same
   reason.
4. **The Jaccard similarity pass is bounded by `completed`.** It builds two hash sets per
   bucket over the whole edge list, so on a large dataset it was a multi-minute unbudgeted
   tail after the interesting work was already done.

Also: a failed `File::create` now prints an error. It was swallowed by an `if let Ok(...)`,
which is how a missing `results/` directory used to make an entire run vanish silently.

### Why it is in this diary

It moves no coreness value, and on a complete run it moves no message count either — that is
checked, see step 5a. But it changes what the `total_msg_*` columns mean on an interrupted
run, and those are message counts.

### Filename

The snapshot field carries what the file *contains*, not what was planned, so a parser that
loads it reads the right row count. `_partial` is a sixth field, so splitting on `_` and
taking fields 0..5 keeps working on old and new files alike.

---

## 2026-08-02 (step 5a) — Presence bits packed into a u64: #22, and the eviction trap

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`, `src/main.rs`, `src/tests.rs`,
`Cargo.toml`

### The change

`neighbors: HashMap<T, BitVec>` — one bit per snapshot per neighbor ever seen, pushed to on
every snapshot and never truncated — is now `HashMap<T, (u64, usize)>`: a presence mask plus
the snapshot in which it was written. Bits are stored **relative to that snapshot**, so a
reader shifts left by `now - written_at` to bring them up to date and gets the absent
snapshots for free.

Three consequences, and they are the whole point:

- **`advance_time` no longer touches neighbors at all.** It was a walk over every neighbor
  ever seen, per node, per snapshot. It is now `time += 1` and two `clear()`s.
- **No allocation anywhere on the adjacency path.** Every aggregation test used to build a
  fresh `BitVec` via `.to_bitvec()` — once per edge added, once per estimate, once per
  neighbor in the recompute.
- **The map is bounded by the memory window rather than by history.** An entry whose shifted
  window is empty is dropped, because presence bits only ever age *out* — a bit older than
  `memory_size` can never come back — so an empty window is indistinguishable from a neighbor
  never seen, and re-inserting it later reproduces exactly the same state.

`aggr` changed from `fn(&BitVec) -> bool` to `fn(Window) -> bool`, where `Window` is a
`u64` plus a length with bits above the length guaranteed clear. The three aggregation
definitions survive verbatim (`w.all()`, `w.any()`, `w.count_ones() >= w.len() / 2`), which
was the point of a newtype rather than a raw pair. `memory_size` is now capped at 64 and
asserted in `TemporalGraph::new`. `bitvec` is gone from `Cargo.toml`.

### The trap: eviction is not unconditionally sound

Dropping an aged-out entry is only equivalent to never having seen the neighbor **if an empty
window is non-adjacent**. That is not a formality. `half` tests `count_ones() >= len() / 2`,
which on a window of one snapshot is `0 >= 0` — **true**. So under `half` with
`memory_size = 1`, every neighbor ever seen counts as adjacent forever, and unconditional
eviction would have silently changed the answer rather than only the cost. The randomised
sweeps run `memory_size` from 1, so this would have been caught, but as a mysterious
divergence rather than as a named case.

Eviction is therefore gated on `!aggr(empty window)`, evaluated once per recompute. Where the
guard fires nothing is evicted and the behaviour is exactly the old unbounded one. A unit
test, `window_matches_the_unbounded_history_it_replaced`, pins the `0 >= 0` case explicitly
so that the guard cannot be removed as dead code.

`Window::len()` is the second trap and is documented on the type: it is
`min(memory_size, snapshots_elapsed)` taken from **global** time, never from how long ago a
neighbor first appeared. The old representation gave a first-seen neighbor a full-length
history of leading zeros (`bitvec![0; self.time]`), so deriving the length from a neighbor's
age would make `intersection` call every brand-new neighbor adjacent and would change
`half`'s divisor.

### Verification

The bar was set in advance: byte-identical CSVs, not merely equal summary statistics.

- **All four reference CSVs byte-identical** — as-733 at interval 7 under `intersection`,
  `union` and `half`, and ia-enron-email at 1 day under `union` (1 171 snapshots), all with
  `KCORE_ABSORB=local`, all generated from the pre-change binary minutes earlier on an
  otherwise idle machine.
- Suite 11/11 plus the ignored deep sweep, all green.

### Cost

Measured solo — this machine presents a single core, so anything run concurrently is
meaningless.

| run | before | after | speedup |
|---|---|---|---|
| as-733 int, interval 7 (105 snaps) | 71 s | 54 s | 1.31x |
| as-733 union, interval 7 | 65 s | 63 s | 1.03x |
| as-733 half, interval 7 | 76 s | 65 s | 1.17x |
| enron 1d union (1 171 snaps) | 671 s | 297 s | 2.26x |
| test suite | 56 s | 14.5 s | 3.9x |

The spread is the point and it is exactly the pathology's signature: **the saving grows with
the length of the stream**, because the cost being removed grew with the snapshot index.
as-733 is 105 snapshots and barely moves — the histories never get long enough for the walk
to hurt. enron at 1 day is 1 171 snapshots and more than halves.

A note on the earlier figures. `DIARY.md` step 4 records the 4-hour runs at 1 681 / 1 868 /
1 714 s, and those were measured with three runs sharing this one core, so they are a floor
rather than a measurement and no speedup ratio should be quoted against them. The four rows
above are the only clean before/after pairs.

---

## 2026-08-01 (step 4) — ia-enron-email: exact on a second dataset, and the saving has a predictor

**Files:** `src/main.rs` (`KCORE_TIMEOUT`)

### The logic change

`TIMEOUT` was a hardcoded 30 minutes and a run that tripped it printed its statistics and
wrote **no CSV**. Now overridable with `KCORE_TIMEOUT` in seconds, `0` disabling the alarm;
the default is unchanged, so nothing that ran before moves. Needed because ia-enron-email at a
4-hour interval is 5 135 snapshots at roughly 0.3 s each, and losing an hour-long run's output
to a silent alarm is the worst failure mode on offer.

One trap, hit and fixed: `nix` **panics** on `alarm::set(0)` — it wants `alarm::cancel()`. The
first attempt at the 4-hour runs died instantly on that, three times, having asserted in a
comment that zero would cancel.

### The measurements

`ia-enron-email-dynamic.txt`, 1 148 072 edges, node ids to 87 273, `local`, memory 5. Note the
timestamp column carries junk at both ends — 808 records in 1980, about 40 after 2002, against
a real corpus of 1999-2002 — which does not matter here only because bucketing is not a fixed
grid, so the empty decades cost no snapshots.

| interval | aggr | Montresor | exact `local` | saved | region / live |
|---|---|---|---|---|---|
| 4h | int | 1 300 | 1 131 | 13.00 % | 0.20 / 0.24 = 83 % |
| 4h | half | 473 415 | 217 918 | 53.97 % | 30 / 82 = 37 % |
| 4h | union | 4 315 498 | 1 778 736 | **58.78 %** | 203 / 731 = 28 % |
| 1d | int | 11 037 | 7 854 | 28.84 % | 5.8 / 8.6 = 67 % |
| 1d | half | 617 534 | 301 412 | 51.19 % | 155 / 453 = 34 % |
| 1d | union | 2 767 887 | 1 277 591 | 53.84 % | 559 / 1 982 = 28 % |
| 2d | int | 18 662 | 10 131 | 45.71 % | 13 / 27 = 48 % |
| 2d | half | 584 051 | 306 084 | 47.59 % | 274 / 791 = 35 % |
| 2d | union | 2 171 121 | 1 031 560 | 52.49 % | 803 / 2 860 = 28 % |
| 28d | int | 23 813 | 14 547 | 38.91 % | 148 / 331 = 45 % |
| 28d | half | 244 849 | 144 720 | 40.89 % | 1 123 / 3 123 = 36 % |
| 28d | union | 883 442 | 463 113 | 47.58 % | 3 431 / 11 350 = 30 % |

**0 mismatches in all twelve** — 2.1M, 20.5M, 38.8M and 191.1M comparisons at 28d, 2d, 1d and
4h. So exactness holds on a dataset structurally unlike as-733: 87k node ids against 6.5k, a
bursty email stream against smooth AS-graph growth, live-node counts from 0.24 to 11 350. The
4h `union` run is the largest experiment in the project so far — 5 135 snapshots, 4.3M baseline
messages, 191M node-comparisons — and it is both exact and the second-best saving measured
anywhere.

### What predicts the saving

Chiefly the **can-rise fraction**: the share of live nodes not already sitting at their own
degree. Across aggregations it is strongly monotone, which it must be, since the saving *is*
the saturated majority staying silent and degrades exactly as that majority shrinks:

- as-733, 22 % can-rise -> 61 % saved
- enron `union`, 28-30 % -> 48-59 %
- enron `half`, 34-37 % -> 41-54 %
- enron `int`, 45-83 % -> 13-46 %

But it is **not the only factor**, and the 4h runs are what show that. Within `union` the
can-rise fraction is essentially flat across every interval (27.7 / 28.1 / 28.2 / 30.2 %) while
the saving moves from 47.58 % at 28d to 58.78 % at 4h. So a finer interval helps at constant
saturation — fewer nodes move per snapshot, so the descent after the reset is shorter. Two
factors, same direction, saturation the larger.

This retires the idea that 61 % was the number: **13-61 % depending on saturation and
interval**, with as-733 at the favourable end because it is unusually saturated. The honest
headline for a dense, finely-sampled graph is the 4h `union` row.

Two discounts. `int` is near-degenerate at every interval here and worthless at 4h —
intersection over a 5-window of 4-hour buckets needs an edge present for 20 consecutive hours,
which leaves **0.24 live nodes per snapshot** and Montresor spending 1 300 messages over the
whole run; the 13.00 % is arithmetic, not evidence. And these are `local` runs only: the flood
rules were not re-run on enron, so step 3's 3.73x is an as-733 result and is not claimed here.

### Cost, and why #22 stopped being theoretical

The 4h runs took 1 681 / 1 868 / 1 714 s at 2.0 GB peak RSS, against 31-360 s for the coarser
intervals. Per-snapshot cost is *not* flat — `int` was halfway through in five minutes and took
twenty-eight — because `advance_time` pushes a bit onto every neighbour's bitvec every
snapshot and those bitvecs grow without bound, so the work per snapshot rises with the snapshot
index. That is #22, appearing as wall-clock and memory for the first time rather than as an
argument. It changes no message count. It is also exactly why `KCORE_TIMEOUT` was needed: every
one of the three would have tripped the old 30-minute alarm and discarded its CSV.

### Consequence for #26

The partial-reset dial now has a measured home, which step 3 could only predict. At 67 %
can-rise (enron 1d `int`) the local reset resets two-thirds of the live graph to save 29 %;
that is the regime where `p < 1` buys something real. The condition recorded on the task —
"check the region-to-live-nodes ratio first, and only build the dial if it is near 1" — is met
by enron intersection at fine intervals and by nothing else measured so far.

---

## 2026-08-01 (step 3) — The flood had no job left: exact, and 2.6x cheaper than Montresor

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`, `src/main.rs`, `src/tests.rs`,
`CONTEXT.md`

New rule `AbsorbRule::Local`, selected with `KCORE_ABSORB=local`. It deletes the reset flood,
the growth loop, the tightening pass, the boundary discipline, the degree announcement, the
shell arithmetic and pinning, and replaces all of it with three passes over the nodes. On
as-733 at interval 7, memory 5, intersection:

| | messages | vs Montresor | errors |
|---|---|---|---|
| Montresor baseline | 515 316 | — | — |
| heuristic | 195 818 | **-62.00 %** | 4 546 |
| exact, `shell` | 1 469 215 | +185.1 % | 0 |
| exact, `canrise` | 743 964 | +44.4 % | 0 |
| **exact, `local`** | **199 327** | **-61.32 %** | **0** |

And across all three aggregations, all exact, all 0 mismatches over 534 502 comparisons:

| aggregation | Montresor | heuristic (errors) | exact `local` | saved |
|---|---|---|---|---|
| intersection | 515 316 | 195 818 (4 546) | 199 327 | **-61.32 %** |
| half | 594 978 | 214 972 (7 700) | 233 543 | **-60.75 %** |
| union | 613 299 | 222 780 (9 532) | 247 172 | **-59.70 %** |

So the exact method now costs 1.8 % / 8.6 % / 10.9 % more than the heuristic and is right
everywhere the heuristic is wrong 4 546 / 7 700 / 9 532 times. Region 878.9 / 986.3 / 1 034.8
per snapshot, 5.0x / 7.6x / 7.1x the number of nodes that actually moved, one round in every
case. 3.73x cheaper than the previous best exact method on intersection. Everything
the flood path spent on discovery is gone — region 878.9 per snapshot instead of 3 805, one
round instead of two or three, 0 growth triggers, 0 seeds pushed, 0 nodes in the region that
could not rise, 0 tightening messages. Iterations 6.72 against the baseline's 7.70.

### Why there was nothing to discover

The observation is not an optimisation of the flood, it is the flood's obituary. Under
`canrise` the absorb test had already become `!can_rise()`, and `can_rise` reads **only this
node's own previous coreness and its own degree**. So the set the flood spends messages
converging on is nameable for free, and the diagnostics said how badly the converging went:
5 735 messages per snapshot to arrive at 3 805 nodes, of which 2 911 provably could not rise,
while the can-rise population is 894.

The correctness argument gets *shorter*, and unconditional where the old one was topological.
The descent needs every ceiling at or above the truth, and that now holds node by node with no
reference to connectivity at all:

- a node that resets holds its own degree, and `truth <= deg` always;
- a node that does not reset is saturated, so `prev >= deg_now >= truth_now`.

The completeness theorem is not needed. It shows a *flood* finds every riser; resetting the
whole can-rise set contains `R` outright, since a riser has `prev < truth <= deg`. Nor is
`lower_after_departure`'s undershoot a problem any more: it reads only bounds, so its h-index
is a bound. The entire stale-estimate dilemma that cost step 2c its two failed attempts
dissolves, because **every riser resets and every reset node announces**, so no node anywhere
can hold a stale-low estimate of a riser.

### Two bugs, both caught by the sweep, both worth recording

**1. Eager installation (2 096 failing snapshots).** `install_ceiling_from` recomputes and
lowers as each value lands. During a round where *every* can-rise node announces at once, a
node's estimate map is part fresh and part last snapshot's, and last snapshot's value for a
co-resetting neighbour is below where that neighbour is heading. On `k4_minus_edge` under
`union` memsize 1, node 1 took an h-index over `{3, 2, 2}` the moment node 2 spoke, dropped to
2, and the monotone rule then refused the 3s from nodes 3 and 4 — all four nodes of a completed
K4 stuck at 2 instead of 3.

Fixed by splitting the write from the reaction: new `install_announced_ceiling` writes only,
and one `lower_after_departure` pass runs over **every** node once the whole round has landed.
That pass does two jobs that look unrelated and are the same job — it is the ordinary
descent-after-departure for a node that did not reset, and it is where the deferred h-index
finally gets taken for a node that did. Without it the graph parks at its degrees, because a
reset node has no reason to speak a second time.

**2. Reset set != announce set (110 failing snapshots).** I argued during design that silence
is informative: a silent neighbour is saturated, so its stored value still bounds it. True —
and it assumes a value is *stored*. A node can **swap** a neighbour, gaining one as another
leaves, which leaves its degree and therefore `can_rise` completely unmoved. It genuinely needs
no reset. But its new neighbour holds `usize::MAX` for it, and `compute_coreness` reads an
unknown entry as *the holder's own degree* — a sound bound that nothing would ever tighten. So
the newcomer converges above the truth and stays there. Every one of the 110 failures was
above the truth, which is that signature; all were `union` memsize 1, where the adjacency is
rebuilt every snapshot and swapping is the common case rather than a corner.

Fixed with `owes_local_announcement` = `in_region || has_arrivals`. **A node resets because it
might rise; it announces because somebody cannot hear it.** Those are different conditions and
conflating them was the bug. Costs nothing on as-733 — every arrival there also grows a degree,
so the announce set came out at exactly the can-rise count — which is precisely why as-733
could not have caught it and the sweep had to.

### What the sweep still does not cover

Both existing generators redraw every edge independently every snapshot. That excludes the
regime as-733 is in on two counts: under `intersection` with a memory window of 5 an edge
almost never survives five consecutive draws, so most nodes sit at degree 0 and the aggregation
is barely exercised; and no node ever stays saturated and silent for a stretch, because its
whole neighbourhood is replaced each time. Added `evolving_stream` and
`exact_matches_baseline_on_evolving_streams` — a persistent edge set with 1..6 toggles per
snapshot over 12..30 snapshots. It is green, and it has not yet caught anything the others
missed; it was added while chasing a 2.55 % error on as-733 that turned out to be a **stale
binary** (`cargo test` builds its own harness, so a green suite and `target/release/` can be
different code). The coverage gap is real regardless of that false alarm.

### Consequences for the backlog

`local` makes several open items moot rather than solved, and they should be closed as such,
not quietly: #24 (the third mechanism holding the can-rise region down) is a question about the
growth loop, which no longer exists on this path; pinning (#20) is disabled under `local` by
`set_absorb_rule`, since `restore_pins` is only reachable from the tightening pass; and
ADR-0001's completeness argument is no longer what carries exactness here. The flood rules stay
in the binary and in the sweep — they are the measurement `local` is reported against.

---

## 2026-08-01 (step 2c) — Why the boundary cannot be believed: two falsified fixes and one real diagnosis

**Files:** `src/temporal_graph.rs` (comments only — both behavioural changes reverted)

No logic change survives this entry. What survives is the diagnosis, which replaces a wrong
story with a measured one and narrows the remaining gap to the baseline to a single
unidentified mechanism.

### The chain that costs the money

The can-rise flood's own region is **858** nodes per snapshot; the growth loop inflates it to
**3 805**. Every link from there to the message count is now verified:

> region inflates <- growth triggers are spurious <- the region converges above the truth <-
> the boundary announces a *degree* <- out-of-region nodes can undershoot the truth <-
> `lower_after_departure` reads stale estimates <- by rule R7 nothing else can tell a node its
> own coreness fell

So the inflation is not sloppiness. It is the price of the stale-estimate dilemma, reached
from a third direction.

### The previous entry's guess was wrong

That entry claimed the can-rise flood misses a riser in round one. **It does not.** Dumping
region membership against the baseline's `R` on the counterexample (`union` memsize 3 seed 0
snapshot 3): `R = [2]`, a single node, and node 2 is in the region after round one. Arrivals
were `[0, 1, 2, 4, 5]`. The round-one completeness claim holds on the very case that was
supposed to refute it.

What actually happens, from the ceiling dump after round one's descent:

```
(node, ceiling, in_region) = [(0,4,T) (1,4,T) (2,4,T) (3,4,F) (4,3,T) (5,4,T) (6,4,F) (7,4,T)]
truth                      = [ 5      5      5      5      3      5      5      5   ]
```

**Nodes 3 and 6 are outside the region, never rose (`prev = truth = 5`), and hold 4.** They
talked themselves down: `lower_after_departure` computes an h-index over stored estimates and
takes stale ones at face value, which it must, because R7 leaves no other way for a node to
notice its own fall. Under the shell rule that error stays local, because the node announces
`fresh_degree_bound()` rather than its ceiling. Remove the degree announcement and it
announces the 4, and the whole region follows it down.

**So the degree announcement is containment for out-of-region undershoot, not merely a hedge
against staleness.** That is the thing the earlier entry got wrong, and it is worth having
right: it means "make the boundary tell the truth" is a *harder* problem than "make the flood
reach further".

### Attempt two, and how far it got

If the undershoot is what makes the boundary untrustworthy, defer it: out-of-region nodes skip
`lower_after_departure` during the growth rounds and run it in the tightening pass instead.
They then hold `prev`, which is an upper bound for anything outside the region, so the boundary
may state its real value; falls are still found, one phase later, by a full descent.

**Random streams went from 603 failing snapshots to 24** — a 96% cut — and the seed 0
counterexample was fixed. But 24 is not 0. Every survivor is `union` at memsize 3 or 4, and
every one is a coordinated rise where the method lags the truth by exactly one (`[9,9,...]`
reported as `[8,8,...]`, `[10,...]` as `[9,...]`). So a third mechanism is also holding the
region down, and it is not the flood's reach and not the self-lowering undershoot.

Reverted, tree back to **743 964 messages, 0 mismatches over 534 502**, 10/10 green. The two
falsified arguments are written into the comment at the `descend_inner(true)` call site rather
than deleted, because the next attempt should start from them and not rediscover them.

### What this costs, stated plainly

Keeping the degree announcement keeps the region at 3 805 instead of 858 and the rounds at
2-3 instead of 1. That is most of the remaining distance to the baseline: at region 858 and one
round the arithmetic lands near 1 200 messages per snapshot against Montresor's 4 907, i.e.
roughly 4x *better* rather than 1.44x worse. One unidentified mechanism is standing between
those two numbers.

---

## 2026-08-01 (step 2) — The can-rise absorb rule: half the messages, and the growth loop is now the whole problem

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`, `src/main.rs`, `src/tests.rs`

Step 2 of the design from this session's grilling. Landed: the can-rise absorb rule and the
shell-free token. Tried and reverted: dropping the boundary discipline.

### The rule

`AbsorbRule::CanRise` absorbs a token at every node that **cannot rise** — one whose
previous coreness already equals its degree. Selected per graph instance by
`set_absorb_rule`, driven by `KCORE_ABSORB=shell|canrise` (and `KCORE_PINNING=0|1`), read
from the environment rather than from a positional argument because the CSV filename is
built from argument positions and a fifth argument would split a sweep across two sets of
files.

**Completeness is proved, not hoped for.** If `v` rises then `prev(v) < truth(v) <= deg(v)`,
so `R` is contained in the can-rise set; and the completeness theorem gives any riser a path
to an arrival lying entirely inside `G_new[R]`. That path therefore never leaves the can-rise
set, so a flood that stops at saturated nodes still reaches every node of `R`.

**The token loses its shell**, which is not cosmetic. `queue_reset_token` de-duplicates by
shell, so collapsing every shell to `UNIVERSAL_RESET` means a node that is the endpoint of
arrivals in several different shells owes **one** token instead of one per shell. The diary
already recorded that duplication as a real cost; this is what removes it.

### Measured — as-733, interval 7, memory 5, 105 snapshots, all exact (0 mismatches / 534 502)

| aggregation | baseline | exact, shell | exact, **can-rise** | change |
|---|---|---|---|---|
| intersection | 515 316 | 1 469 215 | **743 964** | **-49.4%** |
| half | 594 978 | 1 740 362 | **789 226** | **-54.7%** |
| union | 613 299 | 1 814 465 | **852 584** | **-53.0%** |

Best configuration in the project so far by a wide margin — the previous record was
1 459 666. Still 1.33-1.44x the baseline, so parity is not reached.

Where the intersection saving comes from:

| per snapshot | shell | can-rise |
|---|---|---|
| reset tokens | 11 979 | **5 735** |
| growth descents | 1 733 | 1 290 |
| tightening pass | 277 | **57** |
| iterations | 17.03 | **11.32** |
| region after the first flood | 1 847.6 | **858.4** |
| growth triggers / seeds | 713.6 / 2 701.8 | 825.6 / **4 596.8** |
| final region | 3 813.1 | 3 805.2 |

### The honest reading of that table

**The region did not shrink.** 3 805 against 3 813 — indistinguishable. The saving is almost
entirely the shell-free token halving the flood's per-round bill, plus a third fewer
iterations. Anybody reading "we made the region local" from this number would be wrong.

**But the theorem's prediction is confirmed where it applies.** The region *after the first
flood* is 858 on intersection, 982 on half, 1 035 on union — 22-26% of the ~3 933 live nodes,
squarely inside the 17-37% predicted from the raw daily files. The can-rise flood really is
small.

**The growth loop then inflates it 4.4x**, from 858 to 3 805, firing 826 triggers that push
4 597 seeds — *more* seeding than the shell rule does (2 702). So the cost problem has moved:
it is no longer the flood's reach, it is the growth loop undoing the flood's locality.

Those triggers are largely spurious by construction. A trigger fires when an in-region node
ends a round above its previous coreness, and during a growth round the boundary announces a
*degree* in place of its coreness, so the region converges somewhere above the truth and
nodes *look* as though they rose. The loop then drags in their neighbours.

### Rejected: dropping the boundary discipline under can-rise

The apparent fix, and the argument for it is short enough to be convincing: `flood_reset`
propagates transitively until no token is left, `R` is inside the can-rise set, and every
component of `G_new[R]` holds an arrival — so after round one the region contains all of `R`,
every node outside it satisfies `truth <= prev`, and it may announce its real coreness. That
is a tighter bound, it removes the tightening pass, and it removes the spurious triggers.

**It fails the sweep.** `union` memsize 3 seed 0 snapshot 3: seven of eight nodes rise 4 -> 5
together and the exact method reports 4 for all of them — a coordinated rise pinned down by
a node outside the region stating last snapshot's answer, which the monotone descent can
never lift again. So the premise is false: after round one the region does **not** yet contain
all of `R`. Which node the flood misses, and why the path argument does not cover it, is the
next thing to find out — the reasoning above has a hole in it and the sweep knows where.

Reverted. The degree announcement stays, because it cannot be too low whatever the region is
missing. The failed argument is written into the comment at the call site rather than deleted,
so the next attempt starts from the counterexample.

### Verification

10/10 green, and the deep sweep now runs **both** absorb rules — `Method::Exact` carries an
`AbsorbRule` and the three exactness tests loop over `EXACT_RULES`, doubling the sweep to
~1.7M node-snapshots (87 s). This matters: the pinning entry in this diary records a sweep
that went green while testing nothing because the harness never enabled the feature, and a
rule exercised only by the shipped default is a rule the sweep says nothing about.

Baseline and heuristic byte-identical on every aggregation (intersection 515 316 / 195 818).
`cargo fmt --check` and clippy clean apart from the pre-existing `nom v1.2.4` warning.

---

## 2026-08-01 (later still) — Pinning: exact, and a message wash, for a reason that matters

**Files:** `src/message_manager.rs`, `src/temporal_node.rs`, `src/temporal_graph.rs`,
`src/main.rs`, `src/tests.rs`, `CONTEXT.md`

Step 1 of the design settled in this session's grilling: let a saturated neighbour's value
survive a reset so it need not be re-announced. Landed alone, against the
already-established-exact method, so that a red sweep could only mean one thing.

### What it is

A node is **saturated** when `coreness == degree`. Since a coreness never exceeds a
degree, such a node is at the top of its range: it can only fall, and by rule R7 it is the
only node that can notice, and it does. So a neighbour holding its value has something
that stays a valid upper bound without being refreshed.

`Message` gained a `saturated` bit, set via a `mark_saturated` builder so the baseline's
and the heuristic's call sites are untouched by construction. `TemporalNode` gained
`pinned: HashMap<T, usize>`, populated by `install_ceiling_from` on the token path and by
`note_saturation` on the descent path — the latter only when the estimate map agrees with
what was announced, since a monotone receive may have refused the write and a lower number
carries none of the guarantee the pin asserts. Pins are pruned in `finalize_update`
alongside the estimate they annotate, so a neighbour that leaves and returns earns its pin
again. `TemporalGraph` gained a per-instance `pinning` flag; `main.rs` turns it on for the
exact instance only, which is what keeps the other two bit-for-bit identical.

### The first design was unsound, and the sweep said so immediately

The obvious form — exempt pinned entries from `clear_stale_estimates` so they simply
survive — **failed 892 snapshots**. The smallest case, `union` memsize 1 seed 2: at
snapshot 1 nodes 1, 2 and 4 all sit at `coreness = degree = 1`, announce saturation, and
node 5 pins them at 1. At snapshot 2 they rise to 3. Node 5 resets, and `apply_reset`
computes its new ceiling as an h-index over what survived — which now includes those
stale 1s — landing at 2 instead of 3. Nodes 1 and 4 do send their tokens and the estimates
do get refreshed to 3, but `install_ceiling_from` only ever lowers, so node 5 can never
climb back.

Setting the reset ceiling to `fresh_degree_bound()` instead cut it to 603 and did not fix
it, which located the real problem: *every* recompute reads pinned entries at face value,
so whichever neighbour's token arrives first can sink the node before the risers speak.

**The pin is eventually correct but prematurely readable.** A neighbour that rises is in
`R`, hence in the region, hence broadcasts — so the pin always does get refreshed. The
failure is purely that it is consumed before that happens, and against a monotone descent
one premature read is permanent.

### The form that works

Keep pins **out of `estimate` during the growth phase**, so they are unreadable exactly
while they are untrustworthy, and put them back with `restore_pins()` immediately before
the tightening pass — at which point the region has stopped growing, every riser is inside
it and has spoken, and a pinned neighbour that is *still* silent provably did not rise.
`clear_stale_estimates` therefore goes back to blanking everything, and `apply_reset` back
to `compute_coreness()`; both are once again exactly what they were before pinning.

One further correction, and it is the same class of error: the decision to excuse a
boundary node from announcing belongs to the **sender** holding the pin
(`holds_pin_for`), not to the receiver's belief that it is held. A node that reasons "I
announced while saturated, so everyone has me pinned" can be wrong — its value may have
been refused by a monotone receive — and would then stay silent while the sender has
nothing, leaving the sender converged above the truth with no correction.

### Measured: exact, and a wash

as-733, interval 7, intersection, memory 5. **0 mismatches over 534 502 comparisons**;
baseline **515 316** and heuristic **195 818** byte-identical, error histogram unchanged
(2 354 under / 2 192 over / 4 546).

| per snapshot | before | with pinning |
|---|---|---|
| reset tokens | 7 365 | **11 979** |
| growth-round descents | 4 675 | **1 733** |
| tightening pass | 1 859 | **277** |
| region | 3 339 | 3 813 |
| growth rounds | ~2.8 | 4.0 |
| growth triggers / seeds | 275 / 1 388 | 714 / 2 702 |
| **total** | **1 459 666** | **1 469 215** |

Boundary announcements skipped: 4 511.6 per snapshot.

**The descent phases collapsed — 686 070 messages down to 211 109 — and the token flood ate
every message of it, 773 325 up to 1 257 814.** Net −0.65%, i.e. very slightly worse.

The mechanism is clean and was predicted in the grilling: silencing the boundary means the
region converges *higher* during the growth rounds, so more nodes end above their previous
coreness, so more growth triggers fire (714 against 275), pushing more seeds (2 702 against
1 388), growing the region (3 813 against 3 339) over more rounds (4 against 2.8) — and the
flood is billed per region node per round.

### Verdict, per the agreed gate

Judged on **correctness alone**, which is what step 1 was for, and it passes: 11/11 green
including the 850 680-node-snapshot deep sweep with pinning actually enabled — the first
run of that sweep was **vacuous**, because `run_stream` built the exact graph without
calling `enable_pinning()`, and it went green while testing nothing. Fixed in `tests.rs`.

Kept, at message parity, because this is the regime where pinning looks worst. The saving
it produces is proportional to the boundary and the tightening pass; the cost it induces is
proportional to region × rounds. At an 85% region those cancel. Under the can-rise absorb
rule the region is bounded by the can-rise population — 17–37% — and there is no shell rule
and no boundary degree announcement for the interaction to feed on, so the 475 000 messages
pinning genuinely saves land on a flood a fraction of the size. **Step 2 is where it pays,
or does not.**

`cargo fmt --check` and clippy clean (only the pre-existing `nom v1.2.4` warning).

---

## 2026-08-01 (later) — Cache the adjacency; and what the heuristic's error really is

Two independent pieces of work: a 6.5× speedup with no behavioural change, and a
measurement that says what kind of guarantee the heuristic can and cannot be given.

### The adjacency cache — 360 s → 55 s

`get_neighbors()` walked every neighbour ever seen and called `.to_bitvec()` on each
one's memory window — an allocation per neighbour per call — and `degree()` was
`get_neighbors().len()`. Since `compute_coreness()` calls `degree()`, **every h-index
computed anywhere in the protocol paid for a full rescan of the node's history.**

The adjacency only changes inside `new_snapshot`, and nothing reads it between
`advance_time()` and `finalize_update()`. So it is now computed once, at the end of
`finalize_update`, into a new `adjacent: Vec<T>` field. `degree()` is a length lookup;
`get_neighbors()` clones the cache (the clone is load-bearing — callers in
`temporal_graph.rs` iterate it while mutating other nodes through the same `Vec`);
`neighbors_slice()` is the borrow-only form for read-only callers.

**as-733, interval 7: 359.93 s → 54.95 s wall, and every reported number identical** —
195 818 / 515 316 / 1 459 666 messages, 43.30 errors, 5.52 / 7.70 / 16.53 iterations, same
error histogram. Deep sweep green, 10/10, and the suite itself went 139 s → 56 s. Peak RSS
unchanged at ~550 MB.

Still unfixed and worse for long streams: `advance_time()` pushes one bit per neighbour
per snapshot, so the bitvecs grow forever although only the last `memory_size` bits are
read, and the push loop is O(neighbours ever seen) per node per snapshot. A
`memory_size`-bit ring buffer bounds both. Noted in `CLAUDE.md`.

### The heuristic's error is two-sided, small, and locally invisible

Instrumented direction, magnitude and a candidate certificate. Over the whole as-733 run
(4 546 wrong node-snapshots, 43.3 per snapshot, ~1.1%):

| | |
|---|---|
| under-estimates | 2 354, max gap **3**, mean gap 1.62 |
| over-estimates | 2 192, max **2** |
| nodes failing the local fixpoint test | **0** |

Three things follow.

**It is not a lower bound.** Nearly half the errors are over-estimates, so the heuristic's
output cannot be sold as a conservative k-core. That is worth knowing before anybody
builds on it.

**But the error is tightly bounded in magnitude** — never more than 3 below or 2 above,
against corenesses in the tens. A statement of the form "the value is within ±3" is
defensible on this dataset in a way that "within 5% of nodes" is not.

**And the free certificate has exactly zero power.** The test is local and costs nothing:
a node compares its own value against the h-index of what it believes about its
neighbours, and any mismatch would witness an error, because the only fixpoint of that
operator is the true coreness (proof in the next section). It fires **0 times while 4 546
values are wrong.** Every node is perfectly consistent with what it believes; the errors
live entirely in the *beliefs*, which are stale. Nothing local can see them.

### What is provable, and what is not

**Theorem (fixpoint).** Let `H(f)(v)` be the h-index of `{f(u) : u ∈ N(v)}`. If
`f(v) ≤ H(f)(v)` for every `v`, then `f ≤ c*` pointwise; if `f = H(f)`, then `f = c*`.
*Proof of the first part.* Fix `j` and let `S = {v : f(v) ≥ j}`. Each `v ∈ S` has at least
`f(v) ≥ j` neighbours `u` with `f(u) ≥ f(v) ≥ j`, so at least `j` neighbours inside `S`.
So `S` has minimum degree `≥ j` and `S ⊆ j`-core, i.e. `f(v) ≥ j ⇒ c*(v) ≥ j`; take
`j = f(v)`. The second part follows since `c*` is a fixpoint and the downward iteration
from the degree converges to the greatest one. ∎

**Theorem (no instance-independent bound).** Take `K_n` minus one edge: every coreness is
`n − 2`. Insert that edge and every coreness becomes `n − 1` — *all `n` nodes rise at
once*, and as the `k4_minus_edge` trace in the earlier entry shows, no node has local
evidence of it. So any method that cannot detect a coordinated rise is wrong on 100% of
nodes on this family, and **no bound of the form "never more than x% wrong" holds for any
fixed method of this shape.** ∎

Together these say where a guarantee can be bought. The fixpoint theorem is stated over
*true* neighbour values; the certificate measured above evaluates it over *stored* values,
which is why it is vacuous. Make the stored values current — announce every change to every
neighbour, which is precisely the selective-send saving the heuristic gives up — and the
same test becomes a valid, message-free certificate: either it fires nowhere and the
snapshot is provably exact, or it names the nodes to repair. The obligation is
`|changed nodes|` broadcasts per snapshot, measured at 243 on as-733 against the
heuristic's ~1 865, so roughly +13% for a checkable guarantee. **Untested — this is the
next experiment, not a result.**

### Verification

10/10 green including the deep sweep, `cargo fmt --check` and clippy clean. as-733
interval 7 output byte-identical to the pre-cache binary on every metric.

---

## 2026-08-01 — Why the region is 85% of the graph, and what that costs

Four measurements and three rejected designs. Net logic change to the shipped method:
**none** — change 4 (the tighter boundary bound) is measured and kept, everything else in
this entry was tried and reverted. The value of the day is the diagnosis, which changes
what is worth trying next.

### Change 4 measured: a wash

`send_degree_backup` announcing `fresh_degree_bound()` instead of the raw degree:
**1 459 666 messages against 1 469 664**, 0.7%. Region 3338.8 from 3362. Kept — it is
strictly tighter and costs nothing — but it is not a lever.

The reason it does nothing is worth recording: `fresh_degree_bound()` of a *leaf* is 1,
and so is its degree, so for the overwhelming majority of as-733's boundary the two
bounds were already identical. It only bites on high-degree boundary nodes, and there are
few of them.

### Where the messages actually go

Instrumented `exact_cost` by phase and `exact_region` by provenance. Per snapshot, on
as-733 at interval 7 with 3933 live nodes:

| | per snapshot |
|---|---|
| baseline, everything | 4 907 |
| exact: reset tokens | **7 365** |
| exact: growth-round descents | 4 675 |
| exact: tightening pass | 1 859 |
| region | 3 339 |
| first flood alone | 1 848 |
| growth triggers firing | 275 |
| seeds those 275 push | 1 388 |
| **region nodes with `degree == previous_coreness`** | **2 468** |

Two things follow immediately. First, **the token flood alone costs 1.5× the baseline's
entire bill**, so no per-node saving can win while the region is 3 339 — the region size
is the only lever that matters. Second, **74% of the region provably cannot rise**: a
coreness never exceeds a degree, so a node already at its degree is not in `R` at all.

### Rejected design 1: growth by local evidence instead of flooding

The idea: drop the multi-hop flood entirely. Let each node raise itself when its own
h-index over its current estimates climbs above what it claims (`raise_to_support`), send
one hop of ceilings, descend, repeat. Sound-looking, because estimates are over-estimates
and an h-index is monotone, so a node of `R` cannot fail to notice its own rise.

**It fails on `k4_minus_edge`, and the reason is structural: a coordinated rise has no
local witness.** K4 minus an edge has every coreness 2; restoring the edge makes them all
3. Node 3 needs three neighbours at 3 to justify 3, but nodes 1 and 2 are themselves
still claiming 2 — every estimate in the neighbourhood is the stale 2, so nobody's h-index
moves, and the whole clique sits at 2 for ever. Only an optimistic reset to a bound
nobody can justify locally breaks the symmetry. **This is what the reset flood is for**,
and it cannot be replaced by local inference. Reverted in full.

### Rejected design 2: prune the flood at nodes that cannot rise

Given the 2 468 number, the obvious move: `can_rise()` is `previous_coreness < degree()`,
and a node failing it absorbs the token instead of relaying, and is skipped when the growth
loop seeds. The completeness theorem licenses stopping there — no component of `R` reaches
an arrival through a node outside `R` — so the flood loses nothing it was looking for.

It fails, and chasing it down produced the finding that matters. Bisected to the growth-seed
site alone, then reduced to seed 27 of the random streams, memsize 1, union — `snapshot 1`
is `(0,3)(0,4)(1,2)(1,3)(1,4)(1,5)(2,3)(2,5)(3,5)` and `snapshot 2` adds `(0,1)(0,5)(2,4)`
and drops `(3,5)(1,5)`… giving `prev = [2,3,3,3,2,3]` and `truth = [3,3,3,3,3,2]`:

- Node 3 has `prev = degree = 3`, so `can_rise()` is false, and it is right: node 3 does
  not rise.
- But node 3 holds `estimate[0] = 2`, a correct record of node 0's *previous* coreness —
  and node 0 is rising from 2 to 3 this snapshot.
- Node 3 also lost a neighbour, so `lower_after_departure` runs, recomputes over that
  stale 2, and talks node 3 down to 2.
- Every node in that 3-core needs three supporters, so one wrong drop collapses all five
  to 2. Exact reports `[2,2,2,2,2,2]`.

Being reset was what saved node 3: `apply_reset` blanks stale estimates, and a blank reads
as the node's own degree, which is a bound. **So the flood's job is not only to find `R`.
It is to stop every neighbour of a riser from reasoning off a stale value.** That is the
real lower bound on the region — not `R`, and not the disturbed shell, but everything
adjacent to a riser, closed up under the shell rule. On as-733 that is 85% of the graph,
and it is not slack.

### Rejected design 3: let the boundary blank without being reset

The repair suggested by the above: an absorbing node blanks its stale estimates too
(`hold_without_reset`), so it cannot reason off them, while still keeping its value and
not relaying. The small tests go green — all 9 — and **the deep sweep fails 5 of 850 680**.

The code already explains why, in `fresh_degree_bound`'s own doc comment: *"Blanking the
stale entries for real would be simpler, but this node still needs them to notice its own
coreness falling, and nothing would refill them."* A node that blanks reads its own
h-index as its degree, and a node that lost a neighbour then cannot see its own fall, with
no message anywhere in the protocol that would tell it. Stale estimates are simultaneously
required to detect a fall and unsafe for computing a rise, and the shipped code resolves
that by making the flood reach far enough that the unsafe case cannot arise. Reverted.

### What this means for the message count

The three rejections are all the same wall from different sides. Given this protocol
shape — monotone descent, rises carried only by resets, and a node's own fall detectable
only from its stored estimates — the reset region cannot be smaller than the neighbourhood
of the risen set, and the cost cannot be below one message per region node. On as-733 at
interval 7 that floor is around 3 339 against the baseline's 4 907: **a 32% saving is the
ceiling of this design, not a 4× one.**

Getting past it means changing what a reset *costs* rather than how far it reaches. The
one candidate that survives the above is **pinning**: 63% of live nodes have
`coreness == degree`, so a neighbour that has been told once "I am at my degree" could
keep that value across resets without needing it re-announced, because such a node can
only ever fall and will announce when it does. That removes the announcement obligation
the flood's blanking creates, which is the term the region size multiplies. It needs one
sticky bit per estimate and one bit on the announcement, and it is the next thing to try.

### Verification

`cargo test --release -- --include-ignored` — 10 green, deep sweep included, on the
restored tree. as-733 interval 7: 0 mismatches over 534 502 comparisons, 1 459 666
messages. Baseline 515 316 and heuristic 195 818 unchanged, as they must be.

**State of the tree:** changes 1, 2 and 4 are in; change 3 stays reverted. Best measured
configuration remains **1 459 666 messages (−183.3%)**. New in the tree: the
`exact_region` provenance counters and their printout, which are diagnostics only.

---

## 2026-07-31 — Cutting the message count: a completeness theorem, and four changes

**Files:** `src/temporal_graph.rs`, `src/temporal_node.rs`, `src/message_manager.rs`,
`src/main.rs`, `src/tests.rs`

### Why

The exact method cost 4.13× the baseline on as-733 at interval 7 (2 128 754 against
515 316). The interval is fixed, so the cost has to come out of the algorithm. The
arithmetic that frames everything below: **the baseline spends only ~1.25 messages per
live node per snapshot** — every node announces its degree once, then ~0.25 more as the
descent settles — while the exact method was spending 5.3. Beating it therefore requires
either fewer messages per region node or a smaller region, and nothing else counts.

### The result that reframes the design space

ADR-0001 recorded the batch case as unproven and leaned on the growth loop. That lean is
safe, and provably:

> **Theorem.** Let `prev` be coreness on the previous aggregated graph, `truth` on the
> current one, `A` the nodes with at least one arrival, and `R = {v : truth(v) > prev(v)}`.
> Every connected component of the current graph induced on `R` contains a node of `A`.
>
> *Proof.* Suppose component `C ⊆ R` has `C ∩ A = ∅`. Let `k = min_{z∈C} truth(z)`,
> attained at `z₀`, so `prev(z₀) < k`. Let `S` be the current k-core (it contains `z₀`),
> `O` the previous k-core, `T = (S ∩ C) ∪ O`. Every node of `T` has at least `k`
> *previous* neighbours inside `T`: for `w ∈ O` by definition of the k-core; for
> `z ∈ S ∩ C`, `z ∉ A` so `N_new(z) ⊆ N_old(z)`, and each of its ≥ `k` current
> neighbours `y ∈ S` is either in `R` — hence in `C`, hence in `S ∩ C` — or has
> `truth(y) ≤ prev(y)` with `truth(y) ≥ k`, hence `prev(y) ≥ k`, hence `y ∈ O`. So `T` is
> a previous-graph subgraph of minimum degree ≥ `k`, so `T ⊆ O`, so `prev(z₀) ≥ k`.
> Contradiction. ∎

**Corollary.** With `sources = A` and the unconditional seeding in the growth loop, every
node of `R` ends the snapshot in-region **for any absorb test whatsoever, including
"absorb always"**: `A` is in-region after round 1; an in-region node of `R` holds a
ceiling ≥ `truth > prev` at the end of every round, so it fires the trigger every round;
firing seeds all its out-of-region neighbours; and the theorem guarantees an `R`-path from
any risen node back to `A`, so the loop cannot halt while that path still crosses the
region boundary.

So **the absorb test is a pure cost dial, not a correctness mechanism.** This closes the
gap ADR-0001 flagged, and it means the flood may be made *smaller* without risking
exactness — the opposite direction from everything tried before.

**Falsified as predicted.** `absorbs_reset_token` set to `!in_region` (absorb everything,
region = arrival endpoints, grown only by the loop): deep sweep green, 850 680
node-snapshots, 0 mismatches. Reverted afterwards.

### The measurement that says where the ceiling is

New diagnostics in `main.rs`, inert: how many nodes the *baseline* moved per snapshot
(risen / fallen), how many arrivals a snapshot brings, and the exact method's messages
split by phase (tokens / growth descents / tightening pass).

On as-733 at interval 7, per snapshot: **176 nodes risen, 67 fallen, on 254 arrivals, out
of 3933 live nodes — and a reset region of 3362.** The region is **19× the set of nodes
whose coreness actually moved**, and 85% of the live graph. That is the whole cost problem
stated in one number.

### The four changes

**1. `apply_reset` keeps what it was told this snapshot** (`clear_stale_estimates`, new;
`clear_estimate` untouched because `run_full_coreness` uses it). Every value received
during the current snapshot is already a valid over-estimate — a sender inside the region
announces a ceiling the region keeps at or above the truth, one outside announces a bound
on its degree, and the tightening pass only lets provably unaffected nodes speak. Only a
value carried over from an *earlier* snapshot can be stale-low, and that is the one case
the flood must blank. The reset ceiling becomes `compute_coreness()` over what survives
rather than the raw degree: at most the degree, equal to it when nothing survives, and
still above the truth.

**2. The reset token carries the sender's ceiling** (`Message::new_with_ceiling`,
`install_ceiling_from`). A token used to say only "forget me, I may have risen", and the
sender then had to send the number in a second broadcast — `apply_reset` marked itself
changed, and a node that kept its value called `schedule_announce`. Both are gone: the
forward *is* the announcement. The install is unconditional, unlike the monotone baseline
receive, because a node that has just reset may be on its way up; it recomputes and lowers
afterwards, or the value would sit in the map doing nothing.

This is the one change whose gain is partly definitional: two broadcasts to the same
recipients in the same logical instant become one, still charged 1. Approved explicitly as
a modelling decision, and it needs the `Message` struct to carry a second field rather
than bit-packing the `i32`, so nobody can claim the encoding was gamed. **It invalidates
ADR-0001's sentence "Tokens are charged at the normal broadcast rate (1 each)"** — the ADR
still needs updating.

**3. A node forwards each shell at most once per snapshot** (`claim_forward`,
`forwarded_shells`) — **tried, measured, reverted.** The reasoning was that every growth
round re-sweeps the entire region, so a per-snapshot memo would leave one token per region
node instead of one per round; a second forward of the same shell reaches exactly the
neighbours the first reached and tells them exactly what it told them, and by the corollary
rounds are all it can cost. Both halves of that are true and it worked as designed — growth
rounds collapsed from 2.77 to **1.3** and iterations from 16.5 to **8.56**, at last matching
the baseline's 7.7. And messages went *up* by 185%, to 4 188 621.

The error was in the unit. Being per-*shell* rather than a single bool, the memo lets a node
forward one token per distinct shell it hears in a round, where `begin_visit` allowed one
token per round full stop. as-733 has enough distinct shells for that to cost about ten
tokens per node instead of 2.77, and the region grew to 3792 (96% of the live graph) as a
side effect. Call sites reverted; `claim_forward` is kept but unused, because the
round-collapsing effect is real and may be worth having behind a cap on how many shells one
node forwards at once.

**4. The boundary announces an h-index, not a degree** (`fresh_degree_bound`). A node of
degree 500 whose neighbours are mostly leaves has a single-digit coreness, and announcing
500 tells its neighbours nothing they can use — the h-index of a `deg`-entry multiset is
unchanged by capping any entry at `deg`, so an announcement at or above the receiver's own
degree is informationally identical to silence. The h-index over what the node has heard
*this snapshot*, with anything older replaced by its own degree, is at most the degree and
usually far below it, and it is still unconditional: it cannot drop below the h-index of
the true values, which is the coreness. Read-only on purpose — blanking the stale entries
for real is simpler but the node still needs them to notice its *own* coreness falling,
and nothing would refill them.

### Effect on results

as-733, interval 7, intersection, memory 5, 105 snapshots. Baseline 515 316 messages
throughout; baseline and heuristic totals byte-identical at every step (195 818 / 515 316).

| | exact messages | vs baseline | region | rounds | iters |
|---|---|---|---|---|---|
| before | 2 128 754 | −313.1% | 3362 | 2.77 | 17.84 |
| absorb-always (rejected) | 3 126 861 | −506.8% | 2714 | 4.6 | 26.79 |
| + change 1 | 2 122 734 | −311.9% | 3362 | 2.77 | 17.41 |
| + change 2 | **1 469 664** | −185.2% | 3362 | 2.77 | 16.46 |
| + change 3 (reverted) | 4 188 621 | −712.8% | 3792 | 1.30 | 8.56 |
| + change 4 | not yet measured | | | | |

**State of the tree:** changes 1, 2 and 4 are in; change 3 is reverted. The best measured
configuration is 1 469 664 messages (−185.2%), which is changes 1 + 2. Change 4 is sound
and the sweep is green on it, but its as-733 number is still to be taken — that is the one
run to do next.

Two findings worth keeping, both negative:

**Absorb-always is worse, and its region is still 2714.** Minimising the flood costs more
than it saves: rounds go 2.77 → 4.6 and messages up 47%. More important than the message
number is the region: with the flood reduced to nothing, the *growth loop alone* still
drags in 2714 of 3933 nodes, against 176 that genuinely rose. **The flood is not what makes
the region large — the growth trigger is.**

**And the trigger is spurious because as-733 is small-world.** A region node's ceiling ends
above `previous_coreness` whenever a loose bound reaches it, and the loose bounds live at
the boundary. With a diameter around 4 every region node is two or three hops from the
boundary, so the whole region converges above the truth, so nearly every region node fires,
so the region grows until the boundary is far enough away not to matter — which on this
graph means "until the region is the graph". That is the mechanism behind the 19×, and it
is why change 4 attacks the boundary bound rather than the flood.

**Verification.** `cargo test --release -- --include-ignored`: 10 passed, 0 failed, deep
sweep included, at every step. New fixture `absorb_then_reset` (below). `cargo fmt --check`
clean; `cargo clippy --release` clean apart from the pre-existing `nom v1.2.4` dependency
warning.

### A fixture for a hazard change 2 would otherwise have introduced

`absorb_then_reset_stream` in `src/tests.rs`: 6 nodes, `union`, memory 1. Snapshot 1
`(0,1)(0,2)(1,2)(1,3)(2,3)(5,0)(5,1)(5,4)` gives `[2,2,2,2,1,2]`; snapshot 2 adds `(4,2)`
and `(0,3)` for `[3,3,3,3,2,2]`. Node 5 is reached by both arrivals' tokens — it absorbs
shell 1 (its previous coreness is 2) and resets on shell 2. Without change 1, the reset's
`clear_estimate` wipes the value shell 1's token delivered, and node 4 — whose degree
already equals its coreness — never speaks again, so node 5 converges to 3 against a truth
of 2. The fixture is worth keeping whatever happens to change 2, because it pins the rule
that a reset must not discard what this snapshot has already established.

---

## 2026-07-31 — A growth round no longer re-resets the region it already holds

**Files:** `src/temporal_graph.rs`, `src/temporal_node.rs`

### Why

Per-snapshot numbers from the as-733 prefix made the cost structure unambiguous. In the
four snapshots with no arrivals the exact method sent 27–133 messages against the
baseline's ~3800 — 97–99% saved. Every message of the loss was in the three snapshots
that *had* arrivals, where the method ran 21–26 descent iterations against the
baseline's 8–9. The cause: each growth round re-reset every node already in the region
back to its degree, so every round re-descended from the top.

### The change

`reset_this_round` now means "the flood has reached me this round" rather than "I have
restored my ceiling this round", split out as `begin_visit()`. A node the region already
holds forwards the token — which is what keeps the flood connected and terminating — but
keeps the value it has, because the region maintains `ceiling ≥ coreness` throughout and
that value is therefore already a valid starting point for the next descent. Restoring it
to the degree only made the descent climb back down the same distance.

### Two things that had to go with it

**Sources must queue their token even when already visited.** One node can be the
endpoint of arrivals in two different shells and owes its neighbours a token for each.
The old code always queued for sources; folding the queue behind the visit check dropped
the second token. 67 failing snapshots, all under-estimates.

**Keeping a value is not the same as staying silent.** Forwarding a token makes every
neighbour blank what it believed about the forwarder (`forget_estimate_of`), and a reset
used to re-announce implicitly by marking the node changed. A node that keeps its value
has to announce explicitly, or its neighbours read the blank as unknown — which
`compute_coreness` substitutes with their own degree — and converge too high with nothing
to correct them. 55 failing snapshots, all over-estimates.

Both were found by the sweep, and the second one is the same lesson as the boundary
announcement one entry below, in a new place: **every blanking needs a matching
announcement.** Worth stating as a rule, because it has now been violated twice in two
different mechanisms.

### Effect on results

Exact method only; baseline and heuristic untouched.

| fixture | before | after |
|---|---|---|
| near-cliques, 1 arrival/snapshot | 80.32% saved | 80.35% saved (only ever 1–2 rounds) |
| homogeneous random, 25 arrivals/snapshot | −126.6% | **−88.0%** (region 4286 → 2666, iters 15.0 → 12.9) |
| as-733 prefix, interval 7 | −41.3% | **−35.4%** (region 1808 → 1137) |
| as-733 full, interval 7, 105 snapshots | −338.8% | **−313.1%** (region 7419 → 3362, iters 21.7 → 17.8, wall clock 7m09 → 3m49) |

Note the shape of that last row: the region and the runtime nearly halved while the
message count barely moved. The re-reset was costing *iterations*, and the messages are
dominated by the first descent of each round plus the tightening pass, which this change
does not touch. If the arrival snapshots are to get cheaper it has to come from fewer
growth rounds, not from cheaper ones — mean 2.77 rounds per arrival snapshot on as-733.

**Verification.** `cargo test --release -- --include-ignored`: 9 passed, 0 failed, deep
sweep included. Exact method still exact on the full dataset: 0 mismatches over 534 502
comparisons.

---

## 2026-07-31 — The k-shell absorb test works. `SHELL_ABSORPTION = true`, exact and local

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`

Supersedes the entry below, which left this gated off. The deadlock it described is
solved by the second of its two candidate fixes, plus one piece that candidate was
missing. Deep sweep green: 7200 streams, 850 680 node-snapshots, zero mismatches, with
absorption **on**.

### The fix, in three parts

**1. A node outside the region announces its degree, never its coreness**
(`send_degree_backup`, and `descend_inner(guard_boundary)` which chooses between it and
`send_coreness_backup`). This is the candidate fix recorded below. The reasoning that
made it worth trying: `deg(v) ≥ coreness(v)` holds unconditionally, whereas
`previous_coreness(v)` is an upper bound only for a node that is genuinely unaffected —
which is exactly the thing in dispute while the region is still growing. A bound that
cannot be too low cannot pin the region, so the region is free to rise, so the growth
trigger fires, so the boundary gets pulled in. The deadlock is broken at its first link
rather than its last.

Note this needs no new message encoding: a degree travels on the ordinary broadcast
path in the coreness field, and the receiver does not care which it got — it is
consuming an upper bound either way.

**2. The tightening pass** (end of `run_exact_coreness`). Part 1's cost is that the
region converges *above* the truth: its view of the boundary is a degree, not a
coreness. This is the "opposite error" the entry below flagged as the risk, and it is
real — with only part 1 in place the sweep failed on 2 snapshots, both over-estimates
(`exact=[…,2,…]` against `baseline=[…,1,…]`). Once the region stops growing, every node
it did not reach is established as unaffected, so its coreness is trustworthy again: the
boundary announces for real and one plain `descend()` runs. Starting from a state that
is pointwise at or above the truth, that descent lands on the truth — the same argument
as the baseline's, which is why the final pass is the *unguarded* `descend`.

**3. A degree announcement is a deferral, not a substitution** (`owes_announcement`,
`settle_announcement`). The bug that part 2 alone did not fix. `send_degree_backup`
clears `changed`, so a node that announced a degree has *spent* the announcement it
owed — and a node whose own coreness fell during a growth round would therefore never
tell anyone, since nothing would set the flag again. Recording the debt and paying it
in the tightening pass is what makes the substitution safe. Without it the sweep failed
on exactly the snapshots where a node outside the region fell.

The set of nodes owing an announcement turns out to be the right set to tighten anyway:
it is the region's boundary plus any outside node whose value moved. Everyone further
out never spoke and stays silent, which is where the locality comes from.

### Two tightenings tried and rejected, both on evidence

**Support pruning in the absorb test — sound but counterproductive.** Sitting in shell
`k` is necessary to leave it but not sufficient: a node also needs `k + 1` neighbours at
`k` or above. Adding that test (counting `estimate` entries, unknown counted as support)
keeps the sweep green — and makes the results *worse* in both regimes: 74.9% messages
saved instead of 80.3% on the heterogeneous fixture, −231% instead of −127% on the
homogeneous one, with more growth rounds (up to 4, against 2) and a larger final region.
The mechanism is a trap worth remembering: absorbing earlier leaves a *looser* boundary
around a smaller region, the region then converges further above the truth, more nodes
appear to have risen, and the growth loop drags in more than the absorptions saved.
Locality bought at the boundary is paid for in growth rounds. Removed.

**Gating the growth seeding on the same support test — unsound.** Deep sweep, 3
failures, all under-estimates (e.g. `union`/`half`, memory 2, seed 206, n = 21, density
1/8, snapshot 3: nodes 1 and 10 at 2 against a baseline of 3). The reason is structural
and worth stating, because the test looks identical to the one that is fine in the
absorb path: **the growth loop is the only thing that corrects an over-optimistic
absorb decision, so it cannot itself be gated on the same evidence.** The estimates it
would read can be arbitrarily stale-low — a neighbour that rose in an *earlier* snapshot
had its higher value rejected by this node's monotone receive and never retried — so the
support is undercounted and the node is never pulled in. Blanking the risen neighbour's
estimate first (which is correct on its own terms) does not rescue it; the staleness is
older than this snapshot. `could_rise` was written for this and is now deleted.

### Effect on results

The exact method's numbers change completely; baseline and heuristic are untouched
(verified byte-identical against the pre-change binary on `graph_temp.txt` across four
configurations, the delta fix of two entries below being the only difference).

Measured on two synthetic 12-snapshot fixtures, both exact, neither yet a real dataset:

| fixture | structure | savings vs baseline | avg region | growth rounds |
|---|---|---|---|---|
| 675 nodes, 30 near-cliques of sizes 8–37 on a path, 1 arrival + 1 departure per snapshot | many distinct shells | **80.3% saved** | 93 of 675 | 1–2 |
| 3000 nodes, random, avg degree 6, 25 arrivals + 25 departures per snapshot | shell 4 holds 2388 of 2996 nodes | **−126.6%**, i.e. 2.3× the baseline | 4286 (counts re-resets) | 1–2 |

So the savings are entirely a function of how the shells are distributed and how many
arrivals a snapshot brings. This is intrinsic to the k-shell characterisation, not an
implementation defect: when 80% of the graph sits in one shell, the disturbed shell's
connected component *is* the graph, and the exact method pays the baseline's descent
plus the flood plus a second descent per growth round. ADR-0001 already committed to
"average-case savings at exactness, not worst-case"; these are the first numbers on
either side of that.

**Verification.** `cargo test --release -- --include-ignored`: 9 passed, 0 failed.
Clippy clean (one pre-existing dependency warning from `nom`), `cargo fmt --check`
clean. `--release` binary rebuilt before every measurement — an earlier round of these
numbers was measured against a stale binary, since `cargo test` does not rebuild it.

---

## 2026-07-31 — Attempt the k-shell absorb test; two mechanisms fixed, one unsolved. Gated off

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`

**Status: `SHELL_ABSORPTION = false`.** The exact method is exact and non-local. The
locality work is *not* done. Everything below is preserved because two of the three
mechanisms it turned up are needed regardless, and the third is the open problem.

### What the tightening was

`absorbs_reset_token` returns true — ending the flood along that branch — for a node
whose `previous_coreness` is not the shell `k` the token names, `k` being
`min(prev(u), prev(v))` over the arrival edge. Standard single-edge core-maintenance
theory: an edge appearing between nodes of coreness ≥ k can only disturb the nodes
sitting exactly at k.

### Two mechanisms this exposed, both kept and both live

**1. A reset has to invalidate the neighbours' beliefs about the resetting node**
(`forget_estimate_of`). A node that resets may move *up*; the descent only ever
accepts values that move *down*; so any stored value for a resetting node is a floor
that no later message can lift. Every node a reset token reaches now blanks its
estimate of the sender, absorbing or not. Unknown is safe because `compute_coreness`
substitutes the holder's own degree, which bounds any coreness from above.

Found via: union, memory 1, 6 nodes, snapshot 2 with prev corenesses
`[2,3,3,3,2,3]`. Node 3 (prev 3) lost a neighbour and lowered itself to 2 using a
stored estimate of 2 for node 0 — while node 0 was about to rise to 3. Under the
component-wide flood node 3 was reset anyway and the bad value was overwritten; with
absorption it survived, and being monotone the descent could never undo it.

**2. Departure-lowering has to happen after the flood, not before**
(`lower_after_departure`, moved out of the bootstrap). Same root cause: run first, it
lowers using stored values for neighbours that are about to rise. Run after, those
values have been blanked, so what it computes is still an upper bound. This is also
why the ordering argument in the previous entry needed revisiting, exactly as that
entry warned.

**3. A node already in the region must never absorb** (`in_region`, persisted across
growth rounds rather than cleared per round like `reset_this_round`). Once a node has
risen during a snapshot it no longer sits in the shell `previous_coreness` records, so
testing against that number excludes it from precisely the flood it now belongs to.

Found via: union, memory 2, 7 nodes forming K₇, prev corenesses `[4,5,5,5,5,5,5]`,
truth 6 everywhere. Round 1 floods shell 4; node 0 rises 4→5. Round 2 floods shell 5
and node 0 absorbs it, because its `previous_coreness` is still 4. It stays at 5 and
drags all seven nodes to 5. Region growth stalls exactly one short of the answer.

Together these took the deep sweep from 108 failing snapshots to 2.

### The unsolved mechanism

Deep sweep, 850 680 node-snapshots: **2 failures**, both the same graph and the same
snapshot — `union` and `half`, memory 3, seed 2, n = 7, density 2/8, snapshot 1;
baseline `[3,3,3,3,·,3,3]`, exact `[2,2,2,2,·,2,2]`.

The deadlock is mutual, between the boundary announcement and the growth trigger:

- An absorbing node at a shell *below* `k` announces its own coreness, which is
  correct for the previous snapshot but stale-low if a batch of arrivals means it too
  should rise. `schedule_announce` exists precisely so the boundary speaks, and here
  what it says is wrong.
- That stale-low value pins the region's nodes at their old value. So they never end
  above `previous_coreness`.
- The growth trigger fires only when a region node *rose*. It does not fire. The
  boundary node is never pulled into the region, and never learns better.

This is the batch-interaction gap ADR-0001 flagged as unproven, now with a concrete
witness. The single-edge theorem does not cover it: with a batch, a node outside shell
`k` genuinely can rise, and `min(prev(u), prev(v))` under-covers.

Candidate fixes, neither yet sound, recorded so the next attempt does not restart:

- *Widen the growth trigger.* Firing on "any region node changed" does not help — in
  this witness the region nodes end exactly at `previous_coreness`, so they neither
  rose nor changed. Firing unconditionally on "the region has a boundary" degenerates
  to flooding the component, which is where we already are.
- *Have absorbing nodes announce their degree instead of their coreness.* An
  unconditional upper bound, so it can never pin a neighbour too low, and the region
  would then be free to rise — which would in turn let the growth trigger fire and
  pull the boundary in, self-correcting. The risk is the opposite error: if no growth
  round follows, the region converges too *high*, and an over-estimate is just as
  wrong. Needs the sweep to arbitrate.

**Effect on results.** None. With the gate off, behaviour is identical to the previous
entry: exact method exact, no locality, message cost close to the baseline's.

**Verification.** Full suite green with `--include-ignored`: 9 tests, deep sweep 7200
streams / 850 680 node-snapshots, zero mismatches. Baseline and heuristic stdout on
`graph_temp.txt` across four configurations unchanged.

---

## 2026-07-31 — Add the exact method (`run_exact_coreness`), flooding the whole component

**Files:** `src/temporal_node.rs`, `src/temporal_graph.rs`, `src/main.rs`,
`src/tests.rs`

### What was added

**Node state** (all of it read only by the exact method):

- `previous_coreness` — the ceiling the node converged on at the end of the previous
  snapshot, frozen for the whole of the current one by `commit_previous_coreness()`.
  Needed as a stable reference: it is the shell number the absorb test compares
  against and the value the growth check measures a rise from. Using the live
  `coreness` field for either would compare against a value that moves underneath
  the comparison.
- `arrivals` — neighbors that entered the aggregated adjacency at this snapshot.
  Deliberately *not* `new_neighbors`: that field doubles as the heuristic's
  "queued to contact" list (`check_if_missing_ping` writes non-arrivals into it), so
  it cannot be read as a record of arrivals. Populated in
  `add_neighbor_latest_timestamp` next to the existing `new_neighbors.push`, cleared
  in `advance_time`. Zero effect on the heuristic.
- `pending_resets` / `reset_this_round` — flood bookkeeping.

**`descend()` extracted** from `run_full_coreness` and now shared by both. This is a
pure refactor: `run_full_coreness` is `descend()` plus its init and its activated-node
tally, byte for byte. Verified by capturing full stdout on `graph_temp.txt` across
four configurations (`5 union 5`, `5 half 3`, `3 intersection 2`, `10 union 1`)
before and after — `diff` reported no difference. Sharing it rather than copying is
deliberate: "the exact method reuses the baseline's descent" has to be true of the
code and not just of the comment.

**`flood_reset()` and `run_exact_coreness()`.** Per snapshot:

1. Bootstrap. Isolated nodes go to `usize::MAX`. A node with no previous answer
   takes its degree, which is why the first snapshot is equivalent to a full
   recompute. A node that only *lost* neighbors recomputes its own h-index and
   lowers itself if it dropped (see the bug below).
2. Reset. Sources are the nodes with arrivals; for each arrival edge the shell that
   can be disturbed is `min(prev_coreness(self), prev_coreness(other))`. Each source
   restores its ceiling to its degree, clears its estimates, and broadcasts a reset
   token. A receiver either absorbs the token or resets and forwards it. One reset
   per node per round, which terminates the flood.
3. Descend. `descend()`, unchanged.
4. Repeat while the region grows: a reset node that ended above its
   `previous_coreness` may have dragged neighbors up with it, so its unreset
   neighbors seed the next round.

**Token encoding.** Reset tokens ride the broadcast queue with payload `-(k + 1)`.
Negative distinguishes them from a coreness announcement and the `+1` keeps shell 0
distinguishable from a coreness of 0. Nothing else in the simulation puts a negative
number on the broadcast queue. Tokens are charged at the normal broadcast rate (1
each), so the message comparison stays honest.

**`absorbs_reset_token` currently returns `false` unconditionally**, i.e. the flood
covers the entire connected component. That is correct but entirely non-local:
resetting a superset of the affected region only raises the starting point, and the
descent still lands on the coreness. Tightening this one predicate to the k-shell
test is the whole of the next step, and it is deliberately the only place that has
to change.

### The bug this shook out

First implementation set `changed = true` for nodes that had lost neighbors and left
it at that. That is wrong, and the differential tester caught it on 134 snapshots,
every failure an *over*-estimate. Minimal case, from the dump (union, memory 1, 4
nodes): node 3 has degree 1, one estimate `{1: 2}`, and a ceiling of 2. Its h-index
over that estimate is 1, so its ceiling is one too high — but **a ceiling only ever
drops in response to an incoming message**, and node 3's only neighbor had neither
an arrival nor a departure, so it never broadcast and node 3 was never asked to
recompute.

The fix is to recompute in the bootstrap, exactly as `run_new_coreness` already does
at what is now `temporal_graph.rs:327`:

```rust
let recomputed = node.compute_coreness();
if recomputed < node.coreness() { node.set_coreness(recomputed); node.set_changed(true); }
```

The general lesson, worth keeping in mind for the k-shell work: a node's *own* degree
falling is a reason for its ceiling to fall that no message will ever carry. Only
the node itself can notice.

Note the ordering that makes this safe in mixed snapshots. The bootstrap lowers using
retained estimates, which are valid upper bounds only if no neighbor rose. If a
neighbor did rise it is in the reset region, and since the flood reaches every
neighbor of a reset node, this node is reset too — and the reset happens *after* the
bootstrap, so `ceiling = degree` overwrites the possibly-too-low value. If the
absorb test stops absorbing nothing, that argument needs revisiting.

### Invariant affected

Introduces the one the design turns on: **`ceiling(v) ≥ coreness(v)` for every node
when `descend()` is entered.** `descend()`'s doc comment now states it as an
unchecked precondition, because that is exactly what it is — the function converges
from anywhere, just not to the right answer.

### Effect on results

Nothing existing moves. Verified: baseline and heuristic stdout on the four
configurations above is identical to before this change. Six columns are appended to
the CSV (`iters_exact`, `total_msg_exact`, `msg_per_iter_exact`,
`errors_exact_per_iter`, `region_size`, `growth_rounds`) — appended at the end so
positional parsers over old files keep working.

### Verification

- `exact_matches_baseline_on_fixtures` — K₄-minus-an-edge and path→triangle, all
  three aggregations, memory 1–5. The K₄ case that the heuristic gets wrong on all
  four nodes is now exact.
- `exact_matches_baseline_on_random_streams` — in the default run.
- `exact_matches_baseline_deep_sweep` (`#[ignore]`, ~2 min) — **7200 streams,
  850 680 node-snapshots, zero mismatches**, over 3 aggregations × memory 1–6 ×
  400 seeds, 3–30 nodes, 2–12 snapshots, densities 1/8–8/8.
- `graph_temp.txt` at `5 union 5`: exact reports 0 mismatches, 10 messages against
  Montresor's 10 — 0% saved, which is the expected result for a 5-node graph where
  flooding the component is flooding everything.
- CSV re-parsed with `csv.reader`: 24 fields in the header and in every row.
- `cargo clippy --release --all-targets` clean of crate warnings; `cargo fmt --check`
  clean.

---

## 2026-07-31 — Fix per-snapshot message counters

**Files:** `src/main.rs`

**What changed.** `messages_per_iter`, `messages_per_iter_backup` and
`pings_per_iter` were each built with

```rust
v.push(current_total - v.last().unwrap_or(&0));
```

which subtracts the previously pushed *difference* rather than the previous
*cumulative total*. Three `usize` accumulators (`seen_msgs_new`, `seen_msgs_old`,
`seen_pings`) now carry the running totals, and each snapshot pushes
`total - seen` before updating `seen`.

**Why.** Writing `C_i` for the cumulative message total after snapshot `i` and
`d_i` for the pushed value, the old code computed

- `d_0 = C_0` ✓
- `d_1 = C_1 - d_0 = C_1 - C_0` ✓
- `d_2 = C_2 - d_1 = C_2 - C_1 + C_0` ✗ (should be `C_2 - C_1`)
- `d_3 = C_3 - d_2 = C_3 - C_2 + C_1 - C_0` ✗

so the figures were right for the first two snapshots and then drifted by an
alternating sum of all earlier deltas. The error is zero only when `C_0 = 0`, i.e.
when the first snapshot sent no messages at all.

**Invariant affected.** New, and now asserted in `main.rs` after the interrupt
check: the per-snapshot counts must sum to the run-wide totals reported by the
`MessageManager`. Three `assert_eq!`s enforce it on any run that completes. They
sit *after* the early return on interrupt, because a truncated run legitimately
has partial vectors.

**Effect on results.** The CSV columns `msg_per_iter_new`, `msg_per_iter_old` and
`pings` change for every snapshot from the third onward, in every CSV ever produced
by this program. `total_msg_new` / `total_msg_old` are read straight off the
`MessageManager` and are unaffected, as is every coreness and error figure. Any
existing plot of per-snapshot message counts is wrong and needs regenerating; any
plot of run-wide totals or of error rates is fine.

**Verification.** `graph_temp.txt` at `snaplen 5`, `union`, memory 5 reports
`msg per iter: [5, 0]` summing to the 5 total messages reported for the new
method. The sample only has two snapshots, so it does not exercise the drift
itself — the new assertions are what cover it, and they pass.

---

## 2026-07-31 — Add differential test harness (no algorithm change)

**Files:** `src/tests.rs` (new), `src/main.rs` (adds `#[cfg(test)] mod tests`)

**What changed.** No algorithm logic. Recorded here because it establishes what
"correct" means for every later entry, and because it changed one belief about the
existing code.

Two layered oracles:

1. `brute_force_coreness` — sequential min-degree peeling over the *aggregated*
   adjacency (`get_neighbors()`, i.e. after `aggr` over the memory window), sharing
   no code with the message-passing algorithms. Isolated vertices get coreness 0,
   which is how the algorithms' `usize::MAX` is normalised for comparison.
2. `run_full_coreness` — used as ground truth for the adaptive methods only after
   being validated against peeling, since that is what `main.rs` scores against.

Streams are fed to two independent `TemporalGraph` instances exactly as `main.rs`
does, including passing `i + 1` as the snapshot timestamp — that value seeds `time`
on nodes created mid-stream and has to agree with the number of `advance_time`
calls already made. Randomness is a local SplitMix64 so failures replay from a
printed seed; the crate gains no `rand` dependency.

**What it established.**

- `run_full_coreness` agrees with peeling on every random stream tried (3
  aggregations × memory 1–5 × 40 seeds, 4–12 nodes, 2–7 snapshots). Ground truth
  is sound, which the whole plan depends on.
- **K₄ minus an edge is a confirmed counterexample for the heuristic.** Snapshot 1
  is K₄ without 3-4 (coreness 2 everywhere); snapshot 2 completes K₄ (coreness 3
  everywhere). `run_full_coreness` returns `[3,3,3,3]`; `run_new_coreness` returns
  `[2,2,2,2]` — all four nodes wrong. Nodes 1 and 2 gain no edge and must still
  rise, which is the case a raise confined to the arrival endpoints cannot reach.
- **The path→triangle case is *not* a heuristic failure.** Path 1-2-3 (coreness 1
  everywhere) closing into a triangle (coreness 2 everywhere) is handled
  correctly: the heuristic returns `[2,2,2]`. This was expected to fail and does
  not — `check_if_missing_ping` escapes it, because a single +1 perturbation of one
  stale neighbour is enough here. It remains as a baseline regression fixture, not
  as a known-failure fixture. The distinction matters: the heuristic fails when the
  raise must *propagate*, not merely when nodes gain edges.
- Across a broad random sweep the heuristic gets **45.9%** of node-snapshots wrong
  (7098 / 15456), with 266 of 360 streams affected. `harness_detects_heuristic_divergence`
  asserts this stays non-zero, so a future harness that silently stops detecting
  divergence fails loudly instead of appearing to validate the exact method.

**Effect on results.** None. No non-test code path changed.
