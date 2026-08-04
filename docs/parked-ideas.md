# Parked ideas

Ideas that were worked out far enough to be worth keeping, but are not being built.
Rescued from the task list on 2026-08-02 when the algorithm-refinement phase closed and
the pending tasks were cleared.

`DIARY.md` records what was *done*; this records what was *decided against, for now*, and
why — so that picking one up again starts from the reasoning rather than from scratch.

---

## Partial reset: subsample the can-rise set as a cost dial

**Status:** parked at the user's request, 2026-08-02. Was task #26.

Reset a fraction `p` of the *can-rise* set rather than all of it, interpolating between the
heuristic (`p = 0`) and the local reset (`p = 1`) with cost roughly linear in `p`.

The measured case for it is that the saving degrades monotonically as saturation falls, which
is exactly what a dial would attack:

| configuration | can-rise | saved |
|---|---|---|
| as-733 intersection | 22 % | 61 % |
| enron 1d union | 28 % | 54 % |
| enron 1d half | 34 % | 51 % |
| enron 2d intersection | 48 % | 46 % |
| enron 1d intersection | 67 % | 29 % |

At the bottom row the local reset resets two-thirds of the live graph to save 29 %. That is the
regime where `p < 1` buys something.

**Two reasons it was not built.** First, the only measured example of that regime is
near-degenerate — enron 1d/2d intersection has 8.6 live nodes and Montresor spends 9 messages
per snapshot, so it demonstrates the regime exists without being a target worth optimising.
A dense dataset with a low saturated fraction *and* real message volume is the precondition.
Second, on as-733 there is nothing to buy back at all: `p = 1` costs 199 327 against the
heuristic's 195 818, so the dial's whole range is +1.8 %.

**If it is ever built, prefer deterministic rotation over i.i.d. sampling.** Same cost, but
every can-rise node is probed at least once per `1/p` snapshots rather than only in
expectation, which bounds worst-case staleness instead of leaving it to the tail. The sharper
argument is about *which* errors survive: i.i.d. sampling pays roughly `p^|S|` to detect a rise
that requires a set `S` of nodes to move jointly, and a jointly-required rise is precisely the
error the heuristic still makes — K₄ minus an edge, where two of the four nodes gain no edge and
must still rise. An i.i.d. dial would therefore be worst exactly where the heuristic is already
worst, reintroducing the failure the exact method was built to remove. Rotation does not have
that shape.

---

## Flood-era ideas, now superseded

**Status:** moot. Was task #19. Kept only because the third item names an open question that
outlived the mechanism it was asked about.

The local reset deleted the flood, the absorb test and the growth loop, so the first two of
these are about machinery that no longer exists on the exact path:

1. **`claim_forward` behind a cap on shells forwarded per round.** It collapsed growth rounds to
   1.3 and iterations to 8.6 — baseline-like — with the entire loss showing up as token count.
2. **Duplicate-payload announcement suppression.** A provable no-op, but it needed an
   exact-path-only wrapper so the baseline's `send_coreness_backup` stayed untouched.
3. **The region was 19× the ~176 nodes that actually rise.** Root cause: the growth trigger
   fired on ceilings inflated by loose boundary bounds, amplified by as-733's diameter of ~4.
   Shrinking it needed a sound *tight* boundary bound — the open theoretical question.

Item 3 is the one worth remembering. The local reset answered the practical form of it by
naming the region instead of discovering it, so the region is now the can-rise set and the 19×
overshoot is gone. The theoretical question it posed — is there a bound tighter than the degree
that a node outside the region can safely announce — was never settled, only routed around.
