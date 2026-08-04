# Keep the heuristic as a third mode

`run_new_coreness` is inexact and is being superseded by an exact method (ADR-0001),
but it is **kept and kept runnable**, so a single run reports baseline / heuristic /
exact side by side and the CSV carries columns for all three.

The reason is measurement, not sentiment. Every result recorded for this project so
far comes from the heuristic, and "the heuristic saves X% of messages but errs on
Y% of nodes, while the exact method saves Z% with zero error" is a stronger claim
than either figure alone — but only if both are reproducible from the same binary at
the same commit, on datasets and intervals chosen later. Replacing it in place would
make its numbers reproducible only by checking out an old commit, and would make
"what did exactness cost us" an inference rather than a measurement.

## Consequences

`run_new_coreness` and the state it depends on are frozen: its numbers must not
move. In particular `new_neighbors` keeps its two incompatible meanings ("a
neighbour arrived" and "a node I have queued to contact", the latter written by
`check_if_missing_ping`) rather than being split or renamed, and the exact path
carries its own `arrivals` field instead. `CONTEXT.md` records the collision so the
next reader is not misled by it. Any change that moves a heuristic figure is a
regression and needs a diary entry explaining itself.

Costs accepted: a third `TemporalGraph` instance in memory for the whole run, a
wider CSV, and dead-looking code that must not be tidied away. New CSV columns are
appended at the end so positional parsers over existing files keep working.
