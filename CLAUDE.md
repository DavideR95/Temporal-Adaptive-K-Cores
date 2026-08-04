# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-binary Rust research simulator (edition 2024, deps: `meval`, `nix`) for **distributed k-core decomposition on temporal graphs**. It runs two algorithms in lockstep over the same snapshot stream and reports how many messages the incremental one saves:

- **Baseline** (`run_full_coreness`) — the Montresor-style distributed algorithm: resets every node's coreness to its degree each snapshot and re-converges from scratch. Treated as ground truth.
- **Exact method** (`run_local_reset`) — keeps the previous snapshot's answer, resets only the nodes that could have risen, and is proved to agree with the baseline at every node of every snapshot (`docs/theorems.md`, Theorem 5.2).

This branch (`exact_output`) contains only those two. Earlier work carried a third, inexact
heuristic and two superseded flooding variants of the exact method; they were removed here, and
`git show pre-trim-full` has them if a comparison is ever needed again.

Correctness is checked two ways: at runtime, by comparing the two graphs node-by-node in
`main.rs`, and in `cargo test`, by a differential suite against an independent peeling oracle.

## Commands

```bash
cargo build --release
cargo run --release -- <graph_file> <snaplen> [aggr_func] [memory_size]
cargo clippy --release   # clean
cargo fmt
cargo test --release     # 9 tests, ~3 s
```

- `<graph_file>` — whitespace-separated edge list, one `u v timestamp` triple per line. Node IDs must be small non-negative integers: they are used **directly as indices** into a dense `Vec<TemporalNode>`, so max-ID+1 nodes are allocated. Self-loops are skipped. The file is sorted internally by (timestamp, u, v).
- `<snaplen>` — snapshot length, **evaluated as an arithmetic expression** by `meval`, so `"60*60*24"` works.
- `[aggr_func]` — `union` | `half` | anything else (→ intersection, the default). Beware the CSV filename: passing `intersection` explicitly records `int`, while *omitting* the argument records `intersection`, so the same experiment can land in two different files.
- `[memory_size]` — sliding-window length, also a `meval` expression. Default `5`.

Always use `--release`; debug builds are far too slow for real datasets.

**`results/` must exist in the working directory before running.** If it does not, the run still prints all its statistics and exits 0, but writes no CSV; it does now say so on stderr rather than failing silently. The directory is gitignored.

Output goes to `results/<file_stem>_<memsize>_<func>_<snaplen>_<n_snapshots>.csv`, one row per snapshot. Caveats when analyzing it:

Columns: `nodes,edges,similarity_with_previous,iters_exact,iters_old,total_msg_exact,total_msg_old,activated_exact,activated_old,msg_per_iter_exact,msg_per_iter_old,total_errors_exact,errors_exact_per_iter,total_edges,region_size`. One caveat:

- `total_msg_exact`, `total_msg_old`, `total_errors_exact` and `total_edges` are **run-wide totals repeated identically on every row**, not per-snapshot values. The per-snapshot equivalents are `msg_per_iter_exact` / `msg_per_iter_old` / `errors_exact_per_iter`.

Every field is a plain number, so a naive split on commas parses the file. `total_errors_exact` should be `0` on every row of every run; anything else is a bug rather than a result.

A tiny 5-node / 52-line sample graph is in git history for smoke tests: `git show ab99a3f^:graph_temp.txt`. Use it only to check that a run completes; `cargo test --release` is the real correctness check.

If `cargo` is missing from `$PATH` in a non-login shell, it is at `~/.cargo/bin`.

## Datasets and choosing the grouping interval

Datasets are plain `.txt` edge lists kept outside the repo (see the project memory for this machine's path); the other extensions sitting alongside them — `.edges`, `.csv`, `.tsv` — are **not** inputs to this binary.

**`snaplen` has no fixed unit — it is whatever unit that dataset's timestamp column uses.** Getting it wrong silently produces a meaningless number of snapshots rather than an error, so it is the single easiest thing to get wrong here:

- **Most datasets** use Unix epoch seconds, so an interval is expressed in seconds — one week is `86400*7`.
- **as-733** is the exception: its timestamps are day numbers (`1..733`), so a week is simply `7`, and intervals are small integers `1, 2, 3, …`.

**Always ask which grouping interval to use before running an experiment.** Do not infer it from the dataset or reuse a previous run's value — the interval is an experimental parameter the user chooses per run.

The standard quick check is **as-733, intersection, interval 7**:

```bash
mkdir -p results
cargo run --release -- <datasets>/as-733/as-733-complete.txt 7
```

(`intersection` is the default, so arg 3 is omitted; the aggregation is occasionally swapped to `union` or `half`.) as-733 is ~12M lines / 158 MB with node IDs up to ~65k, which yields ~105 snapshots at interval 7. Every other dataset is too large for a quick test — and note the 30-minute `SIGALRM` timeout below: a run that trips it writes the snapshots it did finish, to a filename marked `_partial`.

## Architecture

`main.rs` is the experiment driver; the three modules under `src/` hold the model.

**Snapshot bucketing** (`main.rs`) is *not* a fixed time grid: a new bucket opens when `timestamp >= min_timestamp + snaplen`, and `min_timestamp` is then reset to that timestamp. Gaps in the data shift the grid.

**Sliding-window topology** (`temporal_node.rs`). Each node stores `neighbors: HashMap<T, (u64, usize)>` — a `Window`-shaped packed presence mask plus the snapshot those bits were last written at. The bits are stored *relative to `written_at`*, so opening a snapshot costs nothing and a reader shifts left by `time - written_at`; `MAX_MEMORY_SIZE` is 64 because one bit per snapshot goes into a `u64`. Whether a neighbour counts as *currently* adjacent is `aggr` applied to that window (`all` = intersection, `any` = union, `count_ones >= len/2` = half), decided **once per snapshot** at the end of `finalize_update` and cached in `adjacent`. `degree()` is a length lookup on that cache and `get_neighbors()` clones it; neither touches the presence bits.

The cache is only valid once the adjacency has settled. Nothing may read `degree()` or `get_neighbors()` between `advance_time()` and `finalize_update()` — during that window the presence bits are still being written and the cache holds the *previous* snapshot's answer.

`recompute_neighbors` evicts a neighbour whose window has emptied, but **only when `aggr` says an empty window is not adjacent** (`evict_aged_out`). That guard is load-bearing: under `half` with `memory_size` 1 the threshold is `0 >= 0`, so every neighbour ever seen stays adjacent forever, and evicting would change the answer rather than just the cost.

Per snapshot the graph calls `advance_time()` on every node (bumps `time`, clears `arrivals`), then `add_neighbor_latest_timestamp` for each edge of both endpoints, then `finalize_update()` on every node, which caches the adjacency and drops estimates for neighbours that fell out of the window.

**`estimate: HashMap<T, (usize, usize, bool)>`** is what a node believes about each *currently adjacent* neighbour: `(value, timestamp_last_heard, value_is_a_degree)`. Its keys are exactly the current adjacency, which is what makes `compute_coreness` an h-index over precisely the neighbour set. `usize::MAX` means unknown; on a node's own `coreness` field the same sentinel means isolated, and the two never have to be told apart because an isolated node appears in nobody's estimate map.

**`compute_coreness`** is an h-index: the largest `k` such that at least `k` estimates are `>= k`, with unknown estimates read as the node's own degree. That substitution is exact rather than approximate — an h-index never exceeds the holder's degree, so clamping there cannot change the result.

**Message cost** (`message_manager.rs`): both algorithms send nothing but broadcasts, and a broadcast costs 1 however many neighbours receive it. The queue is LIFO (`Vec::pop`).

**The exact method** (`run_local_reset`) is five passes: bootstrap, reset every `can_rise()` node to its own degree, announce (one broadcast per node that reset *or* has an arrival, installed **unconditionally and without recomputing**), one `lower_after_departure` per node, then the ordinary `descend()`. The two orderings that matter — install without reacting, and recompute only after the whole round has landed — are each necessary; `docs/theorems.md` §6 gives a counterexample for dropping either. `docs/exact-method.md` describes the method, and its appendix has a reading order for the code.

## Working in this codebase

- **`INTERRUPTED`** (`temporal_graph.rs`) is a global `AtomicBool` set by a SIGALRM/SIGINT handler; `TIMEOUT` in `main.rs` is 30 minutes. It is polled inside nearly every loop in the codebase, and on interrupt the run exits **without writing the CSV**. Any new long loop should poll it the same way.
- **`NODES_TO_CHECK`** (`temporal_node.rs`) is the debug hook: set it to a slice of node IDs for verbose per-node message tracing. Leave it `&[]` when committing — it prints inside hot paths.
- Comments and console output are a mix of English and Italian, and the code carries commented-out debug blocks and worked-through reasoning about specific node IDs. That is intentional working history; don't clean it up unless asked.
- `#![allow(dead_code)]` has been removed from both modules, so `cargo build` fails loudly on anything unreachable from `run_full_coreness` or `run_local_reset`. Keep it that way: it is what stops a second unused method growing back. Only `tests.rs` still carries the attribute, for helpers used by a subset of the tests.
- `main.rs` asserts that the two graphs agree on which node IDs exist and on `get_actual_number_of_nodes()`. If a change makes those diverge, the run panics rather than producing bad numbers — keep it that way.

## Agent skills

### Issue tracker

Issues and specs live as local markdown files under `.scratch/<feature-slug>/`; there is no GitHub Issues workflow for this repo and no `gh` CLI on this machine. `.scratch/` is gitignored, so those files never leave the working machine. See `docs/agents/issue-tracker.md`.

### Triage labels

The five canonical triage roles are used verbatim (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`), written as a `Status:` line in each issue file rather than applied as tracker labels. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `CONTEXT.md` plus `docs/adr/` at the repo root. Neither exists yet — they are created lazily by `/domain-modeling`, not upfront. See `docs/agents/domain.md`.
