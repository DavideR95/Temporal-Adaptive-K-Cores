# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-binary Rust research simulator (edition 2024, deps: `bitvec`, `meval`, `nix`) for **distributed k-core decomposition on temporal graphs**. It runs two algorithms in lockstep over the same snapshot stream and reports how many messages the new one saves and how often its coreness values disagree with the baseline:

- **Baseline** (`run_full_coreness`) — the naive Montresor-style distributed algorithm: resets every node's coreness to its degree each snapshot and re-converges from scratch. Treated as ground truth.
- **New/adaptive method** (`run_new_coreness`) — keeps the previous snapshot's coreness and only reacts to topology deltas, using point-to-point messages and pings instead of full broadcasts.

There are no tests, no README, and no CI. Correctness is asserted at runtime by comparing the two graphs node-by-node in `main.rs`.

## Commands

```bash
cargo build --release
cargo run --release -- <graph_file> <snaplen> [aggr_func] [memory_size]
cargo clippy --release   # 6 pre-existing warnings, all cosmetic
cargo fmt
```

- `<graph_file>` — whitespace-separated edge list, one `u v timestamp` triple per line. Node IDs must be small non-negative integers: they are used **directly as indices** into a dense `Vec<TemporalNode>`, so max-ID+1 nodes are allocated. Self-loops are skipped. The file is sorted internally by (timestamp, u, v).
- `<snaplen>` — snapshot length, **evaluated as an arithmetic expression** by `meval`, so `"60*60*24"` works.
- `[aggr_func]` — `union` | `half` | anything else (→ intersection, the default). Beware the CSV filename: passing `intersection` explicitly records `int`, while *omitting* the argument records `intersection`, so the same experiment can land in two different files.
- `[memory_size]` — sliding-window length, also a `meval` expression. Default `5`.

Always use `--release`; debug builds are far too slow for real datasets.

**`results/` must exist in the working directory before running** or output is silently discarded — the run prints all its statistics to stdout, exits 0, and writes nothing, because `File::create` failures are swallowed by `if let Ok(...)` (`main.rs:510`). The directory is gitignored.

Output goes to `results/<file_stem>_<memsize>_<func>_<snaplen>_<n_snapshots>.csv`, one row per snapshot. Caveats when analyzing it:

- `total_msg_new`, `total_msg_old`, `total_errors`, and `total_edges` are **run-wide totals repeated identically on every row**, not per-snapshot values. The per-snapshot equivalents are `msg_per_iter_new` / `msg_per_iter_old` / `errors_per_iter`.
- `lower_bound` and `isolated` are hardcoded `0`.
- `convergence_speed` is a quoted, comma-separated bracketed list (nodes that changed per iteration), so the CSV needs a real parser, not a naive split on commas.

A tiny 5-node / 52-line sample graph is in git history for smoke tests: `git show ab99a3f^:graph_temp.txt`. Use it only to check that a run completes — on a graph that small the new method reports a very high mismatch rate against the baseline (66% with `union 5`), so it says nothing about correctness.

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

(`intersection` is the default, so arg 3 is omitted; the aggregation is occasionally swapped to `union` or `half`.) as-733 is ~12M lines / 158 MB with node IDs up to ~65k, which yields ~105 snapshots at interval 7. Every other dataset is too large for a quick test — and note this interacts with the 30-minute `SIGALRM` timeout below: a run that trips the timeout prints its partial statistics but **writes no CSV at all**.

## Architecture

`main.rs` is the experiment driver; the three modules under `src/` hold the model.

**Snapshot bucketing** (`main.rs`) is *not* a fixed time grid: a new bucket opens when `timestamp >= min_timestamp + snaplen`, and `min_timestamp` is then reset to that timestamp. Gaps in the data shift the grid.

**Sliding-window topology** (`temporal_node.rs`) is the "adaptive" part. Each node stores `neighbors: HashMap<T, BitVec>` — one bit per snapshot recording whether that edge was present. Whether a neighbor counts as *currently* adjacent is decided by applying `aggr` to the last `memory_size` bits (`all` = intersection, `any` = union, majority = half). Deciding that is not cheap — it walks every neighbor ever seen and allocates a `BitVec` per neighbour — so it is done **once per snapshot**, at the end of `finalize_update`, and cached in the node's `adjacent` field. `degree()` is a length lookup on that cache and `get_neighbors()` clones it; neither touches the presence bits. Before this cache existed both rescanned on every call, and since `compute_coreness()` calls `degree()`, every h-index in the protocol paid for a full rescan: caching it made the as-733 run 6.5× faster (360 s → 55 s) with byte-identical output.

The cache is only valid once the adjacency has settled. Nothing may read `degree()` or `get_neighbors()` between `advance_time()` and `finalize_update()` — during that window the presence bits are still being written and the cache holds the *previous* snapshot's answer.

Two costs in the same structure are **not** yet fixed, and matter for long streams: `advance_time()` pushes a bit onto every neighbour's bitvec every snapshot, so each bitvec grows without bound even though only the last `memory_size` bits are ever read, and the push loop is O(neighbours ever seen) per node per snapshot. A `memory_size`-bit ring buffer would bound both.

Per snapshot the graph calls `advance_time()` on every node (pushes a `false` bit, clears `new_neighbors`), then `add_neighbor_latest_timestamp` for each edge, then `finalize_update()` on every node, which drops estimates for neighbors that fell out of the window and sets `lost_neighbor`.

**`estimate: HashMap<T, (usize, usize, bool)>`** is the core state of the new method: per neighbor, `(value, timestamp_last_heard, value_is_a_degree)`. The third flag distinguishes a real coreness estimate from a degree received during a new-neighbor handshake — `check_if_missing_ping` uses it to decide whom to ping for a fresh coreness. `usize::MAX` means unknown/∞ (also the coreness of an isolated node).

**`compute_coreness`** is an h-index: the largest `k` such that at least `k` estimates are `>= k`, with unknown estimates substituted by the node's own degree.

**Message encoding** (`message_manager.rs`): `Message.content` is an `i32` and its **sign is semantic** on the point-to-point path — negative means a coreness update, positive means a degree update. `send_coreness` returns `(content, recipients)`; an empty recipient list means broadcast to all neighbors. Message *cost* accounting is deliberately asymmetric: a broadcast counts as 1, and consecutive point-to-point sends from the same source are coalesced into 1 (a multicast), which is why `take_point_to_point_message` compares against `single_msgs.last()`. Both queues are LIFO (`Vec::pop`).

The `run_new_coreness` loop per iteration: collect sends from all `has_changed()` nodes → drain single messages → drain broadcast messages → run `check_if_missing_ping` on every node. `dry_run_ping` is `false` only on the first iteration of a snapshot, which is what stops ping-driven activity from looping forever.

`has_changed()` (new method) is broader than `has_changed_backup()` (baseline): it also fires on pending `new_neighbors` or `selected_update`, so a node can be scheduled to send even when its coreness is stable.

## Working in this codebase

- **`INTERRUPTED`** (`temporal_graph.rs`) is a global `AtomicBool` set by a SIGALRM/SIGINT handler; `TIMEOUT` in `main.rs` is 30 minutes. It is polled inside nearly every loop in the codebase, and on interrupt the run exits **without writing the CSV**. Any new long loop should poll it the same way.
- **`NODES_TO_CHECK`** (`temporal_node.rs:15`) is the debug hook: set it to a slice of node IDs for verbose per-node message tracing. Leave it `&[]` when committing — it prints inside hot paths.
- Comments and console output are a mix of English and Italian, and the code carries commented-out debug blocks and worked-through reasoning about specific node IDs. That is intentional working history; don't clean it up unless asked.
- Both modules start with `#![allow(dead_code)]` — much of the API surface exists for experiments and is currently unused.
- `main.rs` asserts that the two graphs agree on which node IDs exist and on `get_actual_number_of_nodes()`. If a change makes those diverge, the run panics rather than producing bad numbers — keep it that way.

## Agent skills

### Issue tracker

Issues and specs live as local markdown files under `.scratch/<feature-slug>/`; there is no GitHub Issues workflow for this repo and no `gh` CLI on this machine. `.scratch/` is gitignored, so those files never leave the working machine. See `docs/agents/issue-tracker.md`.

### Triage labels

The five canonical triage roles are used verbatim (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`), written as a `Status:` line in each issue file rather than applied as tracker labels. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `CONTEXT.md` plus `docs/adr/` at the repo root. Neither exists yet — they are created lazily by `/domain-modeling`, not upfront. See `docs/agents/domain.md`.
