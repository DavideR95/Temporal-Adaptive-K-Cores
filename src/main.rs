//! Experiment driver: runs the baseline and the adaptive coreness algorithms over
//! the same stream of snapshots and reports how they differ.
//!
//! Two `TemporalGraph` instances are kept in lockstep and fed identical snapshots.
//! One runs the from-scratch baseline, the other the incremental method; after each
//! snapshot every node's coreness is compared, so the baseline acts as ground
//! truth. What the experiment measures is the trade: how many messages the
//! adaptive method saves, against how many nodes it gets wrong.
//!
//! Per-snapshot results are written to `results/<stem>_<memsize>_<func>_<snaplen>_<n>.csv`.
//! That directory must already exist — if it does not, the run still prints its
//! statistics and exits successfully, but writes nothing.

extern crate meval;

use meval::eval_str;
use nix::sys::signal::*;
use nix::unistd::alarm;
use std::fs::File;
use std::io::Write;
use std::io::{BufRead, BufReader};

mod message_manager;
mod temporal_graph;
mod temporal_node;

#[cfg(test)]
mod tests;

use crate::temporal_graph::INTERRUPTED;
use crate::temporal_node::Window;

/// Default wall-clock budget for a whole run. On expiry the simulation unwinds and exits
/// *without* writing results, so a run that trips this produces no CSV.
///
/// Override with `KCORE_TIMEOUT` (seconds); `0` disables the alarm entirely. Thirty minutes
/// is ample for as-733 but not for a dataset with thousands of snapshots — ia-enron-email at
/// a 4-hour interval is 5 135 of them and takes about 28 minutes per aggregation — and
/// silently losing the CSV of a run that long is the worst of the available failure modes.
const TIMEOUT: u32 = 60 * 30;

/// The run's wall-clock budget, from `KCORE_TIMEOUT` if set and parseable.
fn timeout_seconds() -> u32 {
    match std::env::var("KCORE_TIMEOUT") {
        Ok(v) => v.parse().unwrap_or_else(|_| {
            panic!("KCORE_TIMEOUT must be a whole number of seconds, got `{v}`")
        }),
        Err(_) => TIMEOUT,
    }
}

extern "C" fn alarm_handler(_: nix::libc::c_int) {
    temporal_graph::INTERRUPTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!(
            "Usage: {} <file_path> <snapshot length> <function> <memory size>",
            args[0]
        );
        std::process::exit(1);
    }

    let file_path = &args[1];
    let expr = &args[2];
    // evaluate the expression as a floating-point number
    let snaplen: usize = eval_str(expr)? as usize;

    eprint!("File path: {}", file_path);
    if !std::path::Path::new(file_path).exists() {
        eprintln!("Error: file {} does not exist", file_path);
        std::process::exit(1);
    }
    eprintln!(" (exists)");
    eprintln!("Snap length: {}", snaplen);

    let sa = SigAction::new(
        SigHandler::Handler(alarm_handler),
        SaFlags::SA_RESTART,
        SigSet::empty(),
    );
    unsafe {
        sigaction(Signal::SIGALRM, &sa)?;
        sigaction(Signal::SIGINT, &sa)?;
    }

    // `nix` panics on `alarm::set(0)` and insists on `alarm::cancel` instead, so zero has to
    // be routed explicitly rather than passed through.
    let budget = timeout_seconds();
    if budget == 0 {
        eprintln!("Timeout: disabled");
        alarm::cancel();
    } else {
        eprintln!("Timeout: {budget}s");
        alarm::set(budget);
    }

    let file = File::open(file_path)?;
    let reader = BufReader::new(file);
    let mut triples: Vec<(usize, usize, usize)> = reader
        .lines()
        .map(|line| {
            let line = line?;
            let mut parts = line.split_whitespace();
            let a = parts.next().ok_or("Missing first value")?.parse()?;
            let b = parts.next().ok_or("Missing second value")?.parse()?;
            let c = parts.next().ok_or("Missing third value")?.parse()?;

            Ok((a, b, c))
        })
        .collect::<Result<_, Box<dyn std::error::Error>>>()?;
    println!("Read {} lines from the file", triples.len());
    triples.sort_unstable_by(|a, b| {
        a.2.cmp(&b.2)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1))
    });

    // The three aggregations that decide, over the memory window, whether a
    // neighbor still counts as adjacent: all snapshots, any snapshot, or a majority.
    let _intersection_func = |w: Window| w.all();
    let _union_func = |w: Window| w.any();
    let _half_func = |w: Window| w.count_ones() >= w.len() / 2;

    // Note the asymmetry, which is visible in the output filename: an unrecognized
    // argument selects intersection and records it as "int", while omitting the
    // argument entirely records "intersection".
    let (aggr_f, func_name): (fn(Window) -> bool, &str) = if args.len() >= 4 {
        match args[3].as_str() {
            "union" => (_union_func, "union"),
            "half" => (_half_func, "half"),
            _ => (_intersection_func, "int"),
        }
    } else {
        (_intersection_func, "intersection")
    };

    let memory_size: usize = if args.len() >= 5 {
        eval_str(&args[4])? as usize
    } else {
        5
    };

    println!("Function: {func_name}, memory: {memory_size}.");

    // Two graphs, run in lockstep over the same snapshot stream: the Montresor baseline,
    // which recomputes from scratch and is treated as ground truth, and the exact method,
    // which reuses the previous snapshot's answer. `main` asserts they agree node by node.
    let mut temporal_graph_backup: temporal_graph::TemporalGraph<usize> =
        temporal_graph::TemporalGraph::new(aggr_f, memory_size);
    let mut temporal_graph_exact: temporal_graph::TemporalGraph<usize> =
        temporal_graph::TemporalGraph::new(aggr_f, memory_size);

    let mut min_timestamp = triples[0].2;
    let mut i: usize = 0;
    let mut max_nodes: usize = 0;
    let mut buckets: Vec<Vec<(usize, usize)>> = vec![vec![]; 1];

    println!("Graph instances created. Now organizing buckets...");

    // Group edges into snapshots. This is not a fixed grid: a bucket closes once an
    // edge arrives snaplen or more after the edge that opened it, so gaps in the
    // data shift the boundaries rather than producing empty buckets.
    for &(u, v, timestamp) in &triples {
        if u == v {
            continue; // No self loop
        }
        max_nodes = std::cmp::max(max_nodes, std::cmp::max(u, v));
        if timestamp >= min_timestamp + snaplen {
            min_timestamp = timestamp;
            i += 1;
            buckets.push(vec![]);
        }

        buckets[i].push((u, v));
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
    }

    println!("Done ({} snapshots).", buckets.len());

    let mut total_calcs: usize = 0;
    let mut actual_nodes_per_iter = vec![];
    let mut activated_nodes_backup = vec![];
    let mut iterations_backup = vec![];
    let mut messages_per_iter_backup = vec![];

    // Running cumulative tally, kept so each snapshot's figure can be taken as a
    // difference of totals. It must not be derived from the last element of the
    // per-snapshot vector, which holds a difference and not a total.
    let mut seen_msgs_old: usize = 0;

    // Exact method. Kept in vectors of the same shape as the baseline's so the CSV
    // rows line up; `mism_exact` is expected to stay at zero, and any run where it
    // does not is a bug rather than a result.
    let mut mism_exact: usize = 0;
    // Debugging aids for a method whose error is supposed to be zero; see the split at the
    // comparison site for why the direction is the useful thing to know.
    let mut exact_under: usize = 0;
    let mut exact_over: usize = 0;
    let mut exact_under_max: usize = 0;
    let mut exact_over_max: usize = 0;
    let mut exact_examples: Vec<String> = vec![];
    let mut iterations_exact = vec![];
    let mut activated_nodes_exact = vec![];
    let mut messages_per_iter_exact = vec![];
    let mut wrong_nodes_exact_per_iter = vec![];
    // Nodes that reset themselves this snapshot, i.e. the can-rise population.
    let mut region_size_per_iter = vec![];
    // Diagnostics only, nothing reads these back. `risen`/`fallen` count the nodes the
    // *baseline* moved this snapshot, which is the floor no reset region can go below:
    // a region much larger than `risen` is being dragged in by something other than a
    // genuine change. `arrivals` counts new adjacencies, i.e. how much work the
    // snapshot really brings.
    let mut risen_per_iter: Vec<usize> = vec![];
    let mut fallen_per_iter: Vec<usize> = vec![];
    let mut arrivals_per_iter: Vec<usize> = vec![];
    let mut baseline_previous: Vec<usize> = vec![];
    let mut seen_msgs_exact: usize = 0;
    // Snapshots processed end to end. Equals `buckets.len()` unless the run was
    // interrupted, in which case it is how many rows the CSV can honestly carry.
    let mut completed: usize = 0;

    for (i, bucket) in buckets.iter().enumerate() {
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        temporal_graph_backup.new_snapshot(bucket, i + 1);
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        temporal_graph_exact.new_snapshot(bucket, i + 1);
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        let (iters_backup, actv_nodes_backup) = temporal_graph_backup.run_full_coreness();
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        let total_msgs_old = temporal_graph_backup.get_message_manager().total_messages();
        messages_per_iter_backup.push(total_msgs_old - seen_msgs_old);
        seen_msgs_old = total_msgs_old;
        activated_nodes_backup.push(actv_nodes_backup);
        iterations_backup.push(iters_backup);

        let (iters_exact, actv_nodes_exact, region_size) = temporal_graph_exact.run_local_reset();
        if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        let total_msgs_exact = temporal_graph_exact.get_message_manager().total_messages();
        messages_per_iter_exact.push(total_msgs_exact - seen_msgs_exact);
        seen_msgs_exact = total_msgs_exact;
        activated_nodes_exact.push(actv_nodes_exact);
        iterations_exact.push(iters_exact);
        region_size_per_iter.push(region_size);

        let old_mism_exact = mism_exact;

        // Score the adaptive method against the baseline, node by node. Both graphs
        // saw the same snapshots, so they must agree on which nodes exist.
        for v in 0..temporal_graph_backup.get_n() {
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            if temporal_graph_backup.get_node(v).id().is_some() {
                assert!(temporal_graph_exact.get_node(v).id().is_some());
                if temporal_graph_backup.get_node(v).coreness()
                    != temporal_graph_exact.get_node(v).coreness()
                {
                    mism_exact += 1;
                    // The exact method is supposed to have no error at all, so this split is
                    // a debugging aid rather than a result. It is worth having because the
                    // two directions have disjoint causes: *below* the truth means a ceiling
                    // was pinned too low and the monotone descent could never lift it again,
                    // while *above* means the descent stopped at a fixed point of what the
                    // nodes believed rather than of what was true — i.e. somebody never
                    // announced. Knowing which halves the search.
                    let truth = temporal_graph_backup.get_node(v).coreness();
                    let got = temporal_graph_exact.get_node(v).coreness();
                    if got < truth {
                        exact_under += 1;
                        exact_under_max = exact_under_max.max(truth - got);
                        if exact_examples.len() < 6 {
                            exact_examples.push(format!(
                                "snap {i}: node {v} UNDER, truth {truth} got {got}, degree {}, prev {}",
                                temporal_graph_exact.get_node(v).degree(),
                                temporal_graph_exact.get_node(v).previous_coreness()
                            ));
                        }
                    } else {
                        exact_over += 1;
                        exact_over_max = exact_over_max.max(got - truth);
                        if exact_examples.len() < 6 {
                            exact_examples.push(format!(
                                "snap {i}: node {v} OVER, truth {truth} got {got}, degree {}, prev {}",
                                temporal_graph_exact.get_node(v).degree(),
                                temporal_graph_exact.get_node(v).previous_coreness()
                            ));
                        }
                    }
                }
                total_calcs += 1;
            }
        }

        // How much the truth itself moved, and how much the snapshot brought.
        baseline_previous.resize(temporal_graph_backup.get_n(), usize::MAX);
        let mut risen = 0usize;
        let mut fallen = 0usize;
        let mut arrivals = 0usize;
        for (v, before_slot) in baseline_previous.iter_mut().enumerate() {
            arrivals += temporal_graph_exact.get_node(v).arrivals().len();
            if temporal_graph_backup.get_node(v).id().is_none() {
                continue;
            }
            let now = temporal_graph_backup.get_node(v).coreness();
            let before = *before_slot;
            // A first sighting is not a change, so it is neither risen nor fallen.
            if before != usize::MAX {
                if now > before {
                    risen += 1;
                } else if now < before {
                    fallen += 1;
                }
            }
            *before_slot = now;
        }
        risen_per_iter.push(risen);
        fallen_per_iter.push(fallen);
        // Each new adjacency is recorded at both of its endpoints.
        arrivals_per_iter.push(arrivals / 2);

        wrong_nodes_exact_per_iter.push(mism_exact - old_mism_exact);
        actual_nodes_per_iter.push(temporal_graph_backup.get_actual_number_of_nodes());
        assert_eq!(
            *(actual_nodes_per_iter.last().unwrap()),
            temporal_graph_exact.get_actual_number_of_nodes()
        );

        // Last statement of the body on purpose. The loop has several early `break`s, so on an
        // interrupt the per-snapshot vectors are left ragged — some hold `i + 1` entries and
        // others `i`. This counts the snapshots that made it all the way through, and is the
        // only safe row count for a partial CSV.
        completed += 1;

        print!("{i}/{}...\r", buckets.len());
        std::io::stdout().flush()?;
    }

    let message_manager_backup = temporal_graph_backup.get_message_manager();
    let message_manager_exact = temporal_graph_exact.get_message_manager();

    println!(
        "Messaggi totali Montresor: {}",
        message_manager_backup
            .total_messages()
            .to_string()
            .as_bytes()
            .rchunks(3)
            .rev()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<&str>, _>>()
            .unwrap()
            .join(".")
    );

    let avg_activated_nodes_backup: f64 = if activated_nodes_backup.is_empty() {
        0.0
    } else {
        activated_nodes_backup.iter().sum::<usize>() as f64 / activated_nodes_backup.len() as f64
    };
    println!(
        "Average activated nodes (Montresor): {:.2}",
        avg_activated_nodes_backup
    );

    let avg_iterations_backup: f64 = if iterations_backup.is_empty() {
        0.0
    } else {
        iterations_backup.iter().sum::<usize>() as f64 / iterations_backup.len() as f64
    };
    println!(
        "Average iterations (Montresor): {:.2}",
        avg_iterations_backup
    );
    println!("Old iters: {:?}", iterations_backup);

    // Exact method. Its error count is an assertion about the implementation, not a
    // measurement, so it is reported first and loudly.
    println!();
    if mism_exact == 0 {
        println!("Exact method: 0 mismatches over {total_calcs} comparisons.");
    } else {
        println!(
            "Exact method: {mism_exact} MISMATCHES over {total_calcs} comparisons \
             ({:.4}%) — this is a bug, not a result.",
            mism_exact as f64 / total_calcs as f64 * 100.
        );
        println!(
            "Exact error direction: {exact_under} under (max gap {exact_under_max}) and \
             {exact_over} over (max gap {exact_over_max})."
        );
        for line in &exact_examples {
            println!("  {line}");
        }
    }
    println!(
        "Exact method messages: {} vs Montresor {} ({:.2} % saved).",
        message_manager_exact.total_messages(),
        message_manager_backup.total_messages(),
        100. - (message_manager_exact.total_messages() as f64
            / message_manager_backup.total_messages() as f64
            * 100.)
    );
    let avg_region: f64 = if region_size_per_iter.is_empty() {
        0.0
    } else {
        region_size_per_iter.iter().sum::<usize>() as f64 / region_size_per_iter.len() as f64
    };
    println!("Average reset region: {:.2} nodes.", avg_region);
    let mean = |v: &Vec<usize>| -> f64 {
        if v.is_empty() {
            0.0
        } else {
            v.iter().sum::<usize>() as f64 / v.len() as f64
        }
    };
    println!(
        "Truth moved: {:.2} risen + {:.2} fallen per snapshot, on {:.2} arrivals. \
         Region is {:.1}x the risen count.",
        mean(&risen_per_iter),
        mean(&fallen_per_iter),
        mean(&arrivals_per_iter),
        if mean(&risen_per_iter) > 0.0 {
            avg_region / mean(&risen_per_iter)
        } else {
            0.0
        }
    );
    let (announce, descent) = temporal_graph_exact.exact_cost();
    println!(
        "Exact messages by phase: {announce} announcements + {descent} descent (= {}).",
        announce + descent
    );
    println!("Risen per iter: {risen_per_iter:?}");
    println!("Fallen per iter: {fallen_per_iter:?}");
    println!("Arrivals per iter: {arrivals_per_iter:?}");
    println!(
        "Average iterations (exact): {:.2}",
        if iterations_exact.is_empty() {
            0.0
        } else {
            iterations_exact.iter().sum::<usize>() as f64 / iterations_exact.len() as f64
        }
    );
    println!();

    println!("Errori per iter (exact): {:?}", wrong_nodes_exact_per_iter);
    println!("Actual nodes per iter {:?}", actual_nodes_per_iter);

    // A run that trips the alarm used to print its statistics and then throw the CSV away.
    // It now writes the snapshots it did finish, marked `_partial` in the filename so the
    // prefix can never be mistaken for a complete run of that length.
    let interrupted = INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed);
    if interrupted {
        println!(
            "Timeout after {completed}/{} snapshots. Saving the completed prefix...",
            buckets.len()
        );
    }

    println!("msg per iter (exact): {:?}", messages_per_iter_exact);

    // The per-snapshot figures are differences of running totals, so they must add
    // back up to the totals. Only meaningful on a run that was not interrupted: on a
    // partial run the totals include the snapshot that was in flight when the alarm
    // landed, which by construction contributed no row.
    if !interrupted {
        assert_eq!(
            messages_per_iter_backup.iter().sum::<usize>(),
            message_manager_backup.total_messages(),
            "per-snapshot message counts do not sum to the total for Montresor"
        );
        assert_eq!(
            messages_per_iter_exact.iter().sum::<usize>(),
            message_manager_exact.total_messages(),
            "per-snapshot message counts do not sum to the total for the exact method"
        );
    }

    // Jaccard similarity between consecutive snapshots' edge sets, as a measure of
    // how much the graph actually changed — the adaptive method should save most
    // where consecutive snapshots are most alike.
    //
    // Bounded by `completed` rather than `buckets.len()`: rows past that are never
    // written, and this pass builds two hash sets per bucket over the whole edge list,
    // which on a large dataset is a long unbudgeted tail after the interesting work is
    // already done.
    let mut similarities = vec![0.0; completed];

    for i in 1..completed {
        let set1: std::collections::HashSet<_> = buckets[i].iter().cloned().collect();
        let set2: std::collections::HashSet<_> = buckets[i - 1].iter().cloned().collect();

        let intersection_size = set1.intersection(&set2).count();
        let union_size = set1.union(&set2).count();

        similarities[i] = if union_size == 0 {
            0.0
        } else {
            intersection_size as f64 / union_size as f64
        };
    }

    let filename = std::path::Path::new(file_path)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("output");

    // The snapshot field carries what the file actually contains, not what was planned,
    // so a parser that loads it reads the right row count; `_partial` is appended as a
    // sixth field so splitting on `_` and taking fields 0..5 keeps working.
    let results_path = format!(
        "results/{}_{}_{}_{}_{}{}.csv",
        filename,
        memory_size,
        func_name,
        snaplen,
        completed,
        if interrupted { "_partial" } else { "" }
    );
    let results_file = File::create(&results_path);

    // `total_msg_*`, `total_errors_exact` and `total_edges` are run-wide totals, so the same
    // value is repeated on every row rather than the per-snapshot figure; the per-snapshot
    // equivalents are the `*_per_iter` columns. Every column here is a plain number, so a
    // naive split on commas parses this file — the old quoted, bracketed `convergence_speed`
    // list that forced a real CSV parser belonged to a method this build no longer contains.
    let header = [
        "nodes",
        "edges",
        "similarity_with_previous",
        "iters_exact",
        "iters_old",
        "total_msg_exact",
        "total_msg_old",
        "activated_exact",
        "activated_old",
        "msg_per_iter_exact",
        "msg_per_iter_old",
        "total_errors_exact",
        "errors_exact_per_iter",
        "total_edges",
        "region_size",
    ]
    .join(",");

    if let Ok(mut file) = results_file {
        writeln!(file, "{}", header)?;
        for i in 0..completed {
            writeln!(
                file,
                "{},{},{:.4},{},{},{},{},{},{},{},{},{},{},{},{}",
                actual_nodes_per_iter.get(i).unwrap_or(&0),
                buckets[i].len(),
                similarities.get(i).unwrap_or(&0.0),
                iterations_exact.get(i).unwrap_or(&0),
                iterations_backup.get(i).unwrap_or(&0),
                // The running tallies, not `total_messages()`. Identical on a complete run
                // — the tally after the last snapshot *is* the total — but on a partial one
                // the manager also holds the messages of the snapshot that was in flight
                // when the alarm landed, which no row accounts for.
                seen_msgs_exact,
                seen_msgs_old,
                activated_nodes_exact.get(i).unwrap_or(&0),
                activated_nodes_backup.get(i).unwrap_or(&0),
                messages_per_iter_exact.get(i).unwrap_or(&0),
                messages_per_iter_backup.get(i).unwrap_or(&0),
                mism_exact,
                wrong_nodes_exact_per_iter.get(i).unwrap_or(&0),
                buckets[..completed].iter().map(|b| b.len()).sum::<usize>(),
                region_size_per_iter.get(i).unwrap_or(&0),
            )?;
        }
        println!("Wrote {completed} rows to {results_path}");
    } else {
        // `results/` not existing used to make a whole run vanish silently, because the
        // error was swallowed by the `if let Ok(...)`. Say so instead.
        eprintln!(
            "FAILED to write {results_path} — does the `results/` directory exist? \
             All statistics above are lost."
        );
    }

    Ok(())
}
