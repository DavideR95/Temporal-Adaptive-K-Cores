extern crate bitvec;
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

use bitvec::prelude::*;

use crate::temporal_graph::INTERRUPTED;

// use crate::temporal_graph::TemporalGraph;
// use crate::temporal_node::TemporalNode;

const TIMEOUT: u32 = 60 * 30;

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
    // evaluate the expression as a floating‐point number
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

    alarm::set(TIMEOUT);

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
            //println!("Parsed triple: ({}, {}, {})", a, b, c);

            Ok((a, b, c))
        })
        .collect::<Result<_, Box<dyn std::error::Error>>>()?;
    println!("Read {} lines from the file", triples.len());
    triples.sort_unstable_by(|a, b| {
        a.2.cmp(&b.2)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1))
    });

    let _intersection_func = |bitv: &BitVec| bitv.all();
    let _union_func = |bitv: &BitVec| bitv.any();
    let _half_func = |bitv: &BitVec| bitv.count_ones() >= bitv.len() / 2;

    let aggr_f: fn(&BitVec) -> bool;
    let func_name: &str;

    if args.len() >= 4 {
        match args[3].as_str() {
            "union" => {
                aggr_f = _union_func;
                func_name = "union";
            }
            "half" => {
                aggr_f = _half_func;
                func_name = "half";
            }
            _ => {
                aggr_f = _intersection_func;
                func_name = "int";
            }
        }
    } else {
        aggr_f = _intersection_func;
        func_name = "intersection";
    }

    //let aggr_f = _union_func;
    //let func_name = "union";
    //let func_name = "half";
    let memory_size: usize;

    if args.len() >= 5 {
        memory_size = eval_str(&args[4])? as usize;
    } else {
        memory_size = 5;
    }

    println!("Function: {func_name}, memory: {memory_size}.");

    //let mut message_manager = message_manager::MessageManager::new();
    // let mut message_manager_backup = message_manager::MessageManager::new();
    let mut temporal_graph: temporal_graph::TemporalGraph<usize> =
        temporal_graph::TemporalGraph::new(aggr_f.clone(), memory_size);
    let mut temporal_graph_backup: temporal_graph::TemporalGraph<usize> =
        temporal_graph::TemporalGraph::new(aggr_f, memory_size);

    let mut min_timestamp = triples[0].2;
    let mut i: usize = 0;
    let mut max_nodes: usize = 0;
    let mut buckets: Vec<Vec<(usize, usize)>> = vec![vec![]; 1];
    //let mut edges = 0;

    println!("Graph instances created. Now organizing buckets...");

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
        //edges += 1;
    }

    println!("Done ({} snapshots).", buckets.len());

    let mut mism: usize = 0;
    let mut total_calcs: usize = 0;
    let mut wrong_nodes_per_iter = vec![];
    let mut actual_nodes_per_iter = vec![];
    let mut activated_nodes = vec![];
    let mut iterations = vec![];
    let mut activated_nodes_backup = vec![];
    let mut iterations_backup = vec![];
    let mut messages_per_iter = vec![];
    let mut messages_per_iter_backup = vec![];
    let mut pings_per_iter = vec![];
    let mut convergence_per_run: Vec<Vec<usize>> = vec![];

    for (i, bucket) in buckets.iter().enumerate() {
        if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        temporal_graph.new_snapshot(bucket, i + 1);
        // println!(
        //     "Created new snapshot 1: {} max nodes",
        //     temporal_graph.get_n()
        // );
        if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        temporal_graph_backup.new_snapshot(bucket, i + 1);
        // println!(
        //     "Created new snapshot 2: {} max nodes",
        //     temporal_graph.get_n()
        // );
        // if i == 41 {
        //     println!("Press Enter to continue...");
        //     let mut buffer = String::new();
        //     std::io::stdin().read_line(&mut buffer)?;
        // }
        // if i >= 4 {
        // println!("{}", temporal_graph);
        if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        let (iters_backup, actv_nodes_backup) = temporal_graph_backup.run_full_coreness();
        if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        // let kcore_corretti = temporal_graph_backup.k_core_from_coreness();
        messages_per_iter_backup.push(
            temporal_graph_backup.get_message_manager().total_messages()
                - messages_per_iter_backup.last().unwrap_or(&0),
        );
        activated_nodes_backup.push(actv_nodes_backup);
        iterations_backup.push(iters_backup);

        let (iters, actv_nodes, convergence) = temporal_graph.run_new_coreness();
        if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        messages_per_iter.push(
            temporal_graph.get_message_manager().total_messages()
                - messages_per_iter.last().unwrap_or(&0),
        );
        pings_per_iter.push(
            temporal_graph.get_message_manager().total_point_messages()
                - pings_per_iter.last().unwrap_or(&0),
        );
        convergence_per_run.push(convergence);

        // println!("Msg per questa iter: {}", messages_per_iter.last().unwrap());

        activated_nodes.push(actv_nodes);
        iterations.push(iters);
        // let kcore_new = temporal_graph.k_core_from_coreness();

        let old_mism = mism;

        for v in 0..temporal_graph.get_n() {
            if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            if temporal_graph_backup.get_node(v).id().is_some() {
                assert!(temporal_graph.get_node(v).id().is_some());

                if temporal_graph_backup.get_node(v).coreness()
                    != temporal_graph.get_node(v).coreness()
                {
                    mism += 1;
                    // println!(
                    //     "{v} doveva avere coreness {} e invece ha {}",
                    //     temporal_graph_backup.get_node(v).coreness(),
                    //     temporal_graph.get_node(v).coreness()
                    // );
                    // println!("{}", temporal_graph.get_node(v));
                    // println!("[CORRETTO] {}", temporal_graph_backup.get_node(v));
                }
                // if v == 237 {
                //     println!(
                //         "145 doveva avere {} e ha {}, nodo: {},\n[CORRETTO] {}",
                //         temporal_graph_backup.get_node(v).coreness(),
                //         temporal_graph.get_node(v).coreness(),
                //         temporal_graph.get_node(v),
                //         temporal_graph_backup.get_node(v)
                //     );
                // }
                total_calcs += 1;
            }
        }

        wrong_nodes_per_iter.push(mism - old_mism);
        actual_nodes_per_iter.push(temporal_graph.get_actual_number_of_nodes());
        assert_eq!(
            *(actual_nodes_per_iter.last().unwrap()),
            temporal_graph_backup.get_actual_number_of_nodes()
        );

        // let coreness_new = temporal_graph.get_coreness_array();
        // let coreness_old = temporal_graph_backup.get_coreness_array();
        // let last_new = coreness_new
        //     .last()
        //     .expect("no coreness array for new method");
        // let last_old = coreness_old
        //     .last()
        //     .expect("no coreness array for full method");

        // // check element by element
        // let min_len = usize::min(last_new.len(), last_old.len());
        // for idx in 0..min_len {
        //     if last_new[idx] != last_old[idx] {
        //         println!(
        //             "Iteration {} mismatch at index {}: new = {}, old = {}",
        //             i, idx, last_new[idx], last_old[idx]
        //         );
        //     }
        // }
        // if last_new.len() != last_old.len() {
        //     println!(
        //         "Length mismatch at iteration {}: new has {} entries, old has {} entries",
        //         i,
        //         last_new.len(),
        //         last_old.len()
        //     );
        // }

        if mism > old_mism {
            // println!("{}", temporal_graph.get_node(6115));
            // println!("[CORRETTO] {}", temporal_graph_backup.get_node(6115));
            // break;
        }
        // }

        // Quindi: new neighbor che si fa?
        // Togliere inizializzazione da new_coreness
        // Lost neigh? ecc ecc

        print!("{i}/{}...\r", buckets.len());
        std::io::stdout().flush()?;

        // println!("K-core: {:?}", temporal_graph.k_core_from_coreness());
    }

    let message_manager = temporal_graph.get_message_manager();
    let message_manager_backup = temporal_graph_backup.get_message_manager();

    println!(
        "Mismatches: {} over {} total ({:.2}%)",
        mism.to_string()
            .as_bytes()
            .rchunks(3)
            .rev()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<&str>, _>>()
            .unwrap()
            .join("."),
        total_calcs
            .to_string()
            .as_bytes()
            .rchunks(3)
            .rev()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<&str>, _>>()
            .unwrap()
            .join("."),
        mism as f64 / total_calcs as f64 * 100.
    );
    println!(
        "Messaggi totali nuovo metodo: {} (of which {} ({:.2} %) point-to-point)",
        message_manager
            .total_messages()
            .to_string()
            .as_bytes()
            .rchunks(3)
            .rev()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<&str>, _>>()
            .unwrap()
            .join("."),
        message_manager
            .total_point_messages()
            .to_string()
            .as_bytes()
            .rchunks(3)
            .rev()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<&str>, _>>()
            .unwrap()
            .join("."),
        message_manager.total_point_messages() as f64 / message_manager.total_messages() as f64
            * 100.
    );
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
    println!(
        "Risparmiato il {:.2} % di messaggi.",
        100. - (message_manager.total_messages() as f64
            / message_manager_backup.total_messages() as f64
            * 100.)
    );
    let avg_wrong: f64 = if wrong_nodes_per_iter.is_empty() {
        0.0
    } else {
        wrong_nodes_per_iter.iter().sum::<usize>() as f64 / wrong_nodes_per_iter.len() as f64
    };
    println!("Nodi sbagliati mediamente per iterazione: {:.2}", avg_wrong);

    let avg_activated_nodes: f64 = if activated_nodes.is_empty() {
        0.0
    } else {
        activated_nodes.iter().sum::<usize>() as f64 / activated_nodes.len() as f64
    };
    println!(
        "Average activated nodes (new method): {:.2}",
        avg_activated_nodes
    );

    let avg_iterations: f64 = if iterations.is_empty() {
        0.0
    } else {
        iterations.iter().sum::<usize>() as f64 / iterations.len() as f64
    };
    println!("Average iterations (new method): {:.2}", avg_iterations);
    println!("Iters: {:?}", iterations);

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

    println!("Errori per iter: {:?}", wrong_nodes_per_iter);
    println!("Actual nodes per iter {:?}", actual_nodes_per_iter);

    print!("Error rates per iteration (%): ");
    for (wrong, actual) in wrong_nodes_per_iter
        .iter()
        .zip(actual_nodes_per_iter.iter())
    {
        if *actual == 0 {
            print!("0.00% ");
        } else {
            print!("{:.2}% ", *wrong as f64 / *actual as f64 * 100.0);
        }
    }
    println!();

    if temporal_graph::INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
        println!("Timeout. Quitting without saving results...");
        return Ok(());
    }

    println!("msg per iter: {:?}", messages_per_iter);
    // return Ok(());

    let mut similarities = vec![0.0; buckets.len()]; // Inizializza il risultato con 0.0

    for i in 1..buckets.len() {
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

    let results_file = File::create(format!(
        "results/{}_{}_{}_{}_{}.csv",
        filename,
        memory_size,
        func_name,
        snaplen,
        buckets.len()
    ));

    let header = [
        "nodes",
        "edges",
        "similarity_with_previous",
        "iters_new",
        "iters_old",
        "total_msg_new", // Fixare il fatto del mutable borrow ecc
        "total_msg_old",
        "pings",
        "activated_new",
        "activated_old",
        "msg_per_iter_new",
        "msg_per_iter_old",
        "total_errors",
        "errors_per_iter",
        "lower_bound",
        "isolated",
        "total_edges",
        "convergence_speed",
    ]
    .join(",");

    // Stampare su file e poi iniziare a fare i plot

    if let Ok(mut file) = results_file {
        writeln!(file, "{}", header)?;
        for i in 0..buckets.len() {
            writeln!(
                file,
                "{},{},{:.4},{:.2},{:.2},{},{},{},{:.2},{:.2},{:.2},{:.2},{},{},{},{},{},\"[{}]\"",
                actual_nodes_per_iter.get(i).unwrap_or(&0),
                buckets[i].len(),
                similarities.get(i).unwrap_or(&0.0),
                iterations.get(i).unwrap_or(&0),
                iterations_backup.get(i).unwrap_or(&0),
                message_manager.total_messages(),
                message_manager_backup.total_messages(),
                pings_per_iter[i],
                activated_nodes.get(i).unwrap_or(&0),
                activated_nodes_backup.get(i).unwrap_or(&0),
                messages_per_iter.get(i).unwrap_or(&0),
                messages_per_iter_backup.get(i).unwrap_or(&0),
                wrong_nodes_per_iter.iter().sum::<usize>(),
                wrong_nodes_per_iter.get(i).unwrap_or(&0),
                0,
                0,
                buckets.iter().map(|b| b.len()).sum::<usize>(),
                convergence_per_run[i]
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            )?;
        }
    }

    Ok(())
}
