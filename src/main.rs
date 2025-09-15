extern crate bitvec;
extern crate meval;

use meval::eval_str;
use std::fs::File;
use std::io::Write;
use std::io::{BufRead, BufReader};

mod message_manager;
mod temporal_graph;
mod temporal_node;

use bitvec::prelude::*;
// use crate::temporal_node::TemporalNode;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("Usage: {} <file_path> <snapshot length>", args[0]);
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

    triples.sort_unstable_by(|a, b| {
        a.2.cmp(&b.2)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1))
    });

    let _intersection_func = |bitv: &BitVec| bitv.all();
    let _union_func = |bitv: &BitVec| bitv.any();
    let _half_func = |bitv: &BitVec| bitv.count_ones() >= bitv.len() / 2;

    let aggr_f = _intersection_func;

    let mut message_manager = message_manager::MessageManager::new();
    let mut message_manager_backup = message_manager::MessageManager::new();
    let mut temporal_graph: temporal_graph::TemporalGraph<'_, usize> =
        temporal_graph::TemporalGraph::new(aggr_f, &mut message_manager);
    let mut temporal_graph_backup: temporal_graph::TemporalGraph<'_, usize> =
        temporal_graph::TemporalGraph::new(aggr_f, &mut message_manager_backup);

    let mut min_timestamp = triples[0].2;
    let mut i: usize = 0;
    let mut max_nodes: usize = 0;
    let mut buckets: Vec<Vec<(usize, usize)>> = vec![vec![]; 1];
    //let mut edges = 0;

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
        //edges += 1;
    }

    let mut mism: usize = 0;
    let mut total_calcs: usize = 0;
    let mut wrong_nodes_per_iter = vec![];
    let mut actual_nodes_per_iter = vec![];

    for (i, bucket) in buckets.iter().enumerate() {
        temporal_graph.new_snapshot(bucket, i + 1);
        temporal_graph_backup.new_snapshot(bucket, i + 1);
        // if i == 41 {
        //     println!("Press Enter to continue...");
        //     let mut buffer = String::new();
        //     std::io::stdin().read_line(&mut buffer)?;
        // }
        // if i >= 4 {
        // println!("{}", temporal_graph);
        temporal_graph_backup.run_full_coreness();
        // let kcore_corretti = temporal_graph_backup.k_core_from_coreness();

        temporal_graph.run_new_coreness();
        // let kcore_new = temporal_graph.k_core_from_coreness();

        let old_mism = mism;

        for v in 0..temporal_graph.get_n() {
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

        let coreness_new = temporal_graph.get_coreness_array();
        let coreness_old = temporal_graph_backup.get_coreness_array();
        let last_new = coreness_new
            .last()
            .expect("no coreness array for new method");
        let last_old = coreness_old
            .last()
            .expect("no coreness array for full method");

        // check element by element
        let min_len = usize::min(last_new.len(), last_old.len());
        for idx in 0..min_len {
            if last_new[idx] != last_old[idx] {
                println!(
                    "Iteration {} mismatch at index {}: new = {}, old = {}",
                    i, idx, last_new[idx], last_old[idx]
                );
            }
        }
        if last_new.len() != last_old.len() {
            println!(
                "Length mismatch at iteration {}: new has {} entries, old has {} entries",
                i, last_new.len(), last_old.len()
            );
        }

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

    Ok(())
}
