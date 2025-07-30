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

    println!("File path: {}", file_path);
    println!("Number: {}", snaplen);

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

    let mut message_manager = message_manager::MessageManager::new();
    let mut message_manager_backup = message_manager::MessageManager::new();
    let mut temporal_graph: temporal_graph::TemporalGraph<'_, usize> =
        temporal_graph::TemporalGraph::new(|bitv: &BitVec| bitv.all(), &mut message_manager);
    let mut temporal_graph_backup: temporal_graph::TemporalGraph<'_, usize> =
        temporal_graph::TemporalGraph::new(|bitv: &BitVec| bitv.all(), &mut message_manager_backup);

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

    for (i, bucket) in buckets.iter().enumerate() {
        temporal_graph.new_snapshot(bucket, i + 1);
        temporal_graph_backup.new_snapshot(bucket, i + 1);

        // if i >= 4 {
        // println!("{}", temporal_graph);
        temporal_graph_backup.run_full_coreness();
        // let kcore_corretti = temporal_graph_backup.k_core_from_coreness();

        temporal_graph.run_new_coreness();
        // let kcore_new = temporal_graph.k_core_from_coreness();

        let old_mism = mism;

        for v in 0..temporal_graph.get_n() {
            if temporal_graph_backup.get_node(v).coreness() != temporal_graph.get_node(v).coreness()
            {
                mism += 1;
                // println!(
                //     "{v} doveva avere coreness {} e invece ha {}",
                //     temporal_graph_backup.get_node(v).coreness(),
                //     temporal_graph.get_node(v).coreness()
                // );
                // println!("{}", temporal_graph.get_node(v));
            }
            total_calcs += 1;
        }
        if mism > old_mism {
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
        mism as f64 / total_calcs as f64
    );
    println!(
        "Messaggi totali nuovo metodo: {}",
        message_manager.total_messages()
    );
    println!(
        "Messaggi totali Montresor: {}",
        message_manager_backup.total_messages()
    );

    Ok(())
}
