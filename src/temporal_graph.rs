#![allow(dead_code)]

use crate::message_manager::{Message, MessageManager};
use crate::temporal_node::TemporalNode;
use bitvec::prelude::*;
use std::fmt;
use std::fmt::Debug;
use std::hash::Hash;

#[derive(Debug)]
pub struct TemporalGraph<'a, T>
where
    T: Copy
        + Into<usize>
        + Hash
        + Eq
        + Default
        + std::cmp::Ord
        + Debug
        + From<usize>
        + std::fmt::Display,
{
    nodes: Vec<TemporalNode<T>>,
    aggr: fn(&BitVec) -> bool,
    msg_mgr: &'a mut MessageManager,
}

impl<'a, T> TemporalGraph<'a, T>
where
    T: Copy
        + Into<usize>
        + Hash
        + Eq
        + Default
        + std::cmp::Ord
        + Debug
        + From<usize>
        + std::fmt::Display,
{
    /// Creates an empty TemporalGraph.
    pub fn new(func: fn(&BitVec) -> bool, msgmgr: &'a mut MessageManager) -> Self {
        TemporalGraph {
            nodes: Vec::new(),
            aggr: func,
            msg_mgr: msgmgr,
        }
    }

    pub fn new_snapshot(&mut self, adjlist: &Vec<(T, T)>, timestamp: usize) {
        for node in &mut self.nodes {
            node.advance_time();
        }
        for &(u, v) in adjlist {
            assert_ne!(u, v);
            let u_index: usize = u.into();
            let v_index: usize = v.into();

            // Ensure the nodes exist in the graph
            if u_index >= self.nodes.len() {
                self.nodes
                    .resize_with(u_index + 1, || TemporalNode::new(self.aggr, timestamp));
            }
            if v_index >= self.nodes.len() {
                self.nodes
                    .resize_with(v_index + 1, || TemporalNode::new(self.aggr, timestamp));
            }

            self.nodes[u_index].set_id(u);
            self.nodes[v_index].set_id(v);

            // Add the edge to both nodes
            self.nodes[u_index].add_neighbor_latest_timestamp(v);
            self.nodes[v_index].add_neighbor_latest_timestamp(u);
        }
        for node in &mut self.nodes {
            node.finalize_update();
        }
    }

    pub fn k_core_from_coreness(&self) -> Vec<Vec<T>> {
        let mut k_cores = vec![Vec::new(); self.nodes.len()];

        for node in &self.nodes {
            if let Some(id) = node.id() {
                let coreness = node.coreness();
                if coreness < k_cores.len() {
                    k_cores[coreness].push(id);
                }
            }
        }

        for k_core in &mut k_cores {
            k_core.sort();
        }

        while let Some(last) = k_cores.last() {
            if last.is_empty() {
                k_cores.pop();
            } else {
                break;
            }
        }

        k_cores
    }

    pub fn get_node(&self, id: usize) -> &TemporalNode<T> {
        &self.nodes[id]
    }

    pub fn get_n(&self) -> usize {
        self.nodes.len()
    }

    pub fn get_actual_number_of_nodes(&self) -> usize {
        let mut count = 0;
        for node in &self.nodes {
            if node.id().is_some() && node.degree() > 0 {
                count += 1;
            }
        }

        count
    }

    /// Returns a slice of all nodes.
    pub fn nodes(&self) -> &[TemporalNode<T>] {
        &self.nodes
    }

    pub fn get_coreness_array(&self) -> Vec<Vec<T>> {
        let mut ans: Vec<Vec<T>> = vec![];

        let max_coreness = self
            .nodes
            .iter()
            .map(|node| {
                if node.coreness() < usize::MAX {
                    node.coreness()
                } else {
                    0
                }
            })
            .max()
            .unwrap_or(0);

        ans.resize(max_coreness + 1, Vec::new());

        for node in &self.nodes {
            if let Some(id) = node.id() {
                let k = if node.coreness() < usize::MAX {
                    node.coreness()
                } else {
                    0
                };
                ans[k].push(id);
            }
        }

        while let Some(last) = ans.last() {
            if last.is_empty() {
                ans.pop();
            } else {
                break;
            }
        }

        for core in &mut ans {
            core.sort();
        }

        ans
    }

    pub fn run_full_coreness(&mut self) {
        for node in &mut self.nodes {
            node.set_coreness(usize::MAX);
            node.clear_estimate();

            if node.degree() > 0 {
                node.set_coreness(node.degree());
                node.set_changed(true);
            } else {
                node.set_changed(false);
            }
        }

        // println!("Inizio chiamata"); // Va in loop al primo while???

        let mut go_on = true;
        while go_on {
            // print!("Loop? ");
            for node in &mut self.nodes {
                if node.has_changed_backup() {
                    if let Some(cness) = node.send_coreness_backup() {
                        self.msg_mgr.take_broadcast_message(Some(Message::new(
                            node.id_index().unwrap(),
                            None,
                            cness,
                        )));
                    }
                    //println!("Il nodo cambiato è: {:?}", node);
                }
            }

            while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
                let neighbors = self.nodes[msg.from()].get_neighbors();
                for &neigh in &neighbors {
                    assert_ne!(msg.from(), neigh.into());
                    self.nodes[neigh.into()]
                        .receive_coreness_update_backup(msg.from().into(), msg.content() as usize); // Implementare questo
                }
            }

            go_on = self.nodes.iter().any(|n| n.has_changed_backup());
        }
    }

    pub fn run_new_coreness(&mut self) {
        // println!("Nuova run!");
        for node in &mut self.nodes {
            //if node.has_new_neighbors() {
            if node.coreness() == usize::MAX {
                let deg = node.degree();
                if deg > 0 {
                    node.set_coreness(deg);
                } else {
                    node.set_changed(false);
                    continue; // Skip this node if it is isolated
                }
            }
            /* } else */
            if node.degree() == 0 {
                node.set_coreness(usize::MAX);
                node.set_changed(false);
                continue;
            }

            if node.has_lost_neighbors() {
                let t = node.compute_coreness();
                if t < node.coreness() {
                    node.set_coreness(t);
                    node.set_changed(true);
                }
            }
        }

        //println!("Inizio chiamata"); // Va in loop al primo while???

        let mut go_on = true;
        let mut dry_run_ping = false;
        while go_on {
            // print!("Loop? ");
            // Qui raccolgo i primi messaggi di ciascun nodo
            for i in 0..self.nodes.len() {
                let node = &mut self.nodes[i];
                if node.has_changed() {
                    // if i == 6765 || i == 3333 {
                    //     println!(
                    //         "{i} è changed perché changed={}, newneighs = {:?}",
                    //         node.has_changed_backup(),
                    //         node.has_new_neighbors()
                    //     );
                    // }
                    //     println!("Paused at node 145. Press Enter to continue...");
                    //     let mut buf = String::new();
                    //     std::io::stdin().read_line(&mut buf).unwrap();
                    // }
                    if let Some(msg) = node.send_coreness() {
                        let node_index = i;
                        if msg.1.is_empty() {
                            // println!("Mai?");
                            // Standard broadcast message
                            self.msg_mgr.take_broadcast_message(Some(Message::new(
                                node_index, None, msg.0,
                            )));
                        } else {
                            for recipient in msg.1 {
                                self.msg_mgr.take_point_to_point_message(Some(Message::new(
                                    node_index,
                                    Some(recipient.into()),
                                    msg.0,
                                )));
                            }
                        }
                    }
                    //println!("Il nodo cambiato è: {:?}", node);
                }
            }

            while let Some(msg) = self.msg_mgr.get_next_single_message() {
                if msg.content() < 0 {
                    self.nodes[msg.to().unwrap()]
                        .receive_coreness_update(msg.from().into(), -msg.content() as usize);
                } else {
                    if !self.nodes[msg.to().unwrap()].receive_degree_update(
                        msg.from().into(),
                        msg.content() as usize,
                        dry_run_ping,
                    ) {
                        self.nodes[msg.to().unwrap()].clear_new_neighbors();
                    }
                }
            }

            while let Some(msg) = self.msg_mgr.get_next_broadcast_message() {
                let neighbors = self.nodes[msg.from()].get_neighbors();
                for &neigh in &neighbors {
                    assert_ne!(msg.from(), neigh.into());
                    self.nodes[neigh.into()]
                        .receive_coreness_update(msg.from().into(), msg.content() as usize); // Implementare questo
                }
            }

            // Precompute coreness of each node to avoid mutable and immutable borrow conflicts
            if !dry_run_ping {
                // let corenesses: Vec<usize> = self.nodes.iter().map(|n| n.coreness()).collect();
                self.nodes.iter_mut().for_each(|n| {
                    n.check_if_missing_ping();
                });
                //                    .collect();
                // for (i, pings) in pings_list.into_iter().enumerate() {
                //     if !pings.is_empty() {
                //         for ping in pings {
                //             self.nodes[i].receive_coreness_update(ping, corenesses[ping.into()]);
                //             self.msg_mgr.increase_single_counter();
                //         }
                //     }
                // }
            }

            dry_run_ping = true;

            go_on = self.nodes.iter().any(|n| n.has_changed());
        }
    }
}

impl<T> fmt::Display for TemporalGraph<'_, T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + Ord + Debug + From<usize> + std::fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "TemporalGraph with {} nodes:", self.nodes.len())?;
        for node in &self.nodes {
            if node.id().is_some() {
                write!(
                    f,
                    "[Nodo: {} corenes: {} [",
                    node.id().unwrap().into(),
                    node.coreness()
                )?;
                let neighs = node.get_neighbors();
                // for neigh in &neighs {
                //     write!(f, "");
                // }
                write!(
                    f,
                    "i veri neighs ({}): {:?}, la sua estimate è: {:?}",
                    neighs.len(),
                    neighs,
                    node.get_estimate()
                )?;
                writeln!(f, "]")?;
            }
        }

        Ok(())
    }
}
