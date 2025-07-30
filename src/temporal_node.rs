// src/temporal_node.rs
#![allow(dead_code)]
use bitvec::prelude::*;
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;

/// Default aggregation: return true if any bit is set.
fn default_aggr(slice: &BitVec) -> bool {
    slice.any()
}

/// A temporal node storing time‐evolving neighbor information:
/// - `id` can be `None` or `Some(T)`.
/// - `T` must be convertible into `usize` (e.g., for indexing).
/// - `neighbors` holds the IDs of adjacent nodes.
#[derive(Debug, Clone)]
pub struct TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    id: Option<T>,                 // A nodes exists if its id is not None
    neighbors: HashMap<T, BitVec>, // For each neighbor, keep a bitmap for the timestamp where it existed
    estimate: HashMap<T, usize>,   // For each (actual) neighbor, keep its coreness estimate
    changed: bool,                 // true if the coreness changed at the last iteration
    aggr: fn(&BitVec) -> bool, // Returns true for the neighbors that are active in this time window
    time: usize,               // Internal counter of timestamps
    memory_size: usize,        // Window size for checking the presence of a neighbor
    new_neighbors: Vec<T>,     // List of neighbors that have become active at the latest timestamp
    lost_neighbor: bool,       // True if at least one neighbor was last in the last timestamp
    coreness: usize,           // My coreness
}

impl<T> TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    /// Creates an empty node (no id, no neighbors).
    pub fn new(function: fn(&BitVec) -> bool, timestamp: usize) -> Self {
        Self {
            aggr: function,
            time: timestamp,
            ..Default::default()
        }
    }

    /// Creates a node with the given id.
    pub fn with_id(id: T, function: fn(&BitVec) -> bool) -> Self {
        Self {
            id: Some(id),
            neighbors: HashMap::new(),
            changed: false,
            estimate: HashMap::new(),
            aggr: function,
            time: 0,
            memory_size: 5,
            new_neighbors: vec![],
            lost_neighbor: false,
            coreness: usize::MAX,
        }
    }

    /// Set or replace the node’s id.
    pub fn set_id(&mut self, id: T) {
        self.id = Some(id);
    }

    /// Returns the id of this node
    pub fn id(&self) -> Option<T> {
        self.id
    }

    /// Remove the node’s id.
    pub fn clear_id(&mut self) {
        self.id = None;
    }

    /// Return the id as a usize, if present.
    pub fn id_index(&self) -> Option<usize> {
        self.id.map(|x| x.into())
    }

    /// Return the current coreness estimate of this node
    pub fn coreness(&self) -> usize {
        self.coreness
    }

    pub fn set_coreness(&mut self, coreness: usize) {
        self.coreness = coreness;
    }

    pub fn clear_estimate(&mut self) {
        self.estimate.values_mut().for_each(|e| *e = usize::MAX);
    }

    pub fn get_estimate(&self) -> &HashMap<T, usize> {
        &self.estimate
    }

    pub fn set_changed(&mut self, changed: bool) {
        self.changed = changed;
    }

    /// (To be used with naive Montresor)
    pub fn has_changed_backup(&self) -> bool {
        self.id.is_some() && (self.changed/* || self.new_neighbor || self.lost_neighbor */)
    }

    /// (To be used with the new version)
    /// Returns true if the coreness changed or if there is at least one new neighbor
    pub fn has_changed(&self) -> bool {
        self.id.is_some()
            && (self.changed || !self.new_neighbors.is_empty()/* || self.lost_neighbor */)
    }

    pub fn has_new_neighbors(&self) -> bool {
        !self.new_neighbors.is_empty()
    }

    /// To be called before updating the timestamp
    /// Adds a new bit for all the known neighbors
    /// and advances the time counter
    pub fn advance_time(&mut self) {
        // Advance the time for all neighbors
        for bitvec in self.neighbors.values_mut() {
            bitvec.push(false); // Add a new time slot, initially false
        }

        self.time += 1;
        self.new_neighbors.clear();
    }

    /// Add a neighbor.
    pub fn add_neighbor_latest_timestamp(&mut self, v: T) {
        if let Some(bits) = self.neighbors.get_mut(&v) {
            bits.last_mut().unwrap().set(true); // Set the last timestamp bit to true if it was already a neighbor
        } else {
            let mut bits = bitvec![0; self.time];
            //bits.push(true);
            assert!(self.time > 0);
            bits.last_mut().unwrap().set(true); // Set the last timestamp bit to true
            self.neighbors.insert(v, bits);
        }

        // Saturating sub: returns the len() of the bitvector if the bitvector is shorter than memory size
        let bitv = &self.neighbors[&v];
        if (self.aggr)(&bitv[bitv.len().saturating_sub(self.memory_size)..].to_bitvec()) {
            self.estimate.entry(v).or_insert_with(|| {
                self.new_neighbors.push(v);
                usize::MAX
            });
        }
    }

    /// (To be called after the adding of new neighbors)
    ///
    pub fn finalize_update(&mut self) {
        if self.id.is_none() {
            return; // No id, nothing to do
        }
        // reset lost‐neighbor flag
        self.lost_neighbor = false;

        // Remove from the estimate the old neighbors that are not neighbors anymore
        let to_check: Vec<T> = self.estimate.keys().cloned().collect();
        for v in to_check {
            let bitv = &self.neighbors[&v];
            if !(self.aggr)(&bitv[bitv.len().saturating_sub(self.memory_size)..].to_bitvec()) {
                self.estimate.remove(&v);
                self.lost_neighbor = true;
            }
        }
    }

    /// Get the current neighbors of a node (filtered by aggr function)
    pub fn get_neighbors(&self) -> Vec<T> {
        self.neighbors
            .iter()
            .filter_map(|(&neighbor, bitv)| {
                if (self.aggr)(&bitv[bitv.len().saturating_sub(self.memory_size)..].to_bitvec()) {
                    Some(neighbor)
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn degree(&self) -> usize {
        self.get_neighbors().len()
    }

    pub fn compute_coreness(&self) -> usize {
        let deg = self.degree();
        // Collect values, mapping usize::MAX to deg, without touching self.estimate
        let mut vals: Vec<usize> = self
            .estimate
            .values()
            .map(|&v| if v == usize::MAX { deg } else { v })
            .collect();

        // Sort descending
        vals.sort_unstable_by(|a, b| b.cmp(a));

        // Find the largest k such that there are at least k entries ≥ k
        let mut k = 0;
        for (i, &v) in vals.iter().enumerate() {
            let idx = i + 1;
            if v >= idx {
                k = idx;
            } else {
                break;
            }
        }
        if k == 0 { usize::MAX } else { k }
    }

    pub fn send_coreness_backup(&mut self) -> Option<i32> {
        if self.id.is_none() || self.coreness == usize::MAX {
            return None;
        }
        self.changed = false;
        self.new_neighbors.clear();
        self.lost_neighbor = false;

        Some(self.coreness as i32)
    }

    pub fn receive_coreness_update_backup(&mut self, from: T, cness: usize) {
        let mut less_than = false;
        match self.estimate.get(&from) {
            Some(&est) => {
                if cness <= est {
                    less_than = true;
                }
            }
            None => less_than = true,
        }

        if less_than {
            self.estimate.insert(from, cness);
        }

        let new_coreness = self.compute_coreness();
        if new_coreness < self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        }
    }

    pub fn send_coreness(&mut self) -> Option<(i32, &Vec<T>)> {
        if self.id.is_none() || self.coreness == usize::MAX {
            return None;
        }

        // Devo controllare che tutti i vicini non siano nuovi, perché in quel caso mi conviene mandare
        // un aggionrmaento normale, non punto punto
        if !self.new_neighbors.is_empty()
            && self
                .estimate
                .keys()
                .any(|k| !self.new_neighbors.contains(k))
        {
            return Some((self.degree() as i32, &self.new_neighbors));
        }

        self.changed = false;
        //self.new_neighbor = false;
        self.lost_neighbor = false;

        // return coreness with empty new_neighbors
        Some((self.coreness as i32, &self.new_neighbors))
    }

    pub fn receive_coreness_update(&mut self, from: T, cness: usize) {
        let mut less_than = false;
        match self.estimate.get(&from) {
            Some(&est) => {
                if cness <= est {
                    less_than = true;
                }
            }
            None => less_than = true,
        }

        if !self.new_neighbors.is_empty() && self.new_neighbors.contains(&from) {
            self.new_neighbors.retain(|&n| n != from);
        }

        if less_than {
            self.estimate.insert(from, cness);
        }

        let new_coreness = self.compute_coreness();
        if new_coreness < self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        }
    }

    pub fn receive_degree_update(&mut self, from: T, deg: usize) {
        if !self.new_neighbors.is_empty() && self.new_neighbors.contains(&from) {
            self.new_neighbors.retain(|&n| n != from);
        }
        self.estimate.insert(from, deg);
    }

    // implement Display so you can println!("{}", node)
}
impl<T> std::fmt::Display for TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + Ord + std::fmt::Debug + std::fmt::Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.id.is_none() {
            return Ok(());
        }

        writeln!(f, "TemporalNode {{")?;
        writeln!(f, "  id:         {:?}", self.id.unwrap())?;
        writeln!(f, "  time:       {}", self.time)?;
        writeln!(f, "  changed:       {}", self.changed)?;
        writeln!(f, "  new neighs: {:?}", self.new_neighbors)?;
        writeln!(f, "  degree: {}", self.degree())?;
        writeln!(
            f,
            "  coreness:   {}",
            if self.coreness == usize::MAX {
                "∞".to_string()
            } else {
                self.coreness.to_string()
            }
        )?;
        writeln!(f, "  neighbors [{}]:", self.neighbors.len())?;
        for nbr in &self.get_neighbors() {
            writeln!(f, "    {:?}", nbr)?;
        }
        writeln!(f, "  estimates [{}]:", self.estimate.len())?;
        for (nbr, &est) in &self.estimate {
            let est_str = if est == usize::MAX {
                "∞".to_string()
            } else {
                est.to_string()
            };
            writeln!(f, "    {:?}: {}", nbr, est_str)?;
        }
        write!(f, "}}")
    }
}

// Provide a Default impl so all fields, including `aggr`, have defaults
impl<T> Default for TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug + std::fmt::Display,
{
    fn default() -> Self {
        Self {
            id: None,
            neighbors: HashMap::new(),
            estimate: HashMap::new(),
            changed: false,
            aggr: default_aggr,
            time: 0,
            memory_size: 5,
            new_neighbors: vec![],
            lost_neighbor: false,
            coreness: usize::MAX,
        }
    }
}
