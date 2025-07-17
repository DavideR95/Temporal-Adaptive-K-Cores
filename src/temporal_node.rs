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
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug,
{
    id: Option<T>,
    neighbors: HashMap<T, BitVec>,
    estimate: HashMap<T, usize>,
    changed: bool,
    aggr: fn(&BitVec) -> bool,
    time: usize,
    memory_size: usize,
    new_neighbor: bool,
    lost_neighbor: bool,
    coreness: usize,
}

impl<T> TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug,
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
            new_neighbor: false,
            lost_neighbor: false,
            coreness: usize::MAX,
        }
    }

    /// Set or replace the node’s id.
    pub fn set_id(&mut self, id: T) {
        self.id = Some(id);
    }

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

    pub fn has_changed_backup(&self) -> bool {
        self.id.is_some() && (self.changed/* || self.new_neighbor || self.lost_neighbor */)
    }

    pub fn has_changed(&self) -> bool {
        self.id.is_some() && (self.changed/* || self.new_neighbor || self.lost_neighbor */)
    }

    pub fn advance_time(&mut self) {
        // Advance the time for all neighbors
        for bitvec in self.neighbors.values_mut() {
            bitvec.push(false); // Add a new time slot, initially false
        }

        self.time += 1;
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

        let bitv = &self.neighbors[&v];
        if (self.aggr)(&bitv[bitv.len().saturating_sub(self.memory_size)..].to_bitvec()) {
            self.estimate.entry(v).or_insert_with(|| {
                self.new_neighbor = true;
                usize::MAX
            });
        }
    }

    pub fn finalize_update(&mut self) {
        if self.id.is_none() {
            return; // No id, nothing to do
        }
        // reset lost‐neighbor flag
        self.lost_neighbor = false;

        // collect keys to avoid mutating while iterating
        let to_check: Vec<T> = self.estimate.keys().cloned().collect();
        for v in to_check {
            let bitv = &self.neighbors[&v];
            if !(self.aggr)(&bitv[bitv.len().saturating_sub(self.memory_size)..].to_bitvec()) {
                self.estimate.remove(&v);
                self.lost_neighbor = true;
            }
        }
    }

    pub fn get_neighbors(&self) -> Vec<T> {
        assert!(
            self.neighbors
                .iter()
                .all(|(_, bits)| bits.len() == self.time)
        );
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
        self.new_neighbor = false;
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

    pub fn send_coreness(&mut self) -> Option<i32> {
        if self.id.is_none() || self.coreness == usize::MAX {
            return None;
        }
        self.changed = false;
        self.new_neighbor = false;
        self.lost_neighbor = false;

        Some(self.coreness as i32)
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

        if less_than {
            self.estimate.insert(from, cness);
        }

        let new_coreness = self.compute_coreness();
        if new_coreness < self.coreness {
            self.coreness = new_coreness;
            self.changed = true;
        }
    }
}

// Provide a Default impl so all fields, including `aggr`, have defaults
impl<T> Default for TemporalNode<T>
where
    T: Copy + Into<usize> + Hash + Eq + Default + std::cmp::Ord + Debug,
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
            new_neighbor: false,
            lost_neighbor: false,
            coreness: usize::MAX,
        }
    }
}
