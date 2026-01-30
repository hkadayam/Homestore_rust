/***************************************************************************
 * ****** Modifications Copyright 2017-2019 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 ***************************************************************
 * ***** */

//! Index module - B-tree implementations for HomeStore
//!
//! This module provides Copy-On-Write B-tree implementation that works
//! with the checkpoint system and virtual devices.

pub mod btree_node;
pub mod btree_base;
pub mod mem_btree;
pub mod cow_btree;
pub mod index_manager;

#[cfg(test)]
mod tests;

pub use btree_node::*;
pub use btree_base::*;
pub use mem_btree::*;
pub use cow_btree::*;
pub use index_manager::*;
