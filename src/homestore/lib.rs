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

//! HomeStore Rust - Device Management & Checkpointing
//!
//! This library provides device management and checkpoint functionality for
//! HomeStore, including physical device handling, chunk management, I/O
//! operations using tokio_uring for high-performance async I/O, and
//! crash-consistent checkpointing.

// Temporarily disable device and checkpoint modules for isolated blkalloc
// testing pub mod device;
// pub mod checkpoint;
pub mod blkalloc;
pub mod common; // needed for blkalloc tests

// pub use device::*;
// pub use checkpoint::*;
// meta module temporarily disabled for isolated blkalloc testing
// pub mod meta;
// pub use meta::*;
pub use blkalloc::*;
pub use common::*; // re-export common types for tests
