/*********************************************************************************
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 *********************************************************************************/

//! Streams - Stream-based Virtual Device implementations
//!
//! This module provides high-level stream abstractions built on top of
//! the core device layer. Each stream type provides a different access pattern:
//! - SimpleLogStreamVdev: Simple append-only log stream operations
//! - FixedBlkStreamVdev: Fixed-size block stream operations with invalidation
//!
//! ## StreamsManager
//! The `StreamsManager` is the central manager for all stream-based vdevs,
//! providing type-specific APIs for creating and loading stream vdevs with
//! separate meta_clients for each stream type.

pub mod simple_log_stream_vdev;
pub mod fixed_blk_stream_vdev;
pub mod streams_manager;

// Re-exports
pub use simple_log_stream_vdev::SimpleLogStreamVdev;
pub use fixed_blk_stream_vdev::{FixedBlkStreamVdev, FixedBlkStreamConfig};
pub use streams_manager::StreamsManager;
