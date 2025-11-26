/*********************************************************************************
 * Modifications Copyright 2017-2019 eBay Inc.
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

use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::sync::Arc;

/// Checkpoint ID type
pub type CpId = i64;

/// Checkpoint status enumeration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CpStatus {
    Unknown = 0,

    // IO Phase
    IoReady = 1,
    Trigger = 2,

    // Flush Phase
    FlushPrepare = 3,
    Flushing = 4,
    FlushDone = 5,

    // Cleanup Phase
    Cleaning = 6,
}

impl From<u8> for CpStatus {
    fn from(v: u8) -> Self {
        match v {
            1 => CpStatus::IoReady,
            2 => CpStatus::Trigger,
            3 => CpStatus::FlushPrepare,
            4 => CpStatus::Flushing,
            5 => CpStatus::FlushDone,
            6 => CpStatus::Cleaning,
            _ => CpStatus::Unknown,
        }
    }
}

/// Checkpoint consumer enumeration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CpConsumer {
    HsClient = 0,
    IndexSvc = 1,
    BlkDataSvc = 2,
    ReplicationSvc = 3,
    Sentinel = 4,
}

impl CpConsumer {
    pub fn count() -> usize {
        Self::Sentinel as usize
    }
    
    pub fn index(self) -> usize {
        self as usize
    }
}

/// Checkpoint context - base class for consumer-specific contexts
pub trait CpContext: Send + Sync {
    /// Get the checkpoint ID
    fn id(&self) -> CpId;
    
    /// Complete the checkpoint flush
    fn complete(&self, status: bool);
}

/// Checkpoint structure
pub struct Cp {
    /// Checkpoint status
    status: AtomicU8,
    
    /// Enter count - number of threads in critical section
    enter_cnt: AtomicI64,
    
    /// Checkpoint ID
    cp_id: CpId,
    
    /// Contexts for each consumer
    contexts: Vec<Option<Box<dyn CpContext>>>,
    
    /// Is this CP part of shutdown?
    is_on_shutdown: bool,
}

impl Cp {
    /// Create a new checkpoint
    pub fn new(cp_id: CpId) -> Self {
        Self {
            status: AtomicU8::new(CpStatus::Unknown as u8),
            enter_cnt: AtomicI64::new(0),
            cp_id,
            contexts: vec![None; CpConsumer::count()],
            is_on_shutdown: false,
        }
    }
    
    /// Get checkpoint ID
    pub fn id(&self) -> CpId {
        self.cp_id
    }
    
    /// Get current status
    pub fn status(&self) -> CpStatus {
        CpStatus::from(self.status.load(Ordering::Acquire))
    }
    
    /// Set status
    pub fn set_status(&self, status: CpStatus) {
        self.status.store(status as u8, Ordering::Release);
    }
    
    /// Increment enter count
    pub fn increment_enter_cnt(&self) -> i64 {
        self.enter_cnt.fetch_add(1, Ordering::AcqRel) + 1
    }
    
    /// Decrement enter count and test if zero
    pub fn decrement_enter_cnt_testz(&self) -> bool {
        self.enter_cnt.fetch_sub(1, Ordering::AcqRel) == 1
    }
    
    /// Get enter count
    pub fn enter_cnt(&self) -> i64 {
        self.enter_cnt.load(Ordering::Acquire)
    }
    
    /// Get context for a consumer
    pub fn context(&self, consumer: CpConsumer) -> Option<&dyn CpContext> {
        self.contexts[consumer.index()].as_ref().map(|b| b.as_ref())
    }
    
    /// Set context for a consumer
    pub fn set_context(&mut self, consumer: CpConsumer, context: Box<dyn CpContext>) {
        self.contexts[consumer.index()] = Some(context);
    }
    
    /// Check if this is a shutdown CP
    pub fn is_on_shutdown(&self) -> bool {
        self.is_on_shutdown
    }
    
    /// Set shutdown flag
    pub fn set_on_shutdown(&mut self, val: bool) {
        self.is_on_shutdown = val;
    }
    
    /// Convert to string for debugging
    pub fn to_string(&self) -> String {
        format!(
            "CP={}: status={:?}, enter_count={}",
            self.cp_id,
            self.status(),
            self.enter_cnt()
        )
    }
}

impl std::fmt::Debug for Cp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cp")
            .field("cp_id", &self.cp_id)
            .field("status", &self.status())
            .field("enter_cnt", &self.enter_cnt())
            .field("is_on_shutdown", &self.is_on_shutdown)
            .finish()
    }
}

unsafe impl Send for Cp {}
unsafe impl Sync for Cp {}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_cp_creation() {
        let cp = Cp::new(1);
        assert_eq!(cp.id(), 1);
        assert_eq!(cp.status(), CpStatus::Unknown);
        assert_eq!(cp.enter_cnt(), 0);
    }
    
    #[test]
    fn test_cp_status() {
        let cp = Cp::new(1);
        cp.set_status(CpStatus::IoReady);
        assert_eq!(cp.status(), CpStatus::IoReady);
    }
    
    #[test]
    fn test_cp_enter_cnt() {
        let cp = Cp::new(1);
        cp.increment_enter_cnt();
        assert_eq!(cp.enter_cnt(), 1);
        cp.increment_enter_cnt();
        assert_eq!(cp.enter_cnt(), 2);
        
        assert!(!cp.decrement_enter_cnt_testz());
        assert_eq!(cp.enter_cnt(), 1);
        assert!(cp.decrement_enter_cnt_testz());
        assert_eq!(cp.enter_cnt(), 0);
    }
}
