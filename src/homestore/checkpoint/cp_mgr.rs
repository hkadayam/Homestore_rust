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

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::oneshot;

use super::cp::*;

/// CP Manager superblock structure
#[repr(C, packed)]
#[derive(Debug, Clone, Copy)]
pub struct CpMgrSuperBlock {
    pub magic: u64,
    pub version: u32,
    pub last_flushed_cp: CpId,
}

impl CpMgrSuperBlock {
    pub const MAGIC: u64 = 0xc0c0c01a;
    pub const VERSION: u32 = 0x1;
    
    pub fn new() -> Self {
        Self {
            magic: Self::MAGIC,
            version: Self::VERSION,
            last_flushed_cp: -1,
        }
    }
}

impl Default for CpMgrSuperBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Checkpoint trigger reason
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CpTriggerReason {
    Unknown,
    Timer,
    IndexBufferFull,
    IndexFreeBlksExceeded,
    LogStoreFull,
    DataFreeBlksExceeded,
    UserDriven,
}

/// CP callbacks trait - implemented by checkpoint consumers
pub trait CpCallbacks: Send + Sync {
    /// Called when CP is switched over
    fn on_switchover_cp(
        &mut self,
        cur_cp: Option<&Cp>,
        new_cp: &Cp,
    ) -> Option<Box<dyn CpContext>>;
    
    /// Called to flush CP data
    fn cp_flush(&mut self, cp: &Cp) -> Result<(), String>;
    
    /// Called to cleanup after CP flush
    fn cp_cleanup(&mut self, cp: &Cp);
    
    /// Get flush progress percentage
    fn cp_progress_percent(&self) -> u32;
    
    /// Attempt to repair slow CP
    fn repair_slow_cp(&mut self) {}
}

/// Checkpoint Manager
pub struct CpManager {
    /// Current checkpoint
    cur_cp: Arc<RwLock<Option<Arc<Mutex<Cp>>>>>,
    
    /// Superblock data
    superblock: Arc<Mutex<CpMgrSuperBlock>>,
    
    /// Registered CP consumers
    consumers: Arc<Mutex<HashMap<CpConsumer, Box<dyn CpCallbacks>>>>,
    
    /// Trigger mutex
    trigger_mtx: Arc<Mutex<TriggerState>>,
    
    /// CP timer interval
    cp_timer_interval_ms: u64,
    
    /// Shutdown flag
    shutdown_initiated: Arc<Mutex<bool>>,
    
    /// Metrics (placeholder)
    metrics: CpMetrics,
}

/// Internal trigger state
struct TriggerState {
    in_flush_phase: bool,
    pending_trigger: bool,
}

/// CP Metrics placeholder
#[derive(Debug, Default)]
struct CpMetrics {
    cp_count: u64,
    back_to_back_cps: u64,
}

impl CpManager {
    /// Create a new CP Manager
    pub fn new(cp_timer_interval_ms: u64) -> Self {
        let sb = CpMgrSuperBlock::new();
        let first_cp = Arc::new(Mutex::new(Cp::new(sb.last_flushed_cp + 1)));
        first_cp.lock().unwrap().set_status(CpStatus::IoReady);
        
        Self {
            cur_cp: Arc::new(RwLock::new(Some(first_cp))),
            superblock: Arc::new(Mutex::new(sb)),
            consumers: Arc::new(Mutex::new(HashMap::new())),
            trigger_mtx: Arc::new(Mutex::new(TriggerState {
                in_flush_phase: false,
                pending_trigger: false,
            })),
            cp_timer_interval_ms,
            shutdown_initiated: Arc::new(Mutex::new(false)),
            metrics: CpMetrics::default(),
        }
    }
    
    /// Start the CP manager
    pub fn start(&self, first_time_boot: bool) {
        if first_time_boot {
            // Create first CP and write superblock
            println!("Starting CP Manager - first time boot");
        }
    }
    
    /// Start CP timer
    pub fn start_timer(&self) {
        println!("CP timer set to {} ms", self.cp_timer_interval_ms);
        // TODO: Implement timer using tokio
    }
    
    /// Register a CP consumer
    pub fn register_consumer(
        &self,
        consumer: CpConsumer,
        mut callbacks: Box<dyn CpCallbacks>,
    ) {
        let cur_cp_opt = self.cur_cp.read().unwrap();
        if let Some(cur_cp_arc) = cur_cp_opt.as_ref() {
            let cur_cp = cur_cp_arc.lock().unwrap();
            let context = callbacks.on_switchover_cp(None, &cur_cp);
            if let Some(ctx) = context {
                drop(cur_cp); // Release lock before modifying
                let mut cur_cp_mut = cur_cp_arc.lock().unwrap();
                cur_cp_mut.set_context(consumer, ctx);
            }
        }
        
        self.consumers.lock().unwrap().insert(consumer, callbacks);
    }
    
    /// Get current CP with guard
    pub fn cp_guard(&self) -> CpGuard {
        CpGuard::new(self.cur_cp.clone())
    }
    
    /// Enter CP critical section
    pub fn cp_io_enter(&self) -> Option<Arc<Mutex<Cp>>> {
        let cur_cp_opt = self.cur_cp.read().unwrap();
        if let Some(cp_arc) = cur_cp_opt.as_ref() {
            cp_arc.lock().unwrap().increment_enter_cnt();
            Some(Arc::clone(cp_arc))
        } else {
            None
        }
    }
    
    /// Exit CP critical section
    pub fn cp_io_exit(&self, cp_arc: &Arc<Mutex<Cp>>) {
        let mut cp = cp_arc.lock().unwrap();
        let should_flush = cp.decrement_enter_cnt_testz() && 
                          cp.status() == CpStatus::FlushPrepare;
        
        if should_flush {
            drop(cp); // Release lock before flushing
            self.cp_start_flush(Arc::clone(cp_arc));
        }
    }
    
    /// Trigger CP flush
    pub async fn trigger_cp_flush(
        &self,
        force: bool,
        reason: CpTriggerReason,
    ) -> Result<bool, String> {
        self.do_trigger_cp_flush(force, false, reason).await
    }
    
    /// Internal trigger CP flush implementation
    async fn do_trigger_cp_flush(
        &self,
        force: bool,
        flush_on_shutdown: bool,
        reason: CpTriggerReason,
    ) -> Result<bool, String> {
        let mut trigger_state = self.trigger_mtx.lock().unwrap();
        
        if trigger_state.in_flush_phase {
            if force && (!*self.shutdown_initiated.lock().unwrap() || flush_on_shutdown) {
                trigger_state.pending_trigger = true;
                // TODO: Return future for back-to-back CP
                return Ok(false);
            } else {
                return Ok(false);
            }
        }
        
        trigger_state.in_flush_phase = true;
        drop(trigger_state);
        
        // Get current CP
        let cur_cp_arc = {
            let cur_cp_opt = self.cur_cp.read().unwrap();
            cur_cp_opt.as_ref().ok_or("No current CP")?.clone()
        };
        
        {
            let mut cur_cp = cur_cp_arc.lock().unwrap();
            cur_cp.set_status(CpStatus::Trigger);
            cur_cp.set_on_shutdown(flush_on_shutdown);
            println!(
                "Time to flush CP {} - reason: {:?}",
                cur_cp.id(),
                reason
            );
        }
        
        // Create new CP
        let new_cp_id = cur_cp_arc.lock().unwrap().id() + 1;
        let new_cp = Arc::new(Mutex::new(Cp::new(new_cp_id)));
        new_cp.lock().unwrap().set_status(CpStatus::IoReady);
        
        // Switchover consumers
        {
            let mut consumers = self.consumers.lock().unwrap();
            let cur_cp = cur_cp_arc.lock().unwrap();
            let mut new_cp_mut = new_cp.lock().unwrap();
            
            for (consumer, callbacks) in consumers.iter_mut() {
                let context = callbacks.on_switchover_cp(Some(&cur_cp), &new_cp_mut);
                if let Some(ctx) = context {
                    new_cp_mut.set_context(*consumer, ctx);
                }
            }
        }
        
        // Switch to new CP
        {
            cur_cp_arc.lock().unwrap().set_status(CpStatus::FlushPrepare);
            *self.cur_cp.write().unwrap() = Some(new_cp);
        }
        
        // TODO: RCU synchronization equivalent
        
        Ok(true)
    }
    
    /// Start flushing a CP
    fn cp_start_flush(&self, cp_arc: Arc<Mutex<Cp>>) {
        {
            let mut cp = cp_arc.lock().unwrap();
            cp.set_status(CpStatus::Flushing);
            println!("Starting CP flush for CP {}", cp.id());
        }
        
        // Flush all consumers
        let mut consumers = self.consumers.lock().unwrap();
        for (consumer, callbacks) in consumers.iter_mut() {
            if *consumer == CpConsumer::ReplicationSvc {
                continue; // Skip replication for now
            }
            
            let cp = cp_arc.lock().unwrap();
            if cp.context(*consumer).is_some() {
                drop(cp); // Release lock
                if let Err(e) = callbacks.cp_flush(&cp_arc.lock().unwrap()) {
                    eprintln!("CP flush error for {:?}: {}", consumer, e);
                }
            }
        }
        
        // Handle replication service last
        if let Some(repl_cb) = consumers.get_mut(&CpConsumer::ReplicationSvc) {
            let cp = cp_arc.lock().unwrap();
            drop(cp);
            let _ = repl_cb.cp_flush(&cp_arc.lock().unwrap());
        }
        
        drop(consumers);
        self.on_cp_flush_done(cp_arc);
    }
    
    /// Called when CP flush is done
    fn on_cp_flush_done(&self, cp_arc: Arc<Mutex<Cp>>) {
        {
            let mut cp = cp_arc.lock().unwrap();
            cp.set_status(CpStatus::FlushDone);
            println!("CP {} flush completed", cp.id());
        }
        
        // Update superblock
        {
            let mut sb = self.superblock.lock().unwrap();
            sb.last_flushed_cp += 1;
            // TODO: Write superblock to disk
        }
        
        // Cleanup
        self.cleanup_cp(&cp_arc);
        
        // Mark flush phase as done
        let mut trigger_state = self.trigger_mtx.lock().unwrap();
        trigger_state.in_flush_phase = false;
        let pending = trigger_state.pending_trigger;
        trigger_state.pending_trigger = false;
        drop(trigger_state);
        
        // Trigger back-to-back CP if needed
        if pending && !cp_arc.lock().unwrap().is_on_shutdown() {
            println!("Triggering back-to-back CP");
            // TODO: Trigger next CP
        }
    }
    
    /// Cleanup CP
    fn cleanup_cp(&self, cp_arc: &Arc<Mutex<Cp>>) {
        {
            let mut cp = cp_arc.lock().unwrap();
            cp.set_status(CpStatus::Cleaning);
        }
        
        let mut consumers = self.consumers.lock().unwrap();
        for (_, callbacks) in consumers.iter_mut() {
            callbacks.cp_cleanup(&cp_arc.lock().unwrap());
        }
    }
    
    /// Check if CP has been flushed
    pub fn has_cp_flushed(&self, cp_id: CpId) -> bool {
        self.superblock.lock().unwrap().last_flushed_cp >= cp_id
    }
    
    /// Shutdown CP manager
    pub async fn shutdown(&self) {
        println!("Shutting down CP Manager");
        
        *self.shutdown_initiated.lock().unwrap() = true;
        
        // Trigger final flush
        let _ = self.do_trigger_cp_flush(true, true, CpTriggerReason::UserDriven).await;
        
        // Clear current CP
        *self.cur_cp.write().unwrap() = None;
        
        println!("CP Manager shutdown complete");
    }
}

/// CP Guard - RAII wrapper for CP critical section
pub struct CpGuard {
    cp: Option<Arc<Mutex<Cp>>>,
    cur_cp_ref: Arc<RwLock<Option<Arc<Mutex<Cp>>>>>,
}

impl CpGuard {
    fn new(cur_cp_ref: Arc<RwLock<Option<Arc<Mutex<Cp>>>>>) -> Self {
        let cp = {
            let cur_cp_opt = cur_cp_ref.read().unwrap();
            if let Some(cp_arc) = cur_cp_opt.as_ref() {
                cp_arc.lock().unwrap().increment_enter_cnt();
                Some(Arc::clone(cp_arc))
            } else {
                None
            }
        };
        
        Self { cp, cur_cp_ref }
    }
    
    /// Get the CP
    pub fn get(&self) -> Option<Arc<Mutex<Cp>>> {
        self.cp.as_ref().map(Arc::clone)
    }
    
    /// Get context for a consumer
    pub fn context(&self, consumer: CpConsumer) -> Option<Box<dyn CpContext>> {
        self.cp.as_ref().and_then(|cp_arc| {
            let cp = cp_arc.lock().unwrap();
            // TODO: Return proper context reference
            None
        })
    }
}

impl Drop for CpGuard {
    fn drop(&mut self) {
        if let Some(cp_arc) = &self.cp {
            let should_flush = {
                let mut cp = cp_arc.lock().unwrap();
                cp.decrement_enter_cnt_testz() && cp.status() == CpStatus::FlushPrepare
            };
            
            if should_flush {
                // TODO: Trigger flush
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_cp_manager_creation() {
        let mgr = CpManager::new(10000);
        assert!(mgr.cur_cp.read().unwrap().is_some());
    }
    
    #[test]
    fn test_superblock() {
        let sb = CpMgrSuperBlock::new();
        assert_eq!(sb.magic, CpMgrSuperBlock::MAGIC);
        assert_eq!(sb.version, CpMgrSuperBlock::VERSION);
        assert_eq!(sb.last_flushed_cp, -1);
    }
}
