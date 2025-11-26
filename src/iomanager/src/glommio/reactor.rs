use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    future::Future,
    pin::Pin,
    rc::Rc,
    sync::Arc,
};

use glommio::{
    channels::{shared_channel, SharedReceiver, SharedSender},
    sync::{Semaphore, WaitQueue},
    LocalExecutorBuilder,
};

pub type ReactorId = usize;
pub type LockId = u64;

#[derive(Debug, Clone, Copy)]
pub struct WakeMsg {
    pub lock_id: LockId,
}

thread_local! { static CURRENT_REACTOR_ID: Cell<Option<ReactorId>> = Cell::new(None); }

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + 'static>>;

pub struct Reactor {
    rid: ReactorId,
    lock_sender: RefCell<Option<SharedSender<WakeMsg>>>,
    lock_receiver: SharedReceiver<WakeMsg>,
    task_sender: SharedSender<BoxFutureUnit>,
    wait_map: Rc<RefCell<HashMap<LockId, Rc<WaitQueue>>>>,
    handle: glommio::executor::JoinHandle<()>,
    stop_sem: Arc<Semaphore>,
}

impl Reactor {
    /// Create a reactor pinned to CPU = rid. Returns fully constructed Reactor.
    pub fn create(rid: ReactorId) -> Result<Self, glommio::GlommioError> {
        let (lock_sender, lock_receiver) = shared_channel::new_bounded(1024);
        let (task_sender, task_receiver) = shared_channel::new_bounded(1024);
        let stop_sem = Arc::new(Semaphore::new(0));

        // Shared structures prior to executor start (wrapped in Rc to avoid unsafe
        // pointer cast).
        let wait_map: Rc<RefCell<HashMap<LockId, Rc<WaitQueue>>>> = Rc::new(RefCell::new(HashMap::new()));
        let stop_clone = stop_sem.clone();

        // Spawn executor pinned to CPU rid.
        let handle = LocalExecutorBuilder::new().pin_to_cpu(rid).spawn(move || async move {
            // Set thread-local current reactor id for tasks running on this executor.
            CURRENT_REACTOR_ID.with(|c| c.set(Some(rid)));
            // Lock Wake loop
            {
                let receiver_for_wake = lock_receiver.clone();
                let wait_map_for_wake = wait_map.clone();
                glommio::spawn_local(async move {
                    while let Some(msg) = receiver_for_wake.recv().await {
                        if let Some(wq) = wait_map_for_wake.borrow().get(&msg.lock_id) {
                            wq.wake_one();
                        }
                    }
                })
                .detach();
            }

            // Task dispatch loop
            {
                let task_recv_for_dispatch = task_receiver.clone();
                glommio::spawn_local(async move {
                    while let Some(fut) = task_recv_for_dispatch.recv().await {
                        glommio::spawn_local(fut).detach();
                    }
                })
                .detach();
            }
            // Await shutdown signal.
            stop_clone.acquire(1).await.expect("Semaphore acquire");
        })?;

        Ok(Self {
            rid,
            lock_sender: RefCell::new(Some(lock_sender)),
            lock_receiver,
            task_sender,
            wait_map,
            handle,
            stop_sem,
        })
    }

    pub fn id(&self) -> ReactorId { self.rid }

    /// Get or create WaitQueue for a given lock id.
    pub fn wait_queue(&self, lock_id: LockId) -> Rc<WaitQueue> {
        if let Some(existing) = self.wait_map.borrow().get(&lock_id) {
            return existing.clone();
        }
        let wq = Rc::new(WaitQueue::new());
        self.wait_map.borrow_mut().insert(lock_id, wq.clone());
        wq
    }

    /// Send wake message to this reactor (if sender still present).
    pub fn wake(&self, lock_id: LockId) {
        if let Some(s) = self.lock_sender.borrow().as_ref() {
            let _ = s.try_send(WakeMsg { lock_id });
        }
    }

    /// Enqueue a future to run on this reactor's executor.
    pub fn spawn_future(&self, fut: BoxFutureUnit) {
        let _ = self.task_sender.try_send(fut); // drop if channel full
    }

    /// Shutdown this reactor's executor gracefully.
    pub async fn shutdown(&self) {
        // Drop sender to let wake loop exit after channel close.
        let _ = self.lock_sender.borrow_mut().take();

        // Signal executor to stop.
        self.stop_sem.add_permits(1);
        let _ = self.handle.join().await;
    }

    /// Helper to create many reactors.
    pub fn spawn_all(num: usize) -> Result<Vec<Reactor>, glommio::GlommioError> {
        let mut v = Vec::with_capacity(num);
        for rid in 0..num {
            v.push(Reactor::create(rid)?);
        }
        Ok(v)
    }
}

/// Accessor for current reactor id; returns None if called outside reactor
/// thread.
pub fn current_reactor_id() -> Option<ReactorId> { CURRENT_REACTOR_ID.with(|c| c.get()) }
