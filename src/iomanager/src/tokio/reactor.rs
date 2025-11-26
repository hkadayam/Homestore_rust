use std::{future::Future, pin::Pin, thread};

use tokio::{
    runtime::Runtime,
    sync::mpsc::{unbounded_channel, UnboundedSender},
};

pub type ReactorId = usize;
pub type LockId = u64;

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

pub struct Reactor {
    rid: ReactorId,
    task_sender: UnboundedSender<BoxFutureUnit>,
    _thread_handle: thread::JoinHandle<()>,
}

impl Reactor {
    /// Create a reactor that runs in its own thread with a tokio runtime.
    pub fn create(rid: ReactorId) -> Self {
        let (task_sender, mut task_receiver) = unbounded_channel::<BoxFutureUnit>();

        let handle = thread::Builder::new()
            .name(format!("reactor-{}", rid))
            .spawn(move || {
                let rt = Runtime::new().expect("Failed to create tokio runtime");

                rt.block_on(async {
                    // Listen for incoming futures and execute them
                    while let Some(fut) = task_receiver.recv().await {
                        tokio::spawn(fut);
                    }
                    // Channel closed, exit the runtime
                });
            })
            .expect("Failed to spawn reactor thread");

        Self { rid, task_sender, _thread_handle: handle }
    }

    pub fn spawn_all(num: usize) -> Vec<Reactor> { (0..num).map(|rid| Reactor::create(rid)).collect() }

    pub fn id(&self) -> ReactorId { self.rid }

    /// Enqueue a future to run on this reactor's thread.
    pub fn spawn_future(&self, fut: BoxFutureUnit) {
        let _ = self.task_sender.send(fut); // Ignore if channel is closed
    }

    pub fn wake(&self, _lock_id: LockId) {
        // No-op for tokio - no distributed locking support
    }

    pub async fn shutdown(&self) {
        // Dropping the sender will close the channel and cause the thread to
        // exit The thread handle will be dropped when the Reactor is
        // dropped
    }
}

/// Accessor for current reactor id.
/// Tokio doesn't have reactor affinity, always returns None.
pub fn current_reactor_id() -> Option<ReactorId> { None }
