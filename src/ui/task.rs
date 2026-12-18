//! Background work for the UI: every Kafka or registry call runs on a
//! worker thread, so the window never freezes.

use std::sync::mpsc::{Receiver, TryRecvError, channel};

/// A one-shot background job and its result.
pub struct Task<T> {
    rx: Option<Receiver<Result<T, String>>>,
    pub result: Option<Result<T, String>>,
}

impl<T> Default for Task<T> {
    fn default() -> Self {
        Task {
            rx: None,
            result: None,
        }
    }
}

impl<T: Send + 'static> Task<T> {
    /// Starts f on a new thread; the window repaints when it finishes.
    pub fn spawn(
        ctx: &egui::Context,
        f: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) -> Task<T> {
        let (tx, rx) = channel();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
                .unwrap_or_else(|_| Err(anyhow::anyhow!("internal error (the operation panicked)")))
                .map_err(|e| format!("{e:#}"));
            let _ = tx.send(r);
            ctx.request_repaint();
        });
        Task {
            rx: Some(rx),
            result: None,
        }
    }

    /// Restarts the job, keeping the previous result visible until the new
    /// one arrives.
    pub fn respawn(
        &mut self,
        ctx: &egui::Context,
        f: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) {
        let prev = self.result.take();
        *self = Task::spawn(ctx, f);
        self.result = prev;
    }

    /// Collects a finished result. Returns true when one just arrived.
    pub fn poll(&mut self) -> bool {
        let Some(rx) = &self.rx else { return false };
        match rx.try_recv() {
            Ok(r) => {
                self.result = Some(r);
                self.rx = None;
                true
            }
            Err(TryRecvError::Empty) => false,
            Err(TryRecvError::Disconnected) => {
                self.result = Some(Err("the operation stopped unexpectedly".into()));
                self.rx = None;
                true
            }
        }
    }

    pub fn running(&self) -> bool {
        self.rx.is_some()
    }

    pub fn is_idle(&self) -> bool {
        self.rx.is_none() && self.result.is_none()
    }

    pub fn ok(&self) -> Option<&T> {
        self.result.as_ref().and_then(|r| r.as_ref().ok())
    }

    pub fn err(&self) -> Option<&str> {
        self.result
            .as_ref()
            .and_then(|r| r.as_ref().err())
            .map(|s| s.as_str())
    }

    pub fn clear(&mut self) {
        *self = Task::default();
    }
}
