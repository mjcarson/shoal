//! The tasks the UI runs its work on, and what a panic in one does to the terminal
//!
//! Nothing on the event loop awaits a node: whatever does runs on a task started by [`spawn`], and posts
//! what came of it to the loop. A panic in such a task is its work's failure and not the UI's, so it is
//! handed back as a message to show.
//!
//! Catching it is only half of that. A panic hook is process-wide, and [`ratatui::init`] installs one that
//! puts the terminal back on a panic in *any* thread, which would leave the UI drawing on a terminal that
//! is no longer its own. [`guard_terminal`] keeps that hook for the UI's own task.

use crossterm::event::{DisableBracketedPaste, DisableMouseCapture};
use crossterm::execute;
use futures::FutureExt;
use std::any::Any;
use std::future::Future;
use std::io::stdout;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::task::AbortHandle;
use tracing::{Level, event};

/// The most reports of a panic kept until the terminal is released
const KEPT_REPORTS: usize = 16;

/// Whether the UI holds the terminal, so a panic elsewhere must leave it alone
static GUARDED: AtomicBool = AtomicBool::new(false);

/// The reports of the panics that happened off the UI's task while it held the terminal
static REPORTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

tokio::task_local! {
    /// Set on the task that draws the UI, and on no other
    static ON_UI: ();
}

/// Take the lock on the reports, which no panic can leave half written
fn reports() -> MutexGuard<'static, Vec<String>> {
    REPORTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a panic said
///
/// # Arguments
///
/// * `payload` - What the panic was raised with
fn message(payload: &(dyn Any + Send)) -> String {
    // `panic!` raises one of these two, and `panic_any` whatever it is given
    if let Some(said) = payload.downcast_ref::<&str>() {
        (*said).to_owned()
    } else if let Some(said) = payload.downcast_ref::<String>() {
        said.clone()
    } else {
        "it gave no message".to_owned()
    }
}

/// Run work on a task of its own, a panic in it handed to `panicked` as what to tell the user
///
/// It is one task and not a task watching another, so what this hands back stops the work itself: the work is
/// dropped where it waits, and `panicked` is not called.
///
/// # Arguments
///
/// * `work` - The work, which posts what came of it itself
/// * `panicked` - What to do if the work panics, given a line that says so
pub fn spawn<W, P, F>(work: W, panicked: P) -> AbortHandle
where
    W: Future<Output = ()> + Send + 'static,
    P: FnOnce(String) -> F + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        // nothing the work held is looked at again once it has unwound
        if let Err(payload) = AssertUnwindSafe(work).catch_unwind().await {
            // the payload is not `Sync`, so it is read before anything is awaited
            let said = format!("shoalctl panicked: {}", message(payload.as_ref()));
            drop(payload);
            panicked(said).await;
        }
    })
    .abort_handle()
}

/// Run the UI, marking its task as the one whose panic ends it
///
/// # Arguments
///
/// * `ui` - The UI's event loop
pub async fn on_ui<U: Future>(ui: U) -> U::Output {
    ON_UI.scope((), ui).await
}

/// Leave the terminal to the UI when anything but the UI panics, until [`released`]
///
/// Call this once the hook that restores the terminal is installed, since it is that hook this keeps for
/// the UI's own task. Any other panic has its report logged and kept, and touches nothing.
pub fn guard_terminal() {
    let restoring = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        // a panic off the UI's task is not the end of the UI
        if GUARDED.load(Ordering::SeqCst) && ON_UI.try_with(|()| ()).is_err() {
            // the log has it now, and the terminal once the UI is done with it
            event!(Level::ERROR, msg = "a task panicked", report = %info);
            let mut kept = reports();
            if kept.len() < KEPT_REPORTS {
                kept.push(info.to_string());
            }
            return;
        }
        // the hook in place restores all but the mouse and what is pasted, which only this crate captured
        if GUARDED.swap(false, Ordering::SeqCst) {
            let _ = execute!(stdout(), DisableMouseCapture, DisableBracketedPaste);
        }
        restoring(info);
    }));
    GUARDED.store(true, Ordering::SeqCst);
}

/// Stop guarding the terminal, handing back the report of each panic kept while it was guarded
#[must_use]
pub fn released() -> Vec<String> {
    GUARDED.store(false, Ordering::SeqCst);
    std::mem::take(&mut *reports())
}
