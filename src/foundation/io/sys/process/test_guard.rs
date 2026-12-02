//! Process-wide isolation for unit tests that fork or observe descriptor EOF.

use super::{send_signal, wait_blocking, wait_nonblocking, ProcessSignal, WaitOutcome};
use std::cell::RefCell;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

static FORK_TEST_LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    static CHILDREN: RefCell<Option<Vec<i32>>> = const { RefCell::new(None) };
}

pub(crate) struct ForkTestGuard {
    _lock: MutexGuard<'static, ()>,
}

/// Acquire before creating sockets or pipes, and drop after their owners.
pub(crate) fn fork_test_guard() -> ForkTestGuard {
    CHILDREN.with(|children| {
        assert!(
            children.borrow().is_none(),
            "fork test guards cannot be nested"
        );
    });
    let lock = FORK_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    CHILDREN.with(|children| *children.borrow_mut() = Some(Vec::new()));
    ForkTestGuard { _lock: lock }
}

pub(crate) fn assert_fork_test_guard() {
    CHILDREN.with(|children| {
        assert!(
            children.borrow().is_some(),
            "forking unit tests must hold fork_test_guard for the full resource lifetime"
        );
    });
}

pub(crate) fn register_test_child(pid: i32) {
    CHILDREN.with(|children| {
        children
            .borrow_mut()
            .as_mut()
            .expect("fork test guard was checked before fork")
            .push(pid);
    });
}

pub(super) fn unregister_test_child(pid: i32) {
    CHILDREN.with(|children| {
        if let Some(children) = children.borrow_mut().as_mut() {
            children.retain(|child| *child != pid);
        }
    });
}

impl Drop for ForkTestGuard {
    fn drop(&mut self) {
        let children = CHILDREN.with(|children| children.borrow_mut().take().unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut failures = Vec::new();
        for pid in children {
            loop {
                match wait_nonblocking(pid) {
                    Ok(WaitOutcome::Running) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Ok(WaitOutcome::Running) => {
                        // Only signal a child waitpid just confirmed still belongs to us.
                        let killed = send_signal(pid, ProcessSignal::Kill);
                        let reaped = wait_blocking(pid);
                        failures.push(format!(
                            "child {pid} outlived its test scope: kill={killed:?}, wait={reaped:?}"
                        ));
                        break;
                    }
                    Ok(_) => break,
                    Err(error) if error.raw_os_error() == Some(libc::ECHILD) => break,
                    Err(error) => {
                        failures.push(format!("could not reap test child {pid}: {error}"));
                        break;
                    }
                }
            }
        }
        if !failures.is_empty() {
            let message = failures.join("\n");
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}
