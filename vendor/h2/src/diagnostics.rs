//! Opt-in, bounded reset diagnostics for benchmark failures. No payload logging.
use std::{fmt, sync::OnceLock, time::{SystemTime, UNIX_EPOCH}};

pub(crate) fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("DMESH_H2_RESET_DIAG").as_deref() == Ok("1"))
}

pub(crate) fn sampled(n: usize) -> bool {
    n <= 4 || n.is_power_of_two()
}

pub(crate) fn record(args: fmt::Arguments<'_>) {
    if !enabled() { return; }
    let thread = std::thread::current();
    let unix_ns = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |t| t.as_nanos());
    eprintln!("[h2-reset-diag] unix_ns={unix_ns} thread={:?} name={} {args}",
        thread.id(), thread.name().unwrap_or("unnamed"));
}
