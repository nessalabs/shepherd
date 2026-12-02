# Shepherd guide

The detailed reference for Shepherd. The [README](../README.md) is the short
version.

## Calling from code that does not use Tokio

Callers that are not inside Tokio use `shepherd::blocking` (on by default).
It owns a small multi-thread runtime — or borrows a handle you already have —
and never calls `block_on` from a thread that is already driving a runtime.

```rust
use std::time::Duration;
use shepherd::{EnvPolicy, OutputMode, ProcessSpec};
use shepherd::blocking::BlockingSupervisor;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = BlockingSupervisor::new();
    let spec = ProcessSpec::new("printf")
        .arg("ok")
        .env(EnvPolicy::Clear(Vec::new()))
        .output(OutputMode::Capture {
            buffer_bytes: 65_536,
            tail_bytes: 4_096,
        });
    let run = supervisor.run(spec, Duration::from_secs(5))?;
    assert!(run.all_verified());
    Ok(())
}
```

`run` applies one deadline to spawn *and* wait. On expiry Shepherd terminates
the scope (process group or Job Object) and reports whether reap was verified.
A naive `block_on` from inside a Tokio worker panics; `from_handle` and the
owned runtime avoid that. A current-thread handle cannot be driven from the
thread that is already running that runtime. Same-runtime multi-thread calls
release the scheduler worker with `block_in_place` before joining their helper.
Same-runtime `LocalSet` calls are refused before process admission; use the
async supervisor or `tokio::task::spawn_blocking` there.

Scope creation is allowed only before shutdown starts. The existing `create_scope()`
method panics after that point; use `try_create_scope()` to handle
`ScopeCreationError::SupervisorClosed`, including creation racing with shutdown.
Rejected creation allocates no scope id or retained state.

## Background tasks

`BackgroundTask::start(supervisor.clone(), spec, options, clock)` returns a handle
without waiting for a command. `status()` and `output()` observe it; `wait().await`
returns its retained exit, bounded output tail and cleanup evidence. Dropping the
handle or cancelling a wait leaves the command with its worker. `cancel()` requests
scope cleanup; callers inspect `cleanup_verified()` on the result.

Tasks do not restart or survive the supervisor's host process. The caller owns
concurrency limits, persistent records and session association. See
[the lifecycle and ordering contract](decisions/0024-background-tasks.md).

## Services and kept processes

`ServiceSupervisor` keeps named processes running. A `Service` builds each run and
checks it is ready (returning a value, such as an address). Runs restart with
backoff when they exit or miss readiness, and status arrives on a `watch` channel.

```rust,ignore
let services = shepherd::service_supervisor(&supervisor);
let handle = services.start(KeptName::new("tunnel")?, Tunnel::new(), ServiceOptions {
    kept: Some(shepherd::kept_processes(state_dir.join("kept"), "my-app")?),
    ..ServiceOptions::default()
})?;
let url = handle.ready().await;            // what Tunnel::ready returned
handle.stop(ServiceStop::Leave).await;     // or ServiceStop::Terminate to turn it off
```

With `kept`, a run outlives its owner (Linux and macOS). It is owned by a record
written before the program may run, so it is never a hidden orphan:
`kept_processes(dir, owner).list()` shows every live one, and the next owner adopts it
while its spec fingerprint still matches. Without `kept`, a run stops with its owner
like any other scoped process. See [ADR 0023](decisions/0023-service-mode-and-kept-processes.md).

## Platform guarantees

| Capability | Linux cgroup v2 / fallback | macOS | Windows |
| --- | --- | --- | --- |
| Roots waited/reaped | yes | yes | yes |
| Detached containment | yes / no | no | yes (Job Object) |
| Force cleanup | cgroup.kill / best-effort killpg | best-effort killpg | Job Object |
| Cached CPU / RSS | yes | yes (libproc) | yes (process handles) |
| Cached peak RSS / I/O | yes | Unsupported | yes |


Guarantees are reported at runtime through the `Capabilities` type. See the design doc for the implementation matrix and explicit OS limits.

## Containment, statistics and output

Linux selects containment at construction. Use `supervisor.capabilities()` to inspect
it. Privileged test requirements and commands: [ADR 0012](decisions/0012-privileged-cgroup-ci.md).
Cgroup containment does not imply cleanup after abrupt supervisor SIGKILL.

Configure sampling with `.stats_interval(Duration::from_millis(250))` on the builder.
`stats(pid).await` returns the last interval observation (`StatsError::NotReady`
before the first sample). CPU 1.0 means one fully used core; uptime is at sample time.

Capture bytes with `ProcessSpec::output(OutputMode::Capture { buffer_bytes: 65536,
tail_bytes: 4096 })`. Call `supervisor.take_output(pid)` once; its observer
`read()` drains the bounded queue and returns the tail, dropped-byte count, and
EOF/error status. Both pipes share the byte budget. Retaining the observer never
keeps a process alive.

`with_scope` returns the closure value and a separate termination report. On caller
cancellation cleanup continues; retain the scope ID from the closure and await
`wait_scope_cleanup(id)` to inspect the result. Nested blocks own independent scopes.


Completed process exits, scope reports, cancellation reports and unclaimed completed
output retain up to 256 entries per category. Keep returned values or take an output
observer for longer retention. Live/unverified ownership is never evicted.

Process-group scopes keep a small private anchor process until scope cleanup.
Windows has no generic graceful signal; force follows the configured grace interval.
Use a running runtime for verified shutdown. See [ownership review](OWNERSHIP.md)
and [validation evidence](VALIDATION.md).

## Observe a process tree

Use one read-only API for any **OS PID**, including a program Shepherd did not launch:

```rust,no_run
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let observer = shepherd::process_observer();
let tree = observer.tree(12345).await?;
for process in &tree.processes {
    println!("{} parent={:?} {}", process.identity.os_pid,
        process.parent_os_pid, process.name);
}
let updated = observer.refresh_tree(tree.root).await?;
# Ok(())
# }
```

For a managed root, obtain the OS PID with `supervisor.os_pid(process_id)` and
pass it to the same `observer.tree(os_pid)` method. Shepherd's logical `ProcessId`
is not an OS PID. `observer.snapshot()` enumerates all visible processes. Results
are owned snapshots; call again at your desired interval. No background polling
runs between requests. Nodes are returned in parent-before-child order with parent
PIDs for rendering a hierarchy. Linux user threads are excluded.

Observation never registers, signals, waits for, or takes ownership of a process.
Dropping an observer leaves the processes running. This works on Linux, macOS and
Windows, subject to OS permissions. Enumeration is **always best-effort and
non-atomic**: invisible/short-lived processes may be missing, and reparented children
cannot be reconstructed as historical descendants. `NotVisible` is not proof of
exit. Start times have second resolution (or are unavailable); `refresh_tree`
rejects a changed reported identity but cannot rule out every instance of PID reuse.
Observation identities must never be used as authority to signal or reap.

This API exposes topology and names, not aggregate resource usage. Existing managed
root statistics remain available through `supervisor.stats(process_id)`.

### Aggregate resource usage

`observer.tree_usage(os_pid).await` measures a visible root and its descendants.
`observer.refresh_tree_usage(&previous).await` checks the root identity and refreshes
its usage. Compare snapshots with `next.usage.totals(Some(&previous.usage))` for CPU
cores and current memory totals, including contributor counts. The first snapshot
has no CPU rate. Missing measurements are explicit errors, never fabricated zeroes.

`supervisor.scope_usage(scope_id).await` returns sampled group usage on macOS or
native accounting on Linux cgroups and Windows Jobs. Unsupported backends fail
explicitly. These are read-only, on-demand APIs; see the
[aggregate statistics guide](AGGREGATE_STATISTICS.md) for field meanings and limits.

[Heap lifetime verification](HEAP_VERIFICATION.md) explains allocation checks and their limits.
