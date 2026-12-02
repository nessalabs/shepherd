# shepherd

A Rust library that starts child processes and makes sure they are really gone
when you are done with them. Every process belongs to a scope. When the scope
ends, Shepherd stops its processes, waits for them to exit, and reports
whether it could confirm that they are gone.

Shepherd gives you the mechanism: start, own, stop, reap and measure. You
decide the policy: when to start, how long to wait, what to restart.

It works on Linux, macOS and Windows. What it can guarantee differs by
platform; see the [platform table](docs/GUIDE.md#platform-guarantees) and
the [validation evidence](docs/VALIDATION.md).

## Use it

```rust
use shepherd::{ProcessSpec, SupervisorBuilder};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = SupervisorBuilder::new().build();
    let result = supervisor.with_scope(
        vec![ProcessSpec::new("sleep").arg("30")],
        |scope| async move { Ok::<_, std::io::Error>(scope.processes().len()) },
    ).await;
    let process_count = result.result??;   // what your closure returned
    assert_eq!(process_count, 1);
    assert!(result.termination?.all_verified());  // the scope's processes are gone
    Ok(())
}
```

Not using Tokio? `shepherd::blocking::BlockingSupervisor` does the same from
plain threads.

Beyond scopes, Shepherd can:

- run a **background task** you check on later (`BackgroundTask`),
- keep a named **service** running and restart it when it exits
  (`ServiceSupervisor`), optionally letting it outlive your app,
- **capture output** with a fixed memory budget,
- **observe** any process tree and its CPU and memory use, even ones it did not
  start.

The [guide](docs/GUIDE.md) covers each of these.

## Develop

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
( cd tools/ddd-arch-check && node --experimental-strip-types check.ts )   # layer rules
```

The code is split into layers that only depend inward: `shepherd-domain`
(pure rules, no I/O), `shepherd-app` (services and ports), `shepherd-infra`
(OS adapters), and `shepherd` (the public crate). CI enforces this.

## Learn more

- [Guide](docs/GUIDE.md): the full reference.
- [State atlas](docs/state/README.md): ownership, failure outcomes and model
  checks.
- [Design](docs/DESIGN.md), [diagrams](docs/DIAGRAMS.md),
  [glossary](docs/GLOSSARY.md) and [decisions](docs/decisions/).
- [Unsafe code](docs/UNSAFE_CODE.md) and
  [heap checks](docs/HEAP_VERIFICATION.md).
- [AGENTS.md](AGENTS.md): rules for changing this repository.

## License

Apache-2.0.
