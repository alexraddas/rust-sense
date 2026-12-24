# rust-sense

Sense home energy monitor through the Sense cloud: sign-in with optional two-step code, live power and daily/monthly totals.

A [HomeControl](https://github.com/alexraddas) device driver in Rust, published so it can be reused as a starting point in other projects. It implements the `Driver` trait from [rust-driver-sdk](https://github.com/alexraddas/rust-driver-sdk) and has no dependency on the rest of HomeControl.

## What it does

Sense home energy monitor through the Sense cloud (there is no local API).

Sign-in: `POST authenticate` (form: email, password) answers an access
token, a refresh token, the user and the monitor. An account with two-step
sign-in answers 401 with an `mfa_token` instead: that, the code from the
authenticator app and the time go to `authenticate/mfa`. A 401 later is
answered by `renew` (the refresh token rotates); if that fails too, sign in
again. The password goes to Sense only, over TLS checked against the public
roots; the tokens stay in memory.

Readings: `GET app/{monitor}/realtime_update` (what the home uses now, solar,
volts, hertz, the devices Sense sees running) once a minute, as Sense asks
of clients that don't need the live stream; the day's and the month's
totals (`app/monitors/{monitor}/history/usage`, and `/solar` when the
monitor has solar) every 10 minutes; the device names every hour.

Reference: github.com/scottbonline/sense (sense_energy), as of 2026-12.

## Notes

Sense home energy monitor through the Sense cloud (no local API): form sign-in with optional two-step code, token renewal; `realtime_update` polled once a minute (not the live stream), day and month totals every 10 minutes

## Interface

- Driver id: `sense` (gateway: one instance serves several devices, commands are addressed by proxy id)
- Settings read (`ctx.prop`): `Code`, `Email`, `Password`
- Commands handled: none

## Using it in your own program

```toml
[dependencies]
rust-sense = { git = "https://github.com/alexraddas/rust-sense" }
hc-driver-sdk = { git = "https://github.com/alexraddas/rust-driver-sdk", tag = "v0.1.0" }
tokio = { version = "1", features = ["full"] }
```

```rust
use hc_driver_sdk::{Driver, ctx::Ctx};
use hc_driver_sdk::protocol::{DeviceConfig, GatewayConfig, ProxyBinding};
use std::{collections::HashMap, sync::Arc};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Everything the driver reports arrives here as one JSON line each:
    // {"id":1,"m":{"t":"state","proxyId":..,"patch":{..}}}, events, status, logs.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let settings: HashMap<String, String> = HashMap::from([("Code".into(), "...".into())]);
    // A gateway serves several devices: its own settings, plus each device it
    // looks after with the proxies (controls) it reports on. The proxy types
    // it expects are in the driver's source.
    let devices = vec![DeviceConfig { device_id: 2, name: "My sense".into(), address: None, properties: HashMap::new(), proxies: vec![ProxyBinding { proxy_id: 10, kind: "proxy_type".into(), binding_id: 1, name: "Main".into() }] }];
    let gateway = GatewayConfig { name: "sense".into(), properties: settings };
    let ctx = Ctx::gateway(1, tx, gateway, devices, HashMap::new());
    let driver: Arc<dyn Driver> = Arc::new(sense::Sense::new(ctx.clone()));
    driver.clone().start().await?;
    tokio::spawn(async move { while let Some(line) = rx.recv().await { println!("{line}"); } });
    // driver.command(target, "SOME_COMMAND", &params).await?;
    tokio::signal::ctrl_c().await?;
    driver.stop().await;
    Ok(())
}
```

See the [rust-driver-sdk README](https://github.com/alexraddas/rust-driver-sdk#readme) for the message format and the `Ctx` API.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
