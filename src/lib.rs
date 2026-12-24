//! Sense home energy monitor through the Sense cloud (there is no local API).
//!
//! Sign-in: `POST authenticate` (form: email, password) answers an access
//! token, a refresh token, the user and the monitor. An account with two-step
//! sign-in answers 401 with an `mfa_token` instead: that, the code from the
//! authenticator app and the time go to `authenticate/mfa`. A 401 later is
//! answered by `renew` (the refresh token rotates); if that fails too, sign in
//! again. The password goes to Sense only, over TLS checked against the public
//! roots; the tokens stay in memory.
//!
//! Readings: `GET app/{monitor}/realtime_update` (what the home uses now, solar,
//! volts, hertz, the devices Sense sees running) once a minute, as Sense asks
//! of clients that don't need the live stream; the day's and the month's
//! totals (`app/monitors/{monitor}/history/usage`, and `/solar` when the
//! monitor has solar) every 10 minutes; the device names every hour.
//!
//! Reference: github.com/scottbonline/sense (sense_energy), as of 2026-12.
use anyhow::{anyhow, bail};
use async_trait::async_trait;
use hc_driver_sdk::Driver;
use hc_driver_sdk::ctx::Ctx;
use hc_driver_sdk::http;
use hc_driver_sdk::protocol::{Json, Status};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const API: &str = "https://api.sense.com/apiservice/api/v1/";
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
/// The most devices shown as running now.
const TOP_DEVICES: usize = 12;

#[derive(Clone, Copy)]
struct Pace {
    now: Duration,
    totals: Duration,
    names: Duration,
    /// First wait after a failure; doubles up to `retry_max`.
    retry: Duration,
    retry_max: Duration,
}

const PACE: Pace = Pace {
    now: Duration::from_secs(60),
    totals: Duration::from_secs(10 * 60),
    names: Duration::from_secs(60 * 60),
    retry: Duration::from_secs(30),
    retry_max: Duration::from_secs(10 * 60),
};

/// Tests only: a fake Sense on this machine (HC_SENSE_TEST_URL), honoured
/// only when it is loopback.
fn test_url() -> Option<String> {
    let u = std::env::var("HC_SENSE_TEST_URL").ok()?;
    let rest = u.strip_prefix("http://")?;
    let host = rest.split([':', '/']).next().unwrap_or("");
    matches!(host, "127.0.0.1" | "localhost").then(|| {
        if u.ends_with('/') {
            u.clone()
        } else {
            format!("{u}/")
        }
    })
}

/// application/x-www-form-urlencoded.
fn form(fields: &[(&str, &str)]) -> String {
    let enc = |s: &str| -> String {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                b' ' => "+".into(),
                _ => format!("%{b:02X}"),
            })
            .collect()
    };
    fields
        .iter()
        .map(|(k, v)| format!("{}={}", enc(k), enc(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// `YYYY-MM-DDTHH:MM:SS` in UTC.
fn utc(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    )
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn f(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
    .filter(|x| x.is_finite())
}

fn watts(x: f64) -> Value {
    json!(x.round() as i64)
}

fn kwh(x: Option<f64>) -> Value {
    x.map_or(Value::Null, |k| json!((k * 100.0).round() / 100.0))
}

fn reason(b: &Value) -> String {
    ["error_reason", "message", "status"]
        .iter()
        .find_map(|k| b.get(*k).and_then(Value::as_str).filter(|s| !s.is_empty()))
        .map(|s| format!(" ({s})"))
        .unwrap_or_default()
}

/// What `realtime_update` says, as the proxy's state (without the totals).
fn now_state(p: &Value, solar: bool, names: &HashMap<String, String>) -> Json {
    let used = f(p.get("w")).unwrap_or(0.0);
    let made = if solar { f(p.get("solar_w")) } else { None };
    let mut devices: Vec<(String, f64)> = p
        .get("devices")
        .and_then(Value::as_array)
        .map(|ds| {
            ds.iter()
                .filter_map(|d| {
                    let w = f(d.get("w"))?;
                    if w < 1.0 {
                        return None;
                    }
                    let id = match d.get("id")? {
                        Value::String(s) => s.clone(),
                        v => v.to_string(),
                    };
                    let name = d
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| names.get(&id).cloned())
                        .unwrap_or_else(|| match id.as_str() {
                            "always_on" => "Always On".into(),
                            "unknown" => "Other".into(),
                            _ => "A device".into(),
                        });
                    Some((name, w))
                })
                .collect()
        })
        .unwrap_or_default();
    devices.sort_by(|a, b| b.1.total_cmp(&a.1));
    devices.truncate(TOP_DEVICES);
    let volts: Vec<Value> = p
        .get("voltage")
        .and_then(Value::as_array)
        .map(|v| {
            v.iter()
                .filter_map(|x| f(Some(x)))
                .map(|x| json!((x * 10.0).round() / 10.0))
                .collect()
        })
        .unwrap_or_default();
    let mut s = Json::new();
    s.insert("online".into(), json!(true));
    s.insert("watts".into(), watts(used));
    s.insert("solarWatts".into(), made.map_or(Value::Null, watts));
    s.insert(
        "gridWatts".into(),
        made.map_or(Value::Null, |m| watts(used - m)),
    );
    s.insert("voltage".into(), Value::Array(volts));
    // The watts on each main leg (the monitor's first two sensors; solar ones follow).
    let legs: Vec<Value> = p
        .get("channels")
        .and_then(Value::as_array)
        .filter(|c| c.len() >= 2)
        .map(|c| {
            c[..2]
                .iter()
                .filter_map(|x| f(Some(x)))
                .map(watts)
                .collect()
        })
        .unwrap_or_default();
    s.insert(
        "legWatts".into(),
        if legs.len() == 2 {
            Value::Array(legs)
        } else {
            Value::Null
        },
    );
    s.insert(
        "hz".into(),
        f(p.get("hz")).map_or(Value::Null, |h| json!((h * 10.0).round() / 10.0)),
    );
    s.insert(
        "devices".into(),
        devices
            .into_iter()
            .map(|(name, w)| json!({ "name": name, "watts": w.round() as i64 }))
            .collect(),
    );
    s
}

/// A period's totals from `history/usage` (and `history/usage/solar`).
fn totals(usage: &Value, solar: Option<&Value>) -> Value {
    let used = f(usage.pointer("/consumption/usage_total_kwh"));
    let t = solar.and_then(|s| s.get("total"));
    json!({
        "used": kwh(used),
        "solar": kwh(t.and_then(|t| f(t.get("production_kwh")))),
        "fromGrid": kwh(t.and_then(|t| f(t.get("from_grid_kwh")))),
        "toGrid": kwh(t.and_then(|t| f(t.get("to_grid_kwh")))),
    })
}

/// The id → name of the monitor's devices, as the Sense app lists them.
fn device_names(overview: &Value) -> HashMap<String, String> {
    overview
        .get("devices")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|d| {
            let id = match d.get("id")? {
                Value::String(s) => s.clone(),
                v => v.to_string(),
            };
            let name = d.get("name")?.as_str()?.to_string();
            Some((id, name))
        })
        .collect()
}

/// Why signing in can't go on without the user.
#[derive(Debug)]
enum Refused {
    /// The email or password is wrong, or the code didn't work.
    Credentials(String),
    /// Two-step sign-in, and no code in the settings.
    NeedsCode,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, w: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Credentials(m) => w.write_str(m),
            Refused::NeedsCode => w.write_str(
                "Sense asks for a code from your authenticator app: enter it in the settings and save",
            ),
        }
    }
}
impl std::error::Error for Refused {}

#[derive(Default)]
struct Session {
    access: String,
    refresh: String,
    user: String,
    monitor: String,
}

struct Cloud {
    base: String,
    email: String,
    password: String,
    code: String,
    /// Sense wants a stable id per client (x-sense-device-id).
    client_id: String,
    session: Option<Session>,
    /// A code is good once.
    code_used: bool,
}

impl Cloud {
    fn headers(&self, auth: bool) -> Vec<(&'static str, String)> {
        let mut h = vec![
            ("x-sense-device-id", self.client_id.clone()),
            ("Accept", "application/json".into()),
            ("User-Agent", "HomeControl".into()),
        ];
        if let (true, Some(s)) = (auth, &self.session) {
            h.push(("Authorization", format!("bearer {}", s.access)));
        }
        h
    }

    async fn post(&self, path: &str, body: &str) -> anyhow::Result<(u16, Value)> {
        let mut headers = self.headers(false);
        headers.push(("Content-Type", "application/x-www-form-urlencoded".into()));
        let h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let url = format!("{}{path}", self.base);
        let res = http::fetch(&url, "POST", &h, Some(body), HTTP_TIMEOUT)
            .await
            .map_err(|e| anyhow!("Sense isn't reachable: {e}"))?;
        Ok((
            res.status,
            serde_json::from_str(&res.body).unwrap_or(Value::Null),
        ))
    }

    fn signed_in(&mut self, b: &Value) -> anyhow::Result<()> {
        let s = |k: &str| -> String {
            match b.get(k) {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Number(n)) => n.to_string(),
                _ => String::new(),
            }
        };
        let monitor = match b.pointer("/monitors/0/id") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => self
                .session
                .as_ref()
                .map(|x| x.monitor.clone())
                .unwrap_or_default(),
        };
        if s("access_token").is_empty() {
            bail!("Sense signed in without a token");
        }
        if monitor.is_empty() {
            bail!(Refused::Credentials(
                "this Sense account has no monitor".into()
            ));
        }
        self.session = Some(Session {
            access: s("access_token"),
            refresh: s("refresh_token"),
            user: s("user_id"),
            monitor,
        });
        Ok(())
    }

    async fn login(&mut self) -> anyhow::Result<()> {
        self.session = None;
        let body = form(&[("email", &self.email), ("password", &self.password)]);
        let (status, b) = self.post("authenticate", &body).await?;
        if status == 200 {
            return self.signed_in(&b);
        }
        if let Some(mfa) = b.get("mfa_token").and_then(Value::as_str) {
            let code: String = self.code.chars().filter(char::is_ascii_digit).collect();
            if code.is_empty() || self.code_used {
                bail!(Refused::NeedsCode);
            }
            self.code_used = true;
            let body = form(&[
                ("totp", &code),
                ("mfa_token", mfa),
                ("client_time", &format!("{}Z", utc(now_secs()))),
            ]);
            let (status, b) = self.post("authenticate/mfa", &body).await?;
            if status == 200 {
                return self.signed_in(&b);
            }
            bail!(Refused::Credentials(format!(
                "Sense didn't take the code{}; enter a fresh one and save",
                reason(&b)
            )));
        }
        if matches!(status, 400 | 401 | 403) {
            bail!(Refused::Credentials(format!(
                "Sense refused the email or password{}",
                reason(&b)
            )));
        }
        bail!("Sense sign-in: HTTP {status}{}", reason(&b))
    }

    /// A fresh access token from the refresh token; false if Sense says no.
    async fn renew(&mut self) -> anyhow::Result<bool> {
        let Some(s) = &self.session else {
            return Ok(false);
        };
        if s.refresh.is_empty() {
            return Ok(false);
        }
        let body = form(&[("user_id", &s.user), ("refresh_token", &s.refresh)]);
        let (status, b) = self.post("renew", &body).await?;
        Ok(status == 200 && self.signed_in(&b).is_ok())
    }

    fn monitor(&self) -> String {
        self.session
            .as_ref()
            .map(|s| s.monitor.clone())
            .unwrap_or_default()
    }

    /// An authenticated GET (`{monitor}` in the path is filled in); signs in,
    /// renews or signs in again as needed.
    async fn get(&mut self, path: &str) -> anyhow::Result<Value> {
        let mut renewed = false;
        let mut relogged = false;
        loop {
            if self.session.is_none() {
                self.login().await?;
                relogged = true;
            }
            let url = format!(
                "{}{}",
                self.base,
                path.replace("{monitor}", &self.monitor())
            );
            let headers = self.headers(true);
            let h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let res = http::fetch(&url, "GET", &h, None, HTTP_TIMEOUT)
                .await
                .map_err(|e| anyhow!("Sense isn't reachable: {e}"))?;
            if res.status == 401 {
                if !renewed {
                    renewed = true;
                    if self.renew().await? {
                        continue;
                    }
                }
                if !relogged {
                    self.session = None;
                    continue;
                }
            }
            let b: Value = serde_json::from_str(&res.body).unwrap_or(Value::Null);
            if !(200..300).contains(&res.status) {
                let what = path
                    .split(['?', '/'])
                    .find(|p| !p.is_empty() && *p != "app");
                bail!(
                    "Sense {}: HTTP {}{}",
                    what.unwrap_or(path),
                    res.status,
                    reason(&b)
                );
            }
            return Ok(b);
        }
    }
}

struct Child {
    device_id: u32,
    proxy_id: u32,
}

pub struct Sense {
    ctx: Ctx,
    child: Option<Child>,
    base: String,
    pace: Pace,
    shown: Mutex<Option<Json>>,
}

impl Sense {
    pub fn new(ctx: Ctx) -> Self {
        let child = ctx.children().iter().find_map(|d| {
            let p = d.proxies.iter().find(|p| p.kind == "energy_monitor")?;
            Some(Child {
                device_id: d.device_id,
                proxy_id: p.proxy_id,
            })
        });
        Sense {
            ctx,
            child,
            base: test_url().unwrap_or_else(|| API.into()),
            pace: PACE,
            shown: Mutex::new(None),
        }
    }

    fn status(&self, s: Status, detail: Option<String>) {
        if let Some(c) = &self.child {
            self.ctx.set_status_of(Some(c.device_id), s, detail);
        }
    }

    /// Only what changed goes out.
    fn publish(&self, state: Json) {
        let Some(c) = &self.child else { return };
        let mut shown = self.shown.lock().unwrap();
        let first = shown.is_none();
        let mut all = shown.take().unwrap_or_default();
        let patch: Json = state
            .into_iter()
            .filter(|(k, v)| all.get(k) != Some(v))
            .collect();
        all.extend(patch.clone());
        *shown = Some(all);
        drop(shown);
        if !patch.is_empty() {
            self.ctx.update_proxy(c.proxy_id, patch);
        }
        if first {
            self.status(Status::Online, None);
        }
    }

    fn offline(&self, status: Status, why: &str) {
        let was = self.shown.lock().unwrap().take().is_some();
        if let Some(c) = &self.child {
            if was {
                self.ctx.warn(format!("Sense: {why}"));
                self.ctx.update_proxy(
                    c.proxy_id,
                    json!({ "online": false }).as_object().unwrap().clone(),
                );
            }
        }
        self.status(status, Some(why.into()));
    }

    async fn run(&self, mut cloud: Cloud) {
        let mut retry = self.pace.retry;
        loop {
            let why = self.session(&mut cloud).await;
            if why.downcast_ref::<Refused>().is_some() {
                // Only new settings help (saving them restarts the driver).
                self.offline(Status::Error, &why.to_string());
                return;
            }
            if self.shown.lock().unwrap().is_some() {
                retry = self.pace.retry;
            }
            self.offline(Status::Offline, &why.to_string());
            tokio::time::sleep(retry).await;
            retry = (retry * 2).min(self.pace.retry_max);
        }
    }

    /// Readings until something fails; answers why.
    async fn session(&self, cloud: &mut Cloud) -> anyhow::Error {
        let run = async {
            let overview = cloud.get("app/monitors/{monitor}/overview").await?;
            let solar = overview
                .pointer("/monitor_overview/monitor/solar_configured")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut names = HashMap::new();
            let mut names_at: Option<tokio::time::Instant> = None;
            let mut totals_at: Option<tokio::time::Instant> = None;
            loop {
                let due = |at: Option<tokio::time::Instant>, every: Duration| {
                    at.is_none_or(|t| t.elapsed() >= every)
                };
                if due(names_at, self.pace.names) {
                    // Only names: not worth failing for.
                    match cloud.get("app/monitors/{monitor}/devices/overview").await {
                        Ok(o) => names = device_names(&o),
                        Err(e) => self.ctx.debug(format!("Sense device names: {e}")),
                    }
                    names_at = Some(tokio::time::Instant::now());
                }
                let p = cloud.get("app/{monitor}/realtime_update").await?;
                if self.shown.lock().unwrap().is_none() {
                    // What this monitor reports (names only), to know what there is to show.
                    let keys: Vec<&str> = p
                        .as_object()
                        .map(|o| o.keys().map(String::as_str).collect())
                        .unwrap_or_default();
                    self.ctx
                        .info(format!("Sense realtime fields: {}", keys.join(", ")));
                }
                let mut state = now_state(&p, solar, &names);
                if due(totals_at, self.pace.totals) {
                    let start = utc(now_secs());
                    for (key, scale) in [("today", "DAY"), ("month", "MONTH")] {
                        let q = format!("?scale={scale}&start={start}");
                        let usage = cloud
                            .get(&format!("app/monitors/{{monitor}}/history/usage{q}"))
                            .await?;
                        let made = if solar {
                            Some(
                                cloud
                                    .get(&format!(
                                        "app/monitors/{{monitor}}/history/usage/solar{q}"
                                    ))
                                    .await?,
                            )
                        } else {
                            None
                        };
                        state.insert(key.into(), totals(&usage, made.as_ref()));
                    }
                    totals_at = Some(tokio::time::Instant::now());
                }
                self.publish(state);
                tokio::time::sleep(self.pace.now).await;
            }
        };
        match run.await {
            Ok(()) => anyhow!("stopped"),
            Err(e) => e,
        }
    }
}

fn client_id() -> String {
    let mut b = [0u8; 16];
    if ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b).is_err() {
        b = (now_secs() as u128).to_le_bytes();
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[async_trait]
impl Driver for Sense {
    async fn start(self: Arc<Self>) -> anyhow::Result<()> {
        if self.child.is_none() {
            return Ok(());
        }
        let (email, password) = (self.ctx.prop("Email"), self.ctx.prop("Password"));
        if email.trim().is_empty() || password.is_empty() {
            self.status(
                Status::Error,
                Some("enter the Sense account's email and password".into()),
            );
            return Ok(());
        }
        self.status(Status::Starting, None);
        let cloud = Cloud {
            base: self.base.clone(),
            email: email.trim().to_string(),
            password,
            code: self.ctx.prop("Code"),
            client_id: client_id(),
            session: None,
            code_used: false,
        };
        let me = self.clone();
        self.ctx.spawn(async move { me.run(cloud).await });
        Ok(())
    }

    async fn command(&self, _proxy: u32, command: &str, _p: &Json) -> anyhow::Result<()> {
        bail!("the energy monitor has no command {command}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hc_driver_sdk::protocol::{DeviceConfig, GatewayConfig, ProxyBinding};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    #[test]
    fn dates_and_forms() {
        assert_eq!(utc(0), "1970-01-01T00:00:00");
        assert_eq!(utc(1_797_271_387), "2026-12-14T18:03:07");
        assert_eq!(utc(951_782_400), "2000-02-29T00:00:00");
        assert_eq!(
            form(&[("email", "a+b@x.com"), ("password", "p w&=")]),
            "email=a%2Bb%40x.com&password=p+w%26%3D"
        );
    }

    #[test]
    fn what_the_home_uses_now() {
        let names: HashMap<String, String> = [("d1".to_string(), "Dryer".to_string())].into();
        let p = json!({
            "w": 3412.6, "solar_w": 4100.2, "hz": 59.98, "voltage": [121.43, 120.9], "channels": [2000.4, 1412.2, 2050, 2050.2],
            "devices": [
                { "id": "always_on", "w": 212.3 },
                { "id": "d1", "w": 2600 },
                { "id": "d2", "name": "Fridge", "w": "140" },
                { "id": "d3", "name": "Off", "w": 0 },
            ]
        });
        let s = Value::Object(now_state(&p, true, &names));
        assert_eq!(s["watts"], 3413);
        assert_eq!(s["solarWatts"], 4100);
        assert_eq!(s["gridWatts"], -688);
        assert_eq!(s["hz"], 60.0);
        assert_eq!(s["voltage"], json!([121.4, 120.9]));
        assert_eq!(s["legWatts"], json!([2000, 1412]));
        let no_legs = Value::Object(now_state(
            &json!({ "w": 5, "channels": [5] }),
            false,
            &names,
        ));
        assert_eq!(no_legs["legWatts"], Value::Null);
        assert_eq!(
            s["devices"],
            json!([{ "name": "Dryer", "watts": 2600 }, { "name": "Always On", "watts": 212 }, { "name": "Fridge", "watts": 140 }])
        );
        // Without solar, no solar or grid numbers (whatever solar_w says).
        let s = Value::Object(now_state(&p, false, &names));
        assert_eq!(s["solarWatts"], Value::Null);
        assert_eq!(s["gridWatts"], Value::Null);
    }

    #[test]
    fn a_periods_totals() {
        let usage = json!({ "start": "2026-12-14T08:00:00Z", "consumption": { "usage_total_kwh": 23.456 } });
        let solar = json!({ "total": { "production_kwh": 10.0, "from_grid_kwh": 18.1, "to_grid_kwh": 4.644, "net_kwh": -13.4 } });
        assert_eq!(
            totals(&usage, Some(&solar)),
            json!({ "used": 23.46, "solar": 10.0, "fromGrid": 18.1, "toGrid": 4.64 })
        );
        assert_eq!(
            totals(&usage, None),
            json!({ "used": 23.46, "solar": null, "fromGrid": null, "toGrid": null })
        );
    }

    /// A fake Sense: answers by path; records "METHOD path body" per request.
    struct Fake {
        url: String,
        seen: Arc<Mutex<Vec<String>>>,
    }

    type Answer = Box<dyn Fn(&str, &str, usize) -> (u16, Value) + Send + Sync>;

    async fn fake(answer: Answer) -> Fake {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", l.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let (log, answer) = (seen.clone(), Arc::new(answer));
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let (log, answer) = (log.clone(), answer.clone());
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    let (head, body) = loop {
                        let n = s.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let t = String::from_utf8_lossy(&raw).to_string();
                        if let Some((h, b)) = t.split_once("\r\n\r\n") {
                            let len = h
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if b.len() >= len {
                                break (h.to_string(), b.to_string());
                            }
                        }
                    };
                    let line = head.lines().next().unwrap_or("").to_string();
                    let mut it = line.split(' ');
                    let (method, path) = (it.next().unwrap_or(""), it.next().unwrap_or(""));
                    let auth = head
                        .lines()
                        .find_map(|l| l.strip_prefix("Authorization: "))
                        .unwrap_or("")
                        .to_string();
                    let n = {
                        let mut v = log.lock().unwrap();
                        v.push(format!("{method} {path} {body} [{auth}]"));
                        v.len()
                    };
                    let (status, b) = answer(path, &auth, n);
                    let b = b.to_string();
                    let reply = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    );
                    let _ = s.write_all(reply.as_bytes()).await;
                });
            }
        });
        Fake { url, seen }
    }

    fn signed_in(token: &str) -> Value {
        json!({ "authorized": true, "access_token": token, "refresh_token": format!("r-{token}"), "user_id": 77, "monitors": [{ "id": 9001 }] })
    }

    /// The happy path of a monitor with solar.
    fn sense_home(path: &str, auth: &str) -> (u16, Value) {
        let p = path.split('?').next().unwrap();
        match p {
            "/authenticate" => (200, signed_in("t1")),
            "/renew" => (200, signed_in("t2")),
            _ if auth.is_empty() => (401, json!({})),
            "/app/monitors/9001/overview" => (
                200,
                json!({ "monitor_overview": { "monitor": { "solar_configured": true, "time_zone": "America/Denver" } } }),
            ),
            "/app/monitors/9001/devices/overview" => {
                (200, json!({ "devices": [{ "id": "d1", "name": "Dryer" }] }))
            }
            "/app/9001/realtime_update" => (
                200,
                json!({ "w": 3000, "solar_w": 1000, "hz": 60, "voltage": [120, 121], "devices": [{ "id": "d1", "w": 2500 }] }),
            ),
            "/app/monitors/9001/history/usage" => (
                200,
                json!({ "consumption": { "usage_total_kwh": if path.contains("DAY") { 12.5 } else { 400.0 } } }),
            ),
            "/app/monitors/9001/history/usage/solar" => (
                200,
                json!({ "total": { "production_kwh": 5.0, "from_grid_kwh": 9.0, "to_grid_kwh": 1.5 } }),
            ),
            _ => (404, json!({ "status": "not found" })),
        }
    }

    fn driver(url: &str, props: &[(&str, &str)]) -> (Arc<Sense>, mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let child = DeviceConfig {
            device_id: 7,
            name: "Energy Monitor".into(),
            address: None,
            properties: Default::default(),
            proxies: vec![ProxyBinding {
                proxy_id: 8,
                kind: "energy_monitor".into(),
                binding_id: 5001,
                name: "Energy Monitor".into(),
            }],
        };
        let gw = GatewayConfig {
            name: "t".into(),
            properties: props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        let mut d = Sense::new(Ctx::gateway(1, tx, gw, vec![child], Default::default()));
        d.base = url.to_string();
        d.pace = Pace {
            now: Duration::from_millis(50),
            totals: Duration::from_secs(60),
            names: Duration::from_secs(60),
            retry: Duration::from_millis(50),
            retry_max: Duration::from_millis(100),
        };
        (Arc::new(d), rx)
    }

    /// The messages to HomeControl until one contains `want`.
    async fn until(rx: &mut mpsc::UnboundedReceiver<String>, want: &str) -> Vec<String> {
        let mut got = vec![];
        let r = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(m) = rx.recv().await {
                let hit = m.contains(want);
                got.push(m);
                if hit {
                    return;
                }
            }
        })
        .await;
        assert!(r.is_ok(), "never saw {want}: {got:?}");
        got
    }

    const ACCOUNT: &[(&str, &str)] = &[("Email", "me@example.com"), ("Password", "pw&1")];

    #[tokio::test]
    async fn signs_in_and_reports_the_home() {
        let f = fake(Box::new(|p, a, _| sense_home(p, a))).await;
        let (d, mut rx) = driver(&f.url, ACCOUNT);
        d.clone().start().await.unwrap();
        let got = until(&mut rx, "\"today\"").await.join("\n");
        assert!(got.contains("\"watts\":3000"), "{got}");
        assert!(got.contains("\"gridWatts\":2000"), "{got}");
        assert!(got.contains("\"name\":\"Dryer\""), "{got}");
        assert!(
            got.contains("\"today\":{\"used\":12.5,\"solar\":5.0,\"fromGrid\":9.0,\"toGrid\":1.5}"),
            "{got}"
        );
        assert!(got.contains("\"month\":{\"used\":400.0"), "{got}");
        assert!(got.contains("online"), "{got}");
        let seen = f.seen.lock().unwrap().clone();
        assert_eq!(
            seen[0],
            "POST /authenticate email=me%40example.com&password=pw%261 []"
        );
        assert!(
            seen.iter().skip(1).all(|s| s.ends_with("[bearer t1]")),
            "{seen:?}"
        );
        // Only what changed goes out again: the next readings are the same.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut again = vec![];
        while let Ok(m) = rx.try_recv() {
            again.push(m);
        }
        assert!(f.seen.lock().unwrap().len() > 8, "kept asking");
        assert!(again.iter().all(|m| !m.contains("watts")), "{again:?}");
    }

    #[tokio::test]
    async fn renews_an_expired_token() {
        // The first token stops working after the third request.
        let f = fake(Box::new(|p, a, n| {
            if a == "bearer t1" && n > 3 {
                return (401, json!({}));
            }
            sense_home(p, a)
        }))
        .await;
        let (d, mut rx) = driver(&f.url, ACCOUNT);
        d.clone().start().await.unwrap();
        until(&mut rx, "\"today\"").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let seen = f.seen.lock().unwrap().clone();
        let renew = seen
            .iter()
            .position(|s| s.starts_with("POST /renew"))
            .expect("renewed");
        assert_eq!(seen[renew], "POST /renew user_id=77&refresh_token=r-t1 []");
        assert!(
            seen[renew + 1..].iter().all(|s| s.ends_with("[bearer t2]")),
            "{seen:?}"
        );
        assert_eq!(
            seen.iter()
                .filter(|s| s.starts_with("POST /authenticate"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn a_wrong_password_is_tried_once() {
        let f = fake(Box::new(|_, _, _| {
            (
                401,
                json!({ "status": "error", "error_reason": "Incorrect password" }),
            )
        }))
        .await;
        let (d, mut rx) = driver(&f.url, ACCOUNT);
        d.clone().start().await.unwrap();
        let got = until(&mut rx, "refused").await.join("\n");
        assert!(
            got.contains("Sense refused the email or password (Incorrect password)"),
            "{got}"
        );
        assert!(got.contains("\"error\""), "{got}");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(f.seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn two_step_sign_in() {
        let mfa = |p: &str, a: &str, _| match p {
            "/authenticate" => (
                401,
                json!({ "status": "error", "mfa_token": "m-1", "error_reason": "MFA required" }),
            ),
            "/authenticate/mfa" => (200, signed_in("t1")),
            _ => sense_home(p, a),
        };
        // Without a code: says what to do, and asks Sense nothing more.
        let f = fake(Box::new(mfa)).await;
        let (d, mut rx) = driver(&f.url, ACCOUNT);
        d.clone().start().await.unwrap();
        until(&mut rx, "authenticator app").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(f.seen.lock().unwrap().len(), 1);

        // With one: it goes with the token and the time.
        let f = fake(Box::new(mfa)).await;
        let (d, mut rx) = driver(&f.url, &[ACCOUNT[0], ACCOUNT[1], ("Code", " 123 456 ")]);
        d.clone().start().await.unwrap();
        until(&mut rx, "\"watts\"").await;
        let seen = f.seen.lock().unwrap().clone();
        assert!(
            seen[1].starts_with("POST /authenticate/mfa totp=123456&mfa_token=m-1&client_time=20"),
            "{seen:?}"
        );
        assert!(seen[1].contains("Z []"), "{seen:?}");
    }

    #[tokio::test]
    async fn an_outage_is_retried() {
        let f = fake(Box::new(|p, a, n| {
            if p.contains("realtime") && (3..=5).contains(&n) {
                return (503, json!({}));
            }
            sense_home(p, a)
        }))
        .await;
        let (d, mut rx) = driver(&f.url, ACCOUNT);
        d.clone().start().await.unwrap();
        let got = until(&mut rx, "\"watts\"").await.join("\n");
        assert!(got.contains("HTTP 503"), "{got}");
        assert!(got.contains("offline"), "{got}");
    }
}
