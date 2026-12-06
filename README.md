<div align="center">

# ha-onecta

**Daikin Onecta → Home Assistant, over MQTT discovery.**

A small Rust service that talks to the Daikin Onecta cloud with the official
app's own client credentials and exposes every Daikin device in Home Assistant:
full read **and** control, real-time updates, energy history. No custom HA
integration required.

![Rust](https://img.shields.io/badge/Rust-2021-orange?logo=rust)
![Home Assistant](https://img.shields.io/badge/Home%20Assistant-MQTT%20discovery-41BDF5?logo=homeassistant&logoColor=white)
![Container](https://img.shields.io/badge/Podman%20%7C%20Docker-ready-892CA0?logo=podman&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

</div>

> [!WARNING]
> For personal use with your own Daikin account and devices. The service uses
> the credentials embedded in the Onecta app, which is a grey area with respect
> to Daikin's terms. The sanctioned alternative is the official developer API at
> `developer.cloud.daikineurope.com`.

## Contents

- [Features](#features)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Entity mapping](#entity-mapping)
- [Energy history](#energy-history)
- [Connection health](#connection-health)
- [Autostart (Quadlet)](#autostart-systemd--quadlet)
- [Development](#development)
- [Known limitations](#known-limitations)

## Features

- 🔐 **Unattended login.** Email and password from the environment. A headless
  Chromium completes Daikin's hosted login once; the refresh token is reused
  after that.
- 🎛️ **Everything the app can do.** Every data point is mapped generically, so
  there are no hard-coded device types.
- ⚡ **Real time.** State changes arrive over the Onecta WebSocket. Commands
  confirm instantly in HA.
- 📈 **Energy meters.** Lifetime consumption and supplied-heat meters per
  device. The app's *Insights* history, back up to 24 months, goes into their
  long-term statistics, and the Energy dashboard shows the app's totals.
- 🩺 **Visible failures.** A broken login shows up as a problem sensor in HA.
  An MQTT Last-Will marks entities unavailable when the service stops.

## How it works

```mermaid
flowchart LR
    subgraph daikin["☁️ Daikin cloud"]
        idp["IdP<br/><small>OIDC + Gigya/CDC</small>"]
        rest["REST API<br/><small>api.onecta…/v1</small>"]
        wsapi["WebSocket<br/><small>wsapi.onecta…</small>"]
    end

    subgraph bridge["📦 ha-onecta container"]
        direction TB
        auth["auth<br/><small>PKCE · refresh token</small>"]
        browser["browser/login.js<br/><small>headless Chromium</small>"]
        core["bridge<br/><small>model → entities</small>"]
        stats["ha_stats<br/><small>energy history</small>"]
        store[("/data<br/><small>tokens · history</small>")]
    end

    subgraph home["🏠 Home Assistant"]
        mqtt["MQTT broker"]
        ha["HA core<br/><small>recorder</small>"]
    end

    browser -- "first login" --> idp
    auth -- "token refresh" --> idp
    auth <--> store
    core -- "poll · PATCH" --> rest
    wsapi -- "push" --> core
    core -- "discovery · state" --> mqtt
    mqtt -- "commands" --> core
    mqtt <--> ha
    core -. "energy data" .-> stats
    stats <-- "read · import_statistics" --> ha

    classDef cloud fill:#e8f1fb,stroke:#3b82f6,color:#1e3a8a
    classDef svc fill:#fff4e6,stroke:#f59e0b,color:#78350f
    classDef hass fill:#e6f7f2,stroke:#10b981,color:#064e3b
    class idp,rest,wsapi cloud
    class auth,browser,core,stats,store svc
    class mqtt,ha hass
```

### 1 · Authentication

OAuth2 Authorization Code + PKCE against `idp.onecta.daikineurope.com`, with
`client_secret_basic`. The `offline_access` scope yields a refresh token. That
token is stored in `/data/tokens.json` (mode `0600`) and reused across restarts.

The hosted Daikin/Gigya login runs client-side JavaScript, so the first login
uses a real Chromium:

```mermaid
sequenceDiagram
    autonumber
    participant R as ha-onecta (Rust)
    participant N as login.js (Chromium)
    participant I as Daikin IdP / Gigya
    participant T as /data/tokens.json

    R->>T: load stored tokens
    alt refresh token present
        R->>I: POST /token (refresh_token)
        I-->>R: access + refresh token
    else no or rejected token
        R->>N: spawn with authorize endpoint + credentials
        N->>I: /authorize (PKCE S256)
        I-->>N: hosted login form
        N->>I: email + password
        opt first login only
            N->>I: accept Terms of Use / Privacy Notice<br/>(never marketing opt-ins)
        end
        I-->>N: 302 → daikinunified://cdc/?code=…
        N-->>R: {"code", "verifier"} on stdout
        R->>I: POST /token (authorization_code)
        I-->>R: access + refresh token
    end
    R->>T: save atomically
```

If Daikin's risk engine shows an image CAPTCHA, `CAPTCHA_OCR=1` solves it with
on-device OCR. No third-party service is involved. Google reCAPTCHA cannot be
solved by an own solver; in that rare case, bootstrap once interactively (see
[First login](#first-login)).

### 2 · State and commands

```mermaid
sequenceDiagram
    participant HA as Home Assistant
    participant M as MQTT broker
    participant B as ha-onecta
    participant D as Onecta API

    Note over B,D: startup, reconnect, every POLL_INTERVAL_SECONDS
    B->>D: GET /gateway-devices
    D-->>B: device tree
    B->>M: discovery configs + states (retained)
    M-->>HA: entities appear

    Note over HA,D: user changes a setting
    HA->>M: …/set "heating"
    M->>B: command
    B->>D: PATCH …/characteristics/{name}
    B->>M: echo new state (no snap-back)
    D--)B: WebSocket push (authoritative value)
    B->>M: state
```

- **REST** `GET /v1/gateway-devices` reads the full device tree.
  `PATCH …/management-points/{id}/characteristics/{name}` writes.
- **WebSocket** `wss://wsapi.onecta.daikineurope.com` (Bearer auth) pushes one
  message per characteristic change. Each one updates its entity at once. The
  REST poll is only a safety-net reconcile.

<details>
<summary><b>Values recovered from the APK</b> (v3.50.1, Android production)</summary>

| Field | Value |
|---|---|
| client_id | `t9HeC5m7XjkjRXGKNdX7idCa` |
| client_secret | **not shipped** — see below |
| issuer | `https://idp.onecta.daikineurope.com/v1/oidc` |
| api base | `https://api.onecta.daikineurope.com/v1` |
| websocket | `wss://wsapi.onecta.daikineurope.com` |
| redirect_uri | `daikinunified://cdc/` (the trailing slash is required) |
| scopes | `openid email profile offline_access onecta:onecta.application` |

The endpoints and `client_id` are compiled in as defaults; env vars override
them if Daikin rotates them. The **`client_secret` is not in this repository**:
it is obfuscated in a dex class of the app. Extract it from your own copy of
the Onecta app into your (gitignored) `docker-compose.yml`:

```bash
tools/extract_secrets.sh <onecta.apk|.xapk> docker-compose.yml
```

The script needs `jadx`, `python3` and `unzip`, and sets `DAIKIN_CLIENT_SECRET`.
You supply the APK (e.g. from your device or an APK mirror); none is downloaded.

</details>

## Quick start

```bash
cp docker-compose.example.yml docker-compose.yml   # gitignored: holds your credentials
tools/extract_secrets.sh <onecta.apk|.xapk> docker-compose.yml   # sets DAIKIN_CLIENT_SECRET
$EDITOR docker-compose.yml                          # DAIKIN_EMAIL/PASSWORD, MQTT_*, TZ
podman compose up -d                                # or: docker compose up -d
podman logs -f ha-onecta
```

Entities appear in Home Assistant under devices named after your units, plus an
**Onecta Bridge** device for health.

A prebuilt multi-arch image (amd64 + arm64) is published to
`ghcr.io/ftagsold/ha_onecta:latest`. To use it instead of building locally,
replace the `build:` block in `docker-compose.yml` with
`image: ghcr.io/ftagsold/ha_onecta:latest`.

> [!IMPORTANT]
> In a compose file, write a literal `$` in any value as `$$`. Otherwise compose
> treats it as a variable and silently strips it.

### First login

- **`AUTH_MODE=headless`** (default): the service signs in automatically with
  `DAIKIN_EMAIL` / `DAIKIN_PASSWORD`, accepts the one-time consent, and stores
  the refresh token. No interaction needed.
- **Fallback.** If the hosted login changes or shows Google reCAPTCHA,
  bootstrap once interactively:

  ```bash
  podman run --rm -it -e AUTH_MODE=interactive \
    -e DAIKIN_EMAIL=... -e DAIKIN_PASSWORD=... \
    -e MQTT_HOST=... -v onecta-data:/data ha-onecta
  ```

  1. The service prints an authorize URL. Open it and sign in.
  2. The browser is sent to `daikinunified://cdc?...`, which does not open.
  3. Copy that URL from the address bar and paste it back.

  The refresh token is saved to the `onecta-data` volume. A running daemon on
  the same volume picks it up on its next retry. Switch back to `headless`
  afterwards.

## Configuration

All configuration comes from environment variables.

| Variable | Default | Notes |
|---|---|---|
| **Daikin account** | | |
| `DAIKIN_EMAIL` / `DAIKIN_PASSWORD` | — | **required** |
| `AUTH_MODE` | `headless` | `headless` or `interactive` |
| **MQTT** | | |
| `MQTT_HOST` | — | **required** |
| `MQTT_PORT` | `1883` | |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | — | optional |
| `MQTT_CLIENT_ID` | `ha-onecta` | |
| `MQTT_DISCOVERY_PREFIX` | `homeassistant` | must match HA |
| `MQTT_BASE_TOPIC` | `daikin_onecta` | topic namespace |
| **Energy history** (optional) | | |
| `HA_URL` | — | e.g. `http://homeassistant.local:8123` |
| `HA_TOKEN` | — | HA long-lived access token of an **admin** user; enables the import |
| `TZ` | — | log/container timezone only; statistics use HA's own timezone |
| **Behaviour** | | |
| `POLL_INTERVAL_SECONDS` | `300` | reconcile poll; minimum 30 |
| `TOKEN_STORE_PATH` | `/data/tokens.json` | refresh-token store |
| `RUST_LOG` | `info` | `debug` also shows browser-engine logs |
| **Login engine** | | |
| `CAPTCHA_OCR` | unset | `1` enables OCR for a Gigya image CAPTCHA |
| `HEADLESS` | `1` | `0` shows the browser (debugging, needs a display) |
| `NODE_BIN` / `BROWSER_LOGIN_SCRIPT` | `node` / `/app/browser/login.js` | |
| `PW_CHROME` | Playwright's | custom Chromium executable |
| **Advanced** (compiled-in defaults) | | |
| `DAIKIN_CLIENT_SECRET` | — | **required**; set by `tools/extract_secrets.sh` |
| `DAIKIN_CLIENT_ID` | embedded | override only if Daikin rotates it |
| `DAIKIN_ISSUER` / `DAIKIN_API_BASE` / `DAIKIN_WS_BASE` | embedded | |
| `DAIKIN_REDIRECT_URI` / `DAIKIN_SCOPE` | embedded | |
| `DAIKIN_OIDC_DISCOVERY` | unset | `1` uses `.well-known` instead of static endpoints |

## Entity mapping

The Onecta model is a tree: device → management points (`climateControl`,
`domesticHotWaterTank`, …) → characteristics → nested data points. Every leaf
becomes one entity:

| Data point | HA entity |
|---|---|
| settable boolean, or `on`/`off` enum | `switch` |
| settable enum (modes, fan, …) | `select` |
| settable number (setpoints, …) | `number` (min / max / step) |
| read-only number or string | `sensor` |
| read-only boolean | `binary_sensor` |
| `consumptionData` / `outputData` | lifetime energy meters (see below) |

Entities get the app's names where known: *Power*, *Operation mode*, *Target
temperature (heating)*, *Fan speed*, *Swing vertical*, *Room / Outdoor
temperature*, and more. Other data points get a humanized name.

Nested setpoints keep their JSON-pointer path, so writes use the exact PATCH the
app sends, e.g. `temperatureControl` +
`/operationModes/heating/setpoints/roomTemperature`.

<details>
<summary><b>MQTT topic layout</b></summary>

```text
daikin_onecta/
├── bridge/
│   ├── availability                  online | offline   (LWT, retained)
│   ├── problem/state                 ok | problem
│   ├── last_error/state              error text, empty when healthy
│   └── last_sync/state               RFC3339 timestamp
└── <device-id>/
    ├── <embedded-id>/<data-point-key>/state   current value   (retained)
    ├── <embedded-id>/<data-point-key>/set     command         (subscribed: +/+/+/set)
    └── meter/<meter>/state                    lifetime kWh    (retained)

homeassistant/<component>/<node>/<object>/config   discovery (retained)
```

</details>

## Energy history

With `HA_URL` and `HA_TOKEN` set, every device gets **lifetime energy meters**
built from the app's *Insights* data:

| Meter | Source |
|---|---|
| Consumption heating / cooling / … | indoor unit, electrical, per mode |
| Consumption total | sum of the consumption meters |
| Supplied heating / cooling / … | outdoor unit, thermal (heat output), per mode |

Each meter is a `total_increasing` sensor whose value only ever grows, so its
history is one continuously rising line. The full cloud history (back to 24
months) is written into each meter's own long-term statistics. The Energy
dashboard and statistics cards then show the app's totals:

| HA view | App view | Source |
|---|---|---|
| Day (hourly bars) | Day (2h bars) | `d`: each 2h slot split over its two hours |
| Week / Month (daily bars) | Week (daily bars) | `w`: day totals |
| Year (monthly bars) | Year (monthly bars) | `m`: month totals |

The outdoor unit's electrical consumption is ignored. On a multi-split system
it is the shared outdoor unit, reported almost identically by every device.
The indoor unit's consumption is what the app shows per device.

```mermaid
flowchart LR
    insights["Onecta Insights<br/><small>d: 2h · yesterday + today<br/>w: day · last + this week<br/>m: month · last + this year</small>"]
    plan["stats_plan<br/><small>merge levels into hours<br/>diff against HA</small>"]
    ha["HA recorder<br/><small>meter statistics<br/>state = sum = running total</small>"]
    insights --> plan
    ha -- "rows already stored" --> plan
    plan -- "changed rows only" --> ha

    classDef cloud fill:#e8f1fb,stroke:#3b82f6,color:#1e3a8a
    classDef svc fill:#fff4e6,stroke:#f59e0b,color:#78350f
    classDef hass fill:#e6f7f2,stroke:#10b981,color:#064e3b
    class insights cloud
    class plan svc
    class ha hass
```

- **Value.** A meter's value is the history HA holds plus everything the cloud
  has reported since. History older than the cloud's 24 months is kept.
- **Startup.** The service reads what HA already holds and writes only rows
  that differ. History lands once HA has recorded the meters, usually within
  5–10 minutes. A restart writes nothing new.
- **Real time.** HA records the current hour live. The cloud updates energy
  data only every 1–2 hours, and each poll picks it up. Once an hour is
  complete, the service replaces HA's live timing with the cloud's real 2h
  values.
- **Shared with HA's recorder.** The service only writes hours HA has
  finished compiling. It keeps HA's running total equal to the meter value
  with `adjust_sum_statistics`.
- **HA is the only store.** Nothing is kept on the `/data` volume. Deleting
  the container or the volume never duplicates or loses history.
- **No finer data, even spread.** Older days are spread evenly over their
  hours, and older months over their days. Totals stay exact.
- **Timezone.** Day and month boundaries come from HA's configured timezone.
- **Cleanup.** On the first start, the former today / week / year sensors are
  removed together with their statistics. `ha_onecta:*` statistics from older
  versions are removed too.

## Connection health

The **Onecta Bridge** device exposes:

| Entity | Type | Meaning |
|---|---|---|
| *Connection* | `binary_sensor` (`problem`) | on when login, polling or publishing fails |
| *Last error* | `sensor` | failure reason; empty when healthy |
| *Last sync* | `sensor` (`timestamp`) | last successful poll |

An MQTT **Last-Will** marks every entity `unavailable` if the service dies. On
`SIGTERM` (e.g. `podman stop`), the service publishes `offline` itself. Use
*Connection* to drive an HA alert automation.

## Autostart (systemd / Quadlet)

```bash
podman build -t ha-onecta .
mkdir -p ~/.config/ha-onecta ~/.config/containers/systemd
$EDITOR ~/.config/ha-onecta/ha-onecta.env && chmod 600 ~/.config/ha-onecta/ha-onecta.env
cp systemd/ha-onecta.container ~/.config/containers/systemd/
systemctl --user daemon-reload
systemctl --user start ha-onecta
```

## Reconnects

Every dependency can be down when the bridge starts, or disappear later. The
bridge waits and reconnects on its own; no restart is needed.

| Dependency | Behaviour |
|---|---|
| MQTT broker | reconnect with backoff 1 s → 30 s; on connect: republish discovery, state, resync |
| Home Assistant restart | HA's birth message (`homeassistant/status` = `online`) triggers a full republish |
| Home Assistant API (energy statistics) | 20 s connect / 120 s call timeouts; failed runs keep their data and retry with backoff 5 s → 5 min |
| Onecta REST | up to 3 tries for network errors, 5xx and 401 (token refreshed first) |
| Onecta WebSocket | ping every 30 s, reconnect after 90 s without traffic; backoff 5 s → 5 min |
| Daikin login | refresh token retried on network errors; a full login only when the IdP rejects it, then at most every 5 min → 1 h; browser login capped at 5 min |

If an internal task ever dies, the process exits non-zero and the container
restart policy (`restart: unless-stopped` / `Restart=always`) starts it again.

## Development

```bash
cargo test      # model flattening, energy planning, entity mapping, PKCE, anchoring
cargo clippy --all-targets
cargo build --release
```

| Path | Purpose |
|---|---|
| `src/main.rs` | task wiring, auth retry loop, task supervision, shutdown |
| `src/retry.rs` | backoff and timeout helpers |
| `src/config.rs` | env configuration, embedded app client |
| `src/auth.rs` | OIDC + PKCE, token refresh and persistence |
| `src/browser.rs` | runs the headless login engine |
| `src/api.rs` | Onecta REST client |
| `src/ws.rs` | Onecta WebSocket push |
| `src/model.rs` | device tree → data points + energy series |
| `src/ha.rs` | MQTT discovery, state, commands, naming |
| `src/ha_stats.rs` | energy history → HA long-term statistics (HA I/O) |
| `src/stats_plan.rs` | merges the d/w/m levels into hourly rows; diff against HA |
| `src/meters.rs` | per-device meter definitions |
| `browser/login.js` | Playwright login engine |
| `tools/extract_secrets.sh` | extract the app's client_secret from an APK |

## Known limitations

- **Hosted-login dependency.** Login works unattended (verified with 8 devices
  and about 570 entities). If Daikin restyles the login or serves Google
  reCAPTCHA, one interactive bootstrap may be needed.
- **Image size.** The runtime image is the Playwright base (about 2 GB), because
  it ships Node and Chromium.
- **No climate entity yet.** Entities are generic: switch, select, number,
  sensor and binary_sensor give full read and control. A native HA `climate`
  entity per management point is planned.
