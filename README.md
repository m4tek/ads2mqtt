# ads2mqtt (`pyads_proxy`)

Lightweight Python bridge between **Beckhoff TwinCAT PLCs (ADS)** and **MQTT**, designed for Home Assistant and multi-PLC setups (such as CX8090 controllers running on a Raspberry Pi).

## Features

- **Automatic ADS type & size resolution:** Queries symbol metadata via `adsGetSymbolInfo` and `pyads.constants.ads_type_to_ctype`, supporting `BOOL`, integers, floats, and variable-length `STRING(N)` without needing manual `length` fields in TOML configs.
- **Typed MQTT → ADS writes:** Converts incoming MQTT payloads to the target PLC symbol type before writing.
- **Home Assistant light pulsing (`setLight/`):** Translates `ON`/`OFF` commands into non-blocking 500 ms pulses on `<FB>.bOn` / `<FB>.bOff` (compatible with TwinCAT `FB_Light` and OSCAT `SWITCH_I` wrappers).
- **Automatic Home Assistant state sync:** Listens to `homeassistant/status` (`online`) and republishes all configured `[from_ads]` symbols.
- **Online Change auto-recovery:** Monitors `ADSIGRP_SYM_VERSION` in the 10-second heartbeat loop alongside `ADSSTATE_RUN`, exiting cleanly so `systemd` restarts the service with fresh ADS handles and symbol offsets after a TwinCAT Online Change.
- **Runtime debug toggle:** Send `SIGUSR1` to toggle `DEBUG` logging on the fly (automatically reverts to `WARNING` after 10 minutes).
- **Multi-PLC ready:** Run one `systemd` template instance (`pyads_proxy@<name>.service`) per PLC.

## Prerequisites

- Python 3.11+ (uses `tomllib` via `config-library`)
- TwinCAT ADS route configured between the host running `pyads_proxy` and each target PLC
- An MQTT broker reachable from the proxy host

## Installation

```bash
sudo mkdir -p /opt/adstools
sudo cp pyads_proxy.py requirements.txt example.toml /opt/adstools/
cd /opt/adstools

python3 -m venv venv
./venv/bin/pip install -r requirements.txt
```

Create a config per PLC (local `*.toml` files are ignored by `.gitignore`):

```bash
cp example.toml upper.toml
nano upper.toml
```

## Configuration (`example.toml`)

```toml
[main]
plc_host = "192.168.100.100"
plc_port = 801            # optional; defaults to TwinCAT 2 runtime #1 (801)
mqtt_host = "172.17.0.1"
plc_timeout = 5000        # in milliseconds
cycle_time = 500          # default ADS notification cycle time (ms)
max_delay = 500           # default ADS notification max delay (ms)

[from_ads]
# Data types and byte sizes (including STRING(N)) are auto-resolved from the PLC
"MAIN.dInputBool"      = { trans_mode = "ADSTRANS_SERVERONCHA" }
"MAIN.nVarInteger"     = { trans_mode = "ADSTRANS_SERVERCYCLE", cycle_time = 5000 }
"MAIN.Blind1.sHaState" = { trans_mode = "ADSTRANS_SERVERONCHA", cycle_time = 250, max_delay = 250 }
```

## Running with `systemd`

Install the template service and enable one instance per `.toml` file:

```bash
sudo cp pyads_proxy@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pyads_proxy@upper
```

View logs:

```bash
journalctl -u pyads_proxy@upper -f
```

## MQTT Topics

| Direction | Topic | Payload / Behavior |
|---|---|---|
| PLC → MQTT | `plc/<plc_host>/<symbol>` | Published on ADS notification or HA refresh |
| MQTT → PLC | `plc/<plc_host>/set/<symbol>` | Parsed according to PLC symbol type (`BOOL`, numeric, `STRING`) |
| MQTT → PLC | `plc/<plc_host>/setLight/<fb>` | `ON`/`TRUE`/`1` pulses `<fb>.bOn`; `OFF`/`FALSE`/`0` pulses `<fb>.bOff` (500 ms) |
| HA → Proxy | `homeassistant/status` | `online` triggers a full refresh of all `[from_ads]` symbols |

## Home Assistant Tip: Refresh After MQTT YAML Reload

Home Assistant publishes `homeassistant/status = online` on startup, but not when reloading manually configured MQTT YAML entities. To refresh all PLC states automatically after a YAML reload (without using MQTT `retain`), add this automation:

```yaml
alias: "PLC: Refresh ADS states after MQTT reload"
triggers:
  - trigger: event
    event_type: event_mqtt_reloaded
actions:
  - delay: "00:00:02"
  - action: mqtt.publish
    data:
      topic: homeassistant/status
      payload: online
mode: single
```

## Runtime Debug Logging

Toggle `DEBUG` logs without restarting the service:

```bash
sudo systemctl kill -s SIGUSR1 pyads_proxy@upper
```

Send `SIGUSR1` again to return to `WARNING` immediately, or let it auto-reset after 10 minutes.

## License

See [LICENSE](LICENSE).
