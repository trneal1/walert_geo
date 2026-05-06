# walert_geo — How It Works

## Overview

**walert_geo** is an embedded IoT weather alert monitor running on an **ESP32-WROVER** microcontroller. It continuously polls the National Weather Service (NWS) API for active weather alerts across multiple configured geographic zones and presents that information across three interfaces simultaneously:

- A **320×240 TFT LCD** display
- A **5-page web dashboard** accessible from any browser on the local network
- An **8-LED NeoPixel strip** that signals alert severity visually

The entire project lives in a single 2,400-line Arduino sketch (`src/main.ino`).

---

## Hardware

| Component | Detail |
|-----------|--------|
| MCU | ESP32-WROVER-KIT (dual-core, 200 MHz) |
| External RAM | 4 MB PSRAM |
| Display | 320×240 SPI TFT (WROVER KIT LCD driver) |
| LEDs | 8-pixel WS2812B NeoPixel strip on GPIO13 |
| Network | WiFi 802.11 b/g/n (2.4 GHz) |
| Persistence | NVS flash (zone config) + EEPROM (reboot counters) |

---

## Boot Sequence

```
1. Serial (9600 baud) + TFT init
2. Validate PSRAM — allocate all large buffers (~2 MB total)
3. Load zones: try NVS saved config → fall back to compiled defaults
4. Read EEPROM reboot/restart counters
5. Connect to WiFi (up to 15 attempts, 2 s retry)
6. Sync NTP time (pool.ntp.org, Eastern timezone)
7. Register all HTTP handlers on port 80
8. Create FreeRTOS Task1 (core 1) — alert fetching
9. Create FreeRTOS Task2 (core 0) — LED animation
10. Main loop: handle ArduinoOTA
```

---

## FreeRTOS Task Architecture

The firmware runs two long-lived tasks on separate cores so network I/O and LED animation never block each other.

```
Core 1 — Task1 (Alert Fetch)          Core 0 — Task2 (LED Animation)
─────────────────────────────          ───────────────────────────────
Loop every 60 seconds:                 Loop every 100 ms:
  for each active zone:                  runner.execute()  ← TaskScheduler
    HTTPS GET /alerts/active             Poll UDP socket (port 4100)
    Parse GeoJSON (ArduinoJson)          Poll TCP socket (port 4100)
    Update html_page, desc              Apply per-LED animation step
    Send UDP to LED controller           Show NeoPixel strip
  Send SSE "reload" to browsers
```

The main loop on the default core only runs `ArduinoOTA.handle()`.

---

## Zone Management

A "zone" is a geographic area to monitor. Up to **15 zones** can be active simultaneously.

```cpp
struct Zone {
  char id[32];    // NWS zone code ("NCC183") or "lat,lon" synthetic key
  char code[8];   // Short display label ("NC W")
  bool active;    // Enabled/disabled toggle
  ZoneType type;  // ZT_SAME (NWS code) or ZT_LATLON (geographic point)
  char lat[12];   // Latitude  (lat/lon zones only)
  char lon[13];   // Longitude (lat/lon zones only)
};
```

**Two zone types:**
- **SAME zones** — query NWS by zone code: `?zone=NCC183`
- **Lat/Lon zones** — query NWS by geographic point: `?point=35.5,-80.8`

Zone config is saved to NVS flash and survives reboots. On boot, saved config is restored; if none exists, seven compiled-in default zones load automatically.

The `zones[]` array is protected by a `zoneLock` mutex. Task1 snapshots the array under the lock and then releases it immediately so the fetch loop doesn't hold the mutex during slow HTTPS calls.

---

## Alert Fetch Cycle (Task1)

Every 60 seconds, Task1 loops over every active zone:

```
1. Build NWS URL:
     SAME zone  → https://api.weather.gov/alerts/active?zone=<id>
     Lat/Lon    → https://api.weather.gov/alerts/active?point=<lat>,<lon>

2. Open HTTPS connection (WiFiClientSecure, insecure mode)

3. Read response body into per-zone content[] buffer (100 KB each)

4. Parse GeoJSON features array with ArduinoJson (1 MB JSON buffer in PSRAM)

5. For each alert feature:
     Extract: event type, severity, expiration, description
     Assign color:
       Tornado Warning  → white
       Warning          → red
       Watch            → yellow
       Statement/other  → blue
     Append HTML row to html_page
     Append plain text to desc
     Send UDP packet to LED controller (192.168.1.2:4100)

6. Record timing: fetch_start, download_end, parse_end (ms)

7. After all zones: send SSE "reload" event → browsers reload /display
```

---

## Memory Layout (PSRAM)

Because the JSON responses and HTML pages are large, all major buffers are allocated from the 4 MB external PSRAM rather than the 520 KB internal SRAM.

| Buffer | Size | Purpose |
|--------|------|---------|
| `content[15]` | 100 KB × 15 = 1.5 MB | Raw NWS JSON per zone |
| `desc` | 100 KB | Aggregated alert text (Detail page) |
| `html_page` | 150 KB | Live `/display` page (Task1 writes) |
| `scratch_page` | 150 KB | HTTP response builder (handlers write) |
| JSON parse buf | 1 MB | ArduinoJson working memory |

A custom ArduinoJson allocator redirects all JSON heap allocations to `ps_malloc()` so the internal heap stays free for the network stack and FreeRTOS.

---

## Web Dashboard

The HTTP server (ESPAsyncWebServer, port 80) serves a five-tab dark-themed UI.

### Pages

| Tab | URL | Content |
|-----|-----|---------|
| Display | `/display` | Active alert table, auto-reloads via SSE |
| Stats | `/stats` | Uptime, WiFi reconnects, HTTP errors, free memory, per-zone timing |
| Detail | `/desc` | Full alert text, grouped by zone |
| Areas | `/areas` | Zone fetch status; raw NWS JSON viewer |
| Config | `/config` | Add/remove/toggle zones, save/restore/clear NVS config |

### Key Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/events` | GET (SSE) | Server-Sent Events stream; Task1 pushes `reload` every 60 s |
| `/area?num=N` | GET | Raw NWS JSON for zone N |
| `/config/add` | POST | Add a SAME zone |
| `/config/addlatlon` | POST | Add a lat/lon zone |
| `/config/delete` | POST | Remove a zone |
| `/config/toggle` | POST | Enable/disable a zone |
| `/config/save` | POST | Persist zones to NVS |
| `/config/restore` | POST | Reload saved zones from NVS |
| `/config/clearsave` | POST | Erase saved zone config |
| `/flush` | GET | Reset runtime statistics counters |

### Auto-Reload Flow

```
Browser opens /display
  ↓ Establishes SSE connection to /events
Task1 finishes 60-second fetch cycle
  ↓ Sends "reload" SSE event
Browser receives event
  ↓ Closes SSE, does a hard GET /display, reopens SSE
```

This means the browser always shows the latest data within seconds of Task1 completing, without any polling.

---

## LED Animation System (Task2)

Eight WS2812B NeoPixels provide a quick-glance status indicator.

**Command format** (received via UDP or TCP on port 4100):
```
<ledId> <interval_ms> [<steps>x<hexColor>] [<steps>x<hexColor>] ...
```

Example: `0 200 10xFF0000 10x000000` — LED 0 blinks red, 200 ms per step, 10 steps red then 10 steps off.

Task2 stores per-LED animation state:
- `colors[][]` — sequence of hex colors (up to 32 per LED)
- `steps[][]` — how many ticks to hold each color
- `currcolor[]` / `currstep[]` — playback position

On each 100 ms tick the callback advances the step counter, wraps to the next color when the step limit is reached, and calls `strip.show()`.

When Task1 detects an active alert for a zone, it fires a UDP packet to the LED controller with a color sequence matching the alert severity.

---

## Synchronization Strategy

| Resource | Protection | Reason |
|----------|-----------|--------|
| `zones[]` + `numZones` | `zoneLock` mutex | Modified by HTTP handlers (config), read by Task1 |
| `html_page` | None needed | Task1 is sole writer; HTTP handlers only read |
| `desc` | None needed | Task1 is sole writer |
| `content[i]` | None needed | Each zone index written by one Task1 iteration |
| LED state | None needed | Task2 is sole writer; UDP commands enqueued atomically |
| Stats counters | Atomic increments | Low-risk, non-critical counters |

---

## Key Dependencies

| Library | Version | Role |
|---------|---------|------|
| ArduinoJson | ^7.2.2 | Parse NWS GeoJSON responses |
| Adafruit GFX | ^1.12.6 | TFT graphics primitives |
| WROVER KIT LCD | ^1.0.3 | TFT hardware driver |
| AsyncTCP | ^3.4.10 | Async TCP layer |
| ESPAsyncWebServer | ^3.11.0 | Non-blocking HTTP server |
| Adafruit NeoPixel | ^1.15.4 | WS2812B LED control |
| TaskScheduler | ^4.0.8 | LED animation timing |

Built-in ESP32 libraries: `WiFi`, `WiFiClientSecure`, `HTTPClient`, `ArduinoOTA`, `Preferences` (NVS), `EEPROM`, FreeRTOS.

---

## Configuration Constants (compile-time)

| Constant | Default | Description |
|----------|---------|-------------|
| `MAX_ZONES` | 15 | Maximum number of zones |
| `NUM_LEDS` | 8 | NeoPixel strip length |
| `ALERT_CYCLE_MS` | 60000 | Fetch interval (ms) |
| `WIFI_SSID` | `"TRNNET-2G"` | WiFi network name |
| `LED_HOST` | `"192.168.1.2"` | UDP LED controller IP |
| `TZ_INFO` | `"EST5EDT..."` | POSIX timezone string |
| `CONTENT_BUF` | 102400 | Per-zone JSON buffer (bytes) |
| `HTML_BUF` | 153600 | Display page buffer (bytes) |
| `JSON_BUF` | 1048576 | ArduinoJson work buffer (bytes) |

---

## Project File Structure

```
walert_geo/
├── platformio.ini      Build config, board, library dependencies
├── src/
│   └── main.ino        Entire firmware (~2,400 lines)
├── include/            (empty placeholder)
├── lib/                (empty placeholder)
└── test/               (empty placeholder)
```

---

## Data Flow Summary

```
NWS HTTPS API
     │
     │  (every 60 s, per zone)
     ▼
Task1 (core 1)
  ├──▶ content[i]    raw JSON cache
  ├──▶ html_page     rendered /display HTML
  ├──▶ desc          plain-text alert details
  ├──▶ SSE event     triggers browser reload
  └──▶ UDP packet    LED controller (192.168.1.2:4100)
                          │
                     Task2 (core 0)
                       └──▶ NeoPixel strip (GPIO13)

Browser
  ├── GET /display  ← html_page served directly
  └── GET /events   ← SSE stream, triggers reload
```
