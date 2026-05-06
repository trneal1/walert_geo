// =============================================================================
// weatheralert.ino  –  ESP32 WROVER Weather Alert Display
// =============================================================================
// Fetches active NWS alerts for configured zones, displays them on an LCD,
// drives a NeoPixel strip, and serves a web interface with zone management.
//
// Boot zones are defined in DEFAULT_AREAS / DEFAULT_CODES below.
// Zones can be added or removed at runtime via the /config HTTP page.
// Maximum of MAX_ZONES zones enforced at all times.
// =============================================================================

// ── Arduino core must come first (defines size_t and other base types) ────────
#include <Arduino.h>

// ── Configuration ─────────────────────────────────────────────────────────────
#define MAX_ZONES   15    // hard ceiling on monitored zones
#define NUM_LEDS    8     // NeoPixel count (one per LED task slot)
#define MAX_COLORS  32
#define UDP_PORT    4100
#define CMD_LEN     128
#define LED_PIN     13

#define ZONE_ID_LEN   32  // max chars for a zone ID (e.g. "NCC183") or lat/lon key
#define ZONE_CODE_LEN  8  // max chars for a short label (e.g. "NC W")
#define LAT_LEN       12  // max chars for latitude  string (e.g. "-90.123456")
#define LON_LEN       13  // max chars for longitude string (e.g. "-180.123456")

// ── Default zones loaded at boot ──────────────────────────────────────────────
// Edit these to set your default monitoring zones. They are always loaded
// fresh on every boot; runtime additions/deletions do NOT survive a reboot.
#define DEFAULT_NUM_ZONES 7
static const char *DEFAULT_ZONE_IDS[]   = {
   "NCC183", "NCC063", "NCC069", "SCZ056", "MDC027", "NYZ072", "PAZ065"
};
static const char *DEFAULT_ZONE_CODES[] = {
   "NC W", "NC D", "NC F", "SC G", "MD H", "NY M", "PA Y"
};

// UDP target for the NeoPixel controller
static const char *LED_HOST   = "192.168.1.2";

// Wi-Fi credentials
static const char *WIFI_SSID  = "TRNNET-2G";
static const char *WIFI_PASS  = "ripcord1";
static const char *HOSTNAME   = "ESP32-WALERT";

// NTP / timezone  (POSIX tz string – edit for your locale)
#define TZ_INFO              "EST5EDT,M3.2.0,M11.1.0"
#define NTP_SERVER           "pool.ntp.org"
#define NTP_SYNC_TIMEOUT_MS  10000

// PSRAM buffer sizes (bytes)
#define CONTENT_BUF  100000
#define DESC_BUF     100000
#define HTML_BUF     150000   // display page built by task1
#define SCRATCH_BUF  150000   // scratch buffer for stats/config/desc/areas pages
#define JSON_BUF     1000000

// Wi-Fi connection tuning
static const int WIFI_MAX_ATTEMPTS  = 15;
static const int WIFI_RETRY_DELAY   = 2000;

// Alert fetch cycle period
static const int ALERT_CYCLE_MS     = 60000;

// ── Remaining includes ────────────────────────────────────────────────────────
#include <EEPROM.h>
#include <Preferences.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <ArduinoOTA.h>
#include <HTTPClient.h>

#include <freertos/task.h>
#include <freertos/semphr.h>

#define ARDUINOJSON_COMMENTS_ENABLE 1
#include <ArduinoJson.h>

#include <Adafruit_GFX.h>
#include <WROVER_KIT_LCD.h>

#include <AsyncTCP.h>
#include <ESPAsyncWebServer.h>

#define _TASK_WDT_IDS
#include <Adafruit_NeoPixel.h>
#include <TaskScheduler.h>

// ── PSRAM allocator – must precede forward declarations so the Arduino IDE
//    preprocessor sees SpiRamJsonDocument before auto-generating prototypes.
struct SpiRamAllocator : ArduinoJson::Allocator {
   void *allocate(size_t size) override                  { return ps_malloc(size); }
   void *reallocate(void *ptr, size_t new_size) override { return ps_realloc(ptr, new_size); }
   void  deallocate(void *ptr) override                  { free(ptr); }
};
static SpiRamAllocator spiRamAllocator;

// ── Zone table (runtime-mutable) ──────────────────────────────────────────────
enum ZoneType { ZT_SAME = 0, ZT_LATLON = 1 };

struct Zone {
   char id[ZONE_ID_LEN];     // NWS zone code (e.g. "NCC183") OR synthetic key for lat/lon zones
   char code[ZONE_CODE_LEN]; // display label (e.g. "NC W")
   bool active;              // if false, zone is skipped during fetch
   ZoneType type;            // ZT_SAME = NWS SAME code, ZT_LATLON = geographic point
   char lat[LAT_LEN];        // latitude  string, only used when type == ZT_LATLON
   char lon[LON_LEN];        // longitude string, only used when type == ZT_LATLON
};

// ── Forward declarations ───────────────────────────────────────────────────────
static void fetch_zone(WiFiClientSecure &client, JsonDocument &doc,
                       int areanum, const Zone &zsnap, const char *area, const char *code,
                       int &localnum, int &oldarea);
void task1(void *);
void task2(void *);
void parse_command();
void check_udp();
void check_tcp();
void t1_callback();
void tft_init();
void wifi_connect();

static Zone   zones[MAX_ZONES];
static int    numZones = 0;
static SemaphoreHandle_t zoneLock; // protects zones[] + numZones

// ── Global objects ─────────────────────────────────────────────────────────────
static SemaphoreHandle_t lock;
static TaskHandle_t      htask1, htask2;

static WROVER_KIT_LCD    tft;
static AsyncWebServer    server(80);
static AsyncEventSource  events("/events");  // SSE push for display auto-reload
static Preferences       prefs;              // NVS zone config persistence
static char              savedAt[32] = "";   // human-readable timestamp of last save

static WiFiUDP           udp;
static WiFiUDP           Udp;
static WiFiServer        Tcp(UDP_PORT);

static Adafruit_NeoPixel strip(NUM_LEDS, LED_PIN, NEO_GRB + NEO_KHZ800);
static Scheduler         runner;
static Task             *tasks[NUM_LEDS];

static unsigned int  numcolors[NUM_LEDS], currcolor[NUM_LEDS];
static unsigned long colors[NUM_LEDS][MAX_COLORS];
static unsigned long steps[NUM_LEDS][MAX_COLORS], currstep[NUM_LEDS];
static bool          first[NUM_LEDS];
static char          command[CMD_LEN + 1];

// Per-area PSRAM content buffers (indexed by position in zones[])
static char *content[MAX_ZONES];
static char *desc;
static char *html_page;    // display page – written only by task1 (core 1)
static char *scratch_page; // per-request scratch – written only by HTTP handlers (core 0)

static unsigned long times1[MAX_ZONES][3];

// Per-zone last-fetch status: 0=pending/never, 1=OK, 2=conn err, 3=HTTP err, 4=JSON err, 5=bad response
static int  zone_http_code[MAX_ZONES];   // last HTTP code (200, -1 for conn fail, etc.)
static int  zone_alert_count[MAX_ZONES]; // number of alerts found last fetch
static bool zone_fetched[MAX_ZONES];     // true once a fetch has completed

static unsigned long connects = 0;
static unsigned long badhttp  = 0;
static byte          reboots;
static byte          restarts;

// ── String helpers ─────────────────────────────────────────────────────────────
#define eos(s) ((s) + strlen(s))

static void desc_appendf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void desc_appendf(const char *fmt, ...)
{
   size_t used = strlen(desc);
   if (used >= DESC_BUF - 1) return;
   size_t remaining = DESC_BUF - 1 - used;
   va_list ap;
   va_start(ap, fmt);
   vsnprintf(desc + used, remaining, fmt, ap);
   va_end(ap);
}

static void html_appendf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
// html_appendf  – writes into html_page (task1 / display only, core 1)
static void html_appendf(const char *fmt, ...)
{
   size_t used = strlen(html_page);
   if (used >= HTML_BUF - 1) return;
   size_t remaining = HTML_BUF - 1 - used;
   va_list ap;
   va_start(ap, fmt);
   vsnprintf(html_page + used, remaining, fmt, ap);
   va_end(ap);
}

// scratch_appendf – writes into scratch_page (HTTP handlers only, core 0)
static void scratch_appendf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void scratch_appendf(const char *fmt, ...)
{
   size_t used = strlen(scratch_page);
   if (used >= SCRATCH_BUF - 1) return;
   size_t remaining = SCRATCH_BUF - 1 - used;
   va_list ap;
   va_start(ap, fmt);
   vsnprintf(scratch_page + used, remaining, fmt, ap);
   va_end(ap);
}

// ── Shared CSS + HTML helpers ──────────────────────────────────────────────────
// Returns a heap-allocated string containing the full shared stylesheet.
// Caller must free(). Returns NULL on allocation failure.
static const char SHARED_CSS[] =
   "<style>"
   ":root{"
      "--bg:#0d0d0d;--surface:#161616;--border:#2a2a2a;"
      "--accent:#f5c400;--accent2:#ff6b35;--text:#e8e8e8;"
      "--text-muted:#888;--green:#22c55e;--red:#ef4444;"
      "--yellow:#f5c400;--blue:#3b82f6;--white:#ffffff;"
      "--magenta:#d946ef;--orange:#f97316"
   "}"
   "*{box-sizing:border-box;margin:0;padding:0}"
   "body{background:var(--bg);color:var(--text);font-family:'Segoe UI',system-ui,monospace;font-size:14px;min-height:100vh}"
   "a{color:var(--accent);text-decoration:none}"
   "a:hover{text-decoration:underline}"

   // ── Navigation bar
   "nav{background:var(--surface);border-bottom:2px solid var(--accent);padding:0 20px;display:flex;align-items:stretch;gap:0}"
   ".nav-brand{display:flex;align-items:center;gap:8px;padding:12px 20px 12px 0;border-right:1px solid var(--border);margin-right:8px}"
   ".nav-brand span{color:var(--accent);font-size:18px;font-weight:700;letter-spacing:.5px}"
   ".nav-brand small{color:var(--text-muted);font-size:11px;display:block;line-height:1}"
   ".nav-links{display:flex;gap:0;align-items:stretch}"
   ".nav-links a{display:flex;align-items:center;padding:0 18px;color:var(--text-muted);font-size:13px;font-weight:500;border-bottom:2px solid transparent;margin-bottom:-2px;transition:color .2s,border-color .2s}"
   ".nav-links a:hover{color:var(--accent);text-decoration:none;border-bottom-color:var(--accent)}"
   ".nav-links a.active{color:var(--accent);border-bottom-color:var(--accent)}"
   ".nav-links a .icon{margin-right:6px;font-size:15px}"

   // ── Page layout
   ".page{padding:28px 24px;max-width:1100px;margin:0 auto}"
   ".page-title{font-size:22px;font-weight:700;color:var(--accent);margin-bottom:4px;display:flex;align-items:center;gap:10px}"
   ".page-title .icon{font-size:24px}"
   ".page-subtitle{color:var(--text-muted);font-size:13px;margin-bottom:24px}"

   // ── Cards
   ".card{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:20px;margin-bottom:20px}"
   ".card-title{font-size:13px;font-weight:600;color:var(--text-muted);text-transform:uppercase;letter-spacing:.8px;margin-bottom:14px;padding-bottom:8px;border-bottom:1px solid var(--border)}"

   // ── Alert table
   ".alert-table{width:100%;border-collapse:collapse}"
   ".alert-table th{text-align:left;padding:8px 12px;font-size:11px;color:var(--text-muted);text-transform:uppercase;letter-spacing:.6px;border-bottom:1px solid var(--border)}"
   ".alert-table td{padding:7px 12px;vertical-align:top;border-bottom:1px solid #1e1e1e;font-size:13px}"
   ".alert-table tr:last-child td{border-bottom:none}"
   ".zone-hdr td{background:#1a1a0a;color:var(--accent);font-weight:600;font-size:12px;padding:6px 12px;text-transform:uppercase;letter-spacing:.5px}"
   ".zone-hdr td .dot{color:var(--accent);margin-right:6px}"

   // ── Severity badges
   ".badge{display:inline-block;padding:2px 8px;border-radius:4px;font-size:12px;font-weight:600;line-height:1.5}"
   ".sev-tornado{background:#ffffff22;color:#fff;border:1px solid #fff}"
   ".sev-warning{background:#ef444422;color:#ef4444;border:1px solid #ef4444}"
   ".sev-watch{background:#f5c40022;color:#f5c400;border:1px solid #f5c400}"
   ".sev-statement{background:#3b82f622;color:#3b82f6;border:1px solid #3b82f6}"
   ".sev-advisory{background:#22c55e22;color:#22c55e;border:1px solid #22c55e}"
   ".code-0{color:var(--magenta);font-weight:700;font-family:monospace}"
   ".code-n{color:var(--green);font-weight:700;font-family:monospace}"
   ".exp{color:var(--text-muted);font-size:12px;font-family:monospace}"
   ".err{color:var(--orange);font-style:italic}"

   // ── Stats grid
   ".stats-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:14px;margin-bottom:20px}"
   ".stat-box{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:14px 16px}"
   ".stat-label{font-size:11px;color:var(--text-muted);text-transform:uppercase;letter-spacing:.6px;margin-bottom:6px}"
   ".stat-value{font-size:24px;font-weight:700;color:var(--accent);font-family:monospace}"
   ".stat-unit{font-size:12px;color:var(--text-muted);margin-left:4px}"
   ".timing-table{width:100%;border-collapse:collapse;font-family:monospace;font-size:13px}"
   ".timing-table th{text-align:left;padding:6px 10px;color:var(--text-muted);font-size:11px;text-transform:uppercase;border-bottom:1px solid var(--border)}"
   ".timing-table td{padding:5px 10px;border-bottom:1px solid #1a1a1a}"
   ".timing-table tr:last-child td{border-bottom:none}"

   // ── Config / forms
   ".zone-list{width:100%;border-collapse:collapse;font-size:13px}"
   ".zone-list th{text-align:left;padding:8px 12px;font-size:11px;color:var(--text-muted);text-transform:uppercase;letter-spacing:.6px;border-bottom:1px solid var(--border)}"
   ".zone-list td{padding:8px 12px;border-bottom:1px solid #1a1a1a;vertical-align:middle}"
   ".zone-list tr:last-child td{border-bottom:none}"
   ".zone-idx{color:var(--text-muted);font-family:monospace;font-size:12px}"
   ".zone-id{font-family:monospace;font-weight:600;color:var(--accent)}"
   ".zone-code{font-family:monospace;color:var(--green)}"
   ".btn{display:inline-block;padding:7px 16px;border-radius:5px;font-size:13px;font-weight:600;cursor:pointer;border:none;transition:opacity .15s}"
   ".btn:hover{opacity:.85}"
   ".btn-danger{background:#ef4444;color:#fff}"
   ".btn-primary{background:var(--accent);color:#000}"
   ".btn-secondary{background:var(--border);color:var(--text)}"
   ".btn-sm{padding:4px 10px;font-size:12px}"
   "input[type=text]{background:#1e1e1e;border:1px solid var(--border);color:var(--text);padding:8px 12px;border-radius:5px;font-size:13px;font-family:monospace;outline:none;transition:border-color .2s}"
   "input[type=text]:focus{border-color:var(--accent)}"
   ".add-form{display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap}"
   ".form-group{display:flex;flex-direction:column;gap:5px}"
   ".form-label{font-size:11px;color:var(--text-muted);text-transform:uppercase;letter-spacing:.5px}"
   ".help-text{font-size:11px;color:var(--text-muted);margin-top:3px}"
   ".alert-banner{padding:10px 14px;border-radius:6px;font-size:13px;margin-bottom:16px}"
   ".alert-success{background:#22c55e22;border:1px solid #22c55e;color:#22c55e}"
   ".alert-error{background:#ef444422;border:1px solid #ef4444;color:#ef4444}"
   ".alert-info{background:#3b82f622;border:1px solid #3b82f6;color:#3b82f6}"
   ".zone-count{display:inline-flex;align-items:center;gap:6px;font-size:13px;color:var(--text-muted);margin-bottom:14px}"
   ".zone-count .num{font-size:16px;font-weight:700;color:var(--accent)}"
   ".max-warn{color:var(--orange);font-weight:600}"
   ".footer-bar{color:var(--text-muted);font-size:12px;margin-top:28px;padding-top:12px;border-top:1px solid var(--border);display:flex;gap:20px;flex-wrap:wrap}"
   ".footer-bar span{display:flex;align-items:center;gap:4px}"
   "</style>";

// ── Page-builder helpers ───────────────────────────────────────────────────────
// Each comes in two flavours:
//   html_nav / html_footer      → write into html_page  (task1, core 1)
//   scratch_nav / scratch_footer → write into scratch_page (HTTP handlers, core 0)
// The two buffers are completely independent; no shared mutable state.

#define NAV_BODY(APPENDF, active, SHARED_CSS, refreshMeta) \
   APPENDF( \
      "<!DOCTYPE html><html lang='en'><head>" \
      "<meta charset='UTF-8'>" \
      "<meta name='viewport' content='width=device-width,initial-scale=1'>" \
      "<title>Weather Alerts &#x2014; %s</title>" \
      "%s" \
      "%s" \
      "</head><body>" \
      "<nav>" \
      "<div class='nav-brand'><span>&#x26A1; WeatherAlert</span></div>" \
      "<div class='nav-links'>" \
        "<a href='/display' class='%s'><span class='icon'>&#x1F4CB;</span>Display</a>" \
        "<a href='/stats'   class='%s'><span class='icon'>&#x1F4CA;</span>Stats</a>" \
        "<a href='/desc'    class='%s'><span class='icon'>&#x1F4DC;</span>Detail</a>" \
        "<a href='/areas'   class='%s'><span class='icon'>&#x1F4E1;</span>Areas</a>" \
        "<a href='/config'  class='%s'><span class='icon'>&#x2699;&#xFE0F;</span>Config</a>" \
      "</div></nav>", \
      active, SHARED_CSS, refreshMeta, \
      strcmp(active,"Display")==0?"active":"", \
      strcmp(active,"Stats")  ==0?"active":"", \
      strcmp(active,"Detail") ==0?"active":"", \
      strcmp(active,"Areas")  ==0?"active":"", \
      strcmp(active,"Config") ==0?"active":"" \
   )

#define FOOTER_BODY(APPENDF) \
   APPENDF( \
      "<div class='footer-bar'>" \
      "<span>&#x23F1; Uptime: <b>%lu s</b></span>" \
      "<span>&#x1F4F6; Connects: <b>%lu</b></span>" \
      "<span>&#x274C; HTTP errors: <b>%lu</b></span>" \
      "<span>&#x1F504; Reboots: <b>%u</b></span>" \
      "<span>&#x26A0; Restarts: <b>%u</b></span>" \
      "</div></div></body></html>", \
      millis()/1000, connects, badhttp, reboots, restarts \
   )

// SSE auto-reload script injected only into the /display page <head>
static const char SSE_SCRIPT[] =
   "<script>"
   "(function(){"                                                        // IIFE
     "var es=new EventSource('/events');"                              // open SSE
     "es.addEventListener('reload',function(){"                        // on reload event
       "es.close();"                                                     // close before reload
       "location.reload();"                                              // hard reload
     "});"                                                               // end listener
     "es.onerror=function(){"                                            // reconnect on error
       "setTimeout(function(){location.reload();},5000);"               // retry after 5 s
     "};"                                                                // end onerror
   "})()"                                                                // end IIFE
   "</script>";

// task1 / display page variants (write to html_page)
// html_nav_display uses SSE push instead of meta-refresh for auto-reload.
static void html_nav_display()
{
   NAV_BODY(html_appendf, "Display", SHARED_CSS, SSE_SCRIPT);
}
static void html_nav(const char *active, int refresh_secs = 0)
{
   char refreshMeta[64] = "";
   if (refresh_secs > 0)
      snprintf(refreshMeta, sizeof(refreshMeta),
               "<meta http-equiv='refresh' content='%d'>", refresh_secs);
   NAV_BODY(html_appendf, active, SHARED_CSS, refreshMeta);
}
static void html_footer()    { FOOTER_BODY(html_appendf); }

// HTTP handler variants (write to scratch_page)
static void scratch_nav(const char *active, int refresh_secs = 0)
{
   char refreshMeta[64] = "";
   if (refresh_secs > 0)
      snprintf(refreshMeta, sizeof(refreshMeta),
               "<meta http-equiv='refresh' content='%d'>", refresh_secs);
   NAV_BODY(scratch_appendf, active, SHARED_CSS, refreshMeta);
}
static void scratch_footer() { FOOTER_BODY(scratch_appendf); }

// ── Panic ─────────────────────────────────────────────────────────────────────
static void fatal(const char *msg)
{
   Serial.print("FATAL: ");
   Serial.println(msg);
   tft_init();
   tft.setTextColor(WROVER_RED);
   tft.print("FATAL: ");
   tft.println(msg);
   tft.println("Restarting in 5s...");
   restarts++;
   EEPROM.write(1, restarts);
   EEPROM.commit();
   delay(5000);
   ESP.restart();
}

// ── NTP helper ────────────────────────────────────────────────────────────────
static String getFormattedLocalTime()
{
   struct tm timeinfo;
   if (!getLocalTime(&timeinfo))
      return "--:--:--";
   char buf[10];
   strftime(buf, sizeof(buf), "%H:%M:%S", &timeinfo);
   return String(buf);
}

static String getFormattedLocalDateTime()
{
   struct tm timeinfo;
   if (!getLocalTime(&timeinfo))
      return "-- --- ---- --:--:--";
   char buf[28];
   strftime(buf, sizeof(buf), "%d %b %Y %H:%M:%S", &timeinfo);
   return String(buf);
}

// ── TFT ───────────────────────────────────────────────────────────────────────
void tft_init()
{
   tft.fillScreen(WROVER_BLACK);
   tft.setRotation(1);
   tft.setCursor(0, 0);
   tft.setTextColor(WROVER_YELLOW);
   tft.setTextSize(2);
}

// ── Wi-Fi ─────────────────────────────────────────────────────────────────────
void wifi_connect()
{
   connects++;
   tft_init();
   Serial.printf("WiFi connecting (attempt group %lu)...\n", connects);

   WiFi.mode(WIFI_MODE_NULL);
   WiFi.setHostname(HOSTNAME);
   WiFi.mode(WIFI_STA);
   WiFi.setSleep(false);
   WiFi.disconnect(true);
   delay(100);
   WiFi.begin(WIFI_SSID, WIFI_PASS);

   for (int attempts = 0; WiFi.status() != WL_CONNECTED; attempts++)
   {
      if (attempts >= WIFI_MAX_ATTEMPTS || WiFi.status() == WL_CONNECT_FAILED)
      {
         restarts++;
         EEPROM.write(1, restarts);
         EEPROM.commit();
         Serial.printf("WiFi failed after %d attempts (status=%d). Restarting.\n",
                       attempts, WiFi.status());
         tft_init();
         tft.setTextColor(WROVER_RED);
         tft.printf("WiFi failed (status=%d)\nRestarting...", WiFi.status());
         delay(2000);
         ESP.restart();
      }
      Serial.printf("  Connecting... status=%d attempt=%d\n", WiFi.status(), attempts);
      tft.printf("Connecting... status=%d attempt=%d\n", WiFi.status(), attempts);
      delay(WIFI_RETRY_DELAY);
   }

   Serial.printf("WiFi connected: %s (%s)\n",
                 WiFi.SSID().c_str(), WiFi.localIP().toString().c_str());
   tft_init();
   tft.println("Connected!");
   tft.println(WiFi.localIP());
   tft.println(WiFi.SSID());
   delay(2000);
}

// ── LED command parser ─────────────────────────────────────────────────────────
void parse_command()
{
   char *sav, *sav1;

   char *ptr = strtok_r(command, " ", &sav);
   if (ptr == NULL) { Serial.println("CMD: empty command, ignored"); return; }
   int ledIdSigned = atoi(ptr);
   if (ledIdSigned < 0 || ledIdSigned >= NUM_LEDS) {
      Serial.printf("CMD: ledId %d out of range [0,%d), ignored\n", ledIdSigned, NUM_LEDS);
      return;
   }
   unsigned ledId = (unsigned)ledIdSigned;

   ptr = strtok_r(NULL, " ", &sav);
   if (ptr == NULL) {
      Serial.printf("CMD: missing interval for ledId %u, ignored\n", ledId);
      return;
   }

   tasks[ledId]->disable();
   currcolor[ledId] = 0;
   currstep[ledId]  = 0;

   if (strcmp(ptr, "+") != 0) {
      numcolors[ledId] = 0;
      tasks[ledId]->setInterval(atoi(ptr));
   }

   while ((ptr = strtok_r(NULL, " ", &sav)) != NULL)
   {
      if (numcolors[ledId] >= MAX_COLORS) {
         Serial.printf("CMD: ledId %u exceeded MAX_COLORS (%d), extra entries ignored\n", ledId, MAX_COLORS);
         break;
      }
      strupr(ptr);
      char *colorPtr;
      if (strchr(ptr, 'X') != NULL) {
         colorPtr = strtok_r(ptr, "X", &sav1);
         steps[ledId][numcolors[ledId]] = atol(colorPtr);
         colorPtr = strtok_r(NULL, "X", &sav1);
         if (colorPtr == NULL) { Serial.printf("CMD: malformed step/color token for ledId %u, ignored\n", ledId); break; }
      } else {
         steps[ledId][numcolors[ledId]] = 1;
         colorPtr = ptr;
      }
      colors[ledId][numcolors[ledId]] = strtol(colorPtr, NULL, 16);
      numcolors[ledId]++;
   }

   if (numcolors[ledId] == 0) {
      Serial.printf("CMD: no colours parsed for ledId %u, task not re-enabled\n", ledId);
      return;
   }

   strip.setPixelColor(ledId, colors[ledId][0]);
   strip.show();
   first[ledId] = true;
   tasks[ledId]->enable();
}

void check_udp()
{
   if (Udp.parsePacket()) {
      memset(command, 0, sizeof(command));
      Udp.read(command, CMD_LEN);
      Serial.print("UDP: "); Serial.println(command);
      parse_command();
   }
}

void check_tcp()
{
   static WiFiClient client;
   if (!client || !client.connected()) {
      if (client) client.stop();
      client = Tcp.available();
      if (client) { Serial.print("TCP connect: "); Serial.println(client.remoteIP()); }
      return;
   }
   if (client.available() > 0) {
      memset(command, 0, sizeof(command));
      client.readBytesUntil('\n', command, CMD_LEN);
      Serial.print("TCP: "); Serial.println(command);
      parse_command();
   }
}

// ── NeoPixel animation callback ───────────────────────────────────────────────
void t1_callback()
{
   int ledId = runner.currentTask().getId();
   if (ledId < 0 || ledId >= NUM_LEDS) return;
   if (first[ledId]) { first[ledId] = false; return; }
   if (steps[ledId][currcolor[ledId]] == 0) return;
   if (currstep[ledId] == steps[ledId][currcolor[ledId]] - 1) {
      currcolor[ledId] = (currcolor[ledId] < numcolors[ledId] - 1) ? currcolor[ledId] + 1 : 0;
      currstep[ledId]  = 0;
      strip.setPixelColor(ledId, colors[ledId][currcolor[ledId]]);
      strip.show();
   } else {
      currstep[ledId]++;
   }
}

// ── Per-zone fetch helper (called from task1) ─────────────────────────────────
// Fetches alerts for one zone, updates TFT, desc, and html_page.
// Supports two zone types:
//   ZT_SAME   → https://api.weather.gov/alerts/active?zone=<id>
//   ZT_LATLON → https://api.weather.gov/alerts/active?point=<lat>,<lon>
// Uses return instead of goto to skip to the next zone on any error.
static void fetch_zone(WiFiClientSecure &client, JsonDocument &doc,
                       int areanum, const Zone &zsnap, const char *area, const char *code,
                       int &localnum, int &oldarea)
{
   char url[128];
   if (zsnap.type == ZT_LATLON) {
      snprintf(url, sizeof(url),
               "https://api.weather.gov/alerts/active?point=%s,%s",
               zsnap.lat, zsnap.lon);
   } else {
      snprintf(url, sizeof(url),
               "https://api.weather.gov/alerts/active?zone=%s", area);
   }

   HTTPClient http;
   http.useHTTP10(true);

   if (!http.begin(client, url)) {
      badhttp++;
      Serial.printf("task1: http.begin() failed for zone %s\n", area);
      tft.setTextColor(WROVER_ORANGE);
      tft.printf("%s: connect failed\n", area);
      html_appendf("<tr><td class='code-n'>%s</td><td colspan='2' class='err'>Connection failed</td></tr>", code);
      return;
   }

   http.setTimeout(60000);
   times1[areanum][0] = millis();
   int httpcode = http.GET();

   if (httpcode != HTTP_CODE_OK) {
      badhttp++;
      zone_http_code[areanum] = httpcode;
      zone_fetched[areanum]   = true;
      Serial.printf("task1: zone %s HTTP error %d\n", area, httpcode);
      tft.setTextColor(WROVER_ORANGE);
      tft.printf("%s: HTTP error %d\n", area, httpcode);
      html_appendf("<tr><td class='code-n'>%s</td><td colspan='2' class='err'>HTTP error %d</td></tr>", code, httpcode);
      http.end();
      client.stop();
      return;
   }

   zone_http_code[areanum] = httpcode;
   zone_fetched[areanum]   = true;
   memset(content[areanum], 0, CONTENT_BUF);
   http.getStream().readBytes(content[areanum], CONTENT_BUF - 1);
   times1[areanum][1] = millis();
   http.end();

   doc.clear();
   DeserializationError jsonErr = deserializeJson(doc, (const char *)content[areanum]);
   times1[areanum][2] = millis();

   if (jsonErr) {
      Serial.printf("task1: zone %s JSON error: %s\n", area, jsonErr.f_str());
      tft.setTextColor(WROVER_ORANGE);
      tft.printf("%s: JSON error: %s\n", area, jsonErr.f_str());
      html_appendf("<tr><td class='code-n'>%s</td><td colspan='2' class='err'>JSON error: %s</td></tr>", code, jsonErr.f_str());
      client.stop();
      return;
   }

   client.flush();
   client.stop();

   if (!doc["features"].is<JsonArray>()) {
      Serial.printf("task1: zone %s – no 'features' array in response\n", area);
      tft.setTextColor(WROVER_ORANGE);
      tft.printf("%s: unexpected response\n", area);
      html_appendf("<tr><td class='code-n'>%s</td><td colspan='2' class='err'>Unexpected API response</td></tr>", code);
      return;
   }

   JsonArray jarray = doc["features"];
   zone_alert_count[areanum] = (int)jarray.size();
   if (jarray.size() == 0) {
      html_appendf("<tr><td class='code-n'>%s</td><td colspan='2' style='color:var(--text-muted);font-style:italic'>No active alerts</td></tr>", code);
   }

   for (int i = 0; i < (int)jarray.size(); i++)
   {
      if (!jarray[i]["properties"].is<JsonObject>()) continue;

      JsonObject  props = jarray[i]["properties"];
      const char *event = props["event"] | "";

      if (oldarea != areanum && oldarea != -1) tft.println();
      oldarea = areanum;

      const char *ledcode  = "002000";
      int         tftcolor = WROVER_GREEN;

      if (strstr(event, "Tornado") != NULL && strstr(event, "Warning") != NULL) {
         ledcode = "FFFFFF"; tftcolor = WROVER_WHITE;
      } else if (strstr(event, "Warning") != NULL) {
         ledcode = "200000"; tftcolor = WROVER_RED;
      } else if (strstr(event, "Watch") != NULL) {
         ledcode = "202000"; tftcolor = WROVER_YELLOW;
      } else if (strstr(event, "Statement") != NULL) {
         ledcode = "000020"; tftcolor = WROVER_BLUE;
      }

      const char *sevClass = "sev-advisory";
      if      (tftcolor == WROVER_WHITE)  sevClass = "sev-tornado";
      else if (tftcolor == WROVER_RED)    sevClass = "sev-warning";
      else if (tftcolor == WROVER_YELLOW) sevClass = "sev-watch";
      else if (tftcolor == WROVER_BLUE)   sevClass = "sev-statement";

      if (areanum == 0 && localnum < NUM_LEDS) {
         if (udp.beginPacket(LED_HOST, UDP_PORT)) {
            udp.printf("%d 10000 12x%s 0x000000\n", NUM_LEDS - 1 - localnum, ledcode);
            if (!udp.endPacket())
               Serial.printf("task1: UDP endPacket failed for led %d\n", NUM_LEDS - 1 - localnum);
         } else {
            Serial.printf("task1: UDP beginPacket failed (host=%s port=%d)\n", LED_HOST, UDP_PORT);
         }
         vTaskDelay(pdMS_TO_TICKS(500));
         localnum++;
      }

      tft.setTextColor(areanum == 0 ? WROVER_MAGENTA : WROVER_GREEN);
      tft.print(code);
      tft.print("  ");
      tft.setTextColor(tftcolor);
      tft.print(event);
      tft.print("  ");

      const char *expires_raw = props["expires"] | "";
      char expShort[18] = "";
      if (*expires_raw) {
         strncpy(expShort, expires_raw, 16);
         expShort[10] = ' ';
         expShort[16] = '\0';
      }

      html_appendf(
         "<tr>"
         "<td class='%s'>%s</td>"
         "<td><span class='badge %s'>%s</span></td>"
         "<td class='exp'>%s</td>"
         "</tr>",
         areanum == 0 ? "code-0" : "code-n", code,
         sevClass, *event ? event : "&nbsp;",
         expShort
      );

      if (*event) desc_appendf("%s\n", event);
      const char *headline = props["parameters"]["NWSheadline"][0] | "";
      if (*headline) desc_appendf("%s\n", headline);
      const char *description = props["description"] | "";
      if (*description) desc_appendf("%s\n\n", description);
      const char *effective = props["effective"] | "";
      if (*effective) desc_appendf("%s\n", effective);
      const char *expires = props["expires"] | "";
      if (*expires) {
         desc_appendf("%s\n", expires);
         char expbuf[17];
         strncpy(expbuf, expires, 16);
         expbuf[16] = '\0';
         tft.println(expbuf);
      }
      desc_appendf("-------------------------------------------------------------------\n");
   }
}

// ── FreeRTOS task2: NeoPixel runner (Core 0) ──────────────────────────────────
void task2(void * /*parameter*/)
{
   for (;;) {
      runner.execute();
      check_udp();
      check_tcp();
      vTaskDelay(pdMS_TO_TICKS(100));
   }
}

// ── FreeRTOS task1: fetch & display weather alerts (Core 1) ───────────────────
void task1(void * /*parameter*/)
{
   WiFiClientSecure client;
   client.setInsecure();

   JsonDocument doc(&spiRamAllocator);
   if (!psramFound()) {
      Serial.println("task1: FATAL – PSRAM not available");
      tft_init();
      tft.setTextColor(WROVER_RED);
      tft.println("PSRAM not found!\nTask aborted.");
      vTaskDelete(NULL);
      return;
   }

   for (;;)
   {
      xSemaphoreTake(lock, portMAX_DELAY);

      if (WiFi.status() != WL_CONNECTED) {
         Serial.println("task1: WiFi lost, reconnecting...");
         xSemaphoreGive(lock);
         wifi_connect();
         xSemaphoreTake(lock, portMAX_DELAY);
      }

      memset(desc, 0, DESC_BUF);
      memset(html_page, 0, HTML_BUF);

      // ── Take a snapshot of zones under zoneLock ───────────────────────────
      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int snapCount = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < snapCount; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      // Reset per-zone stats so stats page shows Pending/zero during this cycle
      for (int i = 0; i < snapCount; i++) {
         zone_fetched[i]     = false;
         zone_http_code[i]   = 0;
         zone_alert_count[i] = 0;
         memset(&times1[i],  0, sizeof(times1[0]));
         content[i][0]       = '\0'; // zero size display without clearing full buffer
      }

      // ── Build /display page ───────────────────────────────────────────────
      html_nav_display();
      html_appendf(
         "<div class='page'>"
         "<div class='page-title'><span class='icon'>&#x1F4CB;</span>Active Weather Alerts</div>"
         "<div class='page-subtitle'>Updated: %s &nbsp;&mdash;&nbsp; Monitoring %d zone%s" "&nbsp;&mdash;&nbsp; Auto-refreshes on data update</div>",
         getFormattedLocalDateTime().c_str(),
         snapCount, snapCount == 1 ? "" : "s"
      );

      if (snapCount == 0) {
         html_appendf("<div class='card'><div class='alert-banner alert-info'>No zones configured. Visit <a href='/config'>Config</a> to add zones.</div></div>");
      } else {
         html_appendf("<div class='card'><table class='alert-table'><thead><tr><th>Zone</th><th>Alert</th><th>Expires (UTC)</th></tr></thead><tbody>");
      }

      tft_init();
      tft.print("Weather Alerts   ");
      tft.println(getFormattedLocalTime());
      tft.setTextSize(1);

      int  localnum = 0;
      int  oldarea  = -1;

      for (int areanum = 0; areanum < snapCount; areanum++)
      {
         const char *area   = snap[areanum].id;
         const char *code   = snap[areanum].code;
         bool         zactive = snap[areanum].active;

         // Zone header row – dimmed with "Inactive" badge when disabled
         if (zactive) {
            if (snap[areanum].type == ZT_LATLON) {
               html_appendf(
                  "<tr class='zone-hdr'><td colspan='3'>"
                  "<span class='dot'>&#9632;</span>%s"
                  " &nbsp;<span style='font-size:10px;font-weight:400;"
                  "color:var(--blue);background:#3b82f611;border:1px solid var(--blue);"
                  "border-radius:3px;padding:1px 5px;vertical-align:middle'>"
                  "&#x1F4CD; %s, %s</span>"
                  "</td></tr>",
                  code, snap[areanum].lat, snap[areanum].lon
               );
            } else {
               html_appendf(
                  "<tr class='zone-hdr'><td colspan='3'>"
                  "<span class='dot'>&#9632;</span>%s &mdash; %s"
                  "</td></tr>",
                  code, area
               );
            }
         } else {
            html_appendf(
               "<tr class='zone-hdr' style='opacity:0.45'><td colspan='3'>"
               "<span class='dot'>&#9632;</span>%s &mdash; %s"
               "&nbsp;<span style='font-size:10px;font-weight:400;"
               "color:var(--text-muted);background:#222;border:1px solid #444;"
               "border-radius:3px;padding:1px 6px;vertical-align:middle'>"
               "INACTIVE</span>"
               "</td></tr>"
               "<tr style='opacity:0.45'><td class='code-n'>%s</td>"
               "<td colspan='2' style='color:var(--text-muted);font-style:italic'>"
               "Monitoring disabled &mdash; enable in Config</td></tr>",
               code, area, code
            );
            // Still accumulate in desc so detail page shows the zone header
            desc_appendf("######################################\n%s\n######\n", area);
            desc_appendf("(inactive)\n-------------------------------------------------------------------\n");
            continue; // skip fetch
         }

         desc_appendf("######################################\n%s\n######\n", area);
         fetch_zone(client, doc, areanum, snap[areanum], area, code, localnum, oldarea);
      }

      if (snapCount > 0) html_appendf("</tbody></table></div>");
      desc_appendf("$$$$$\n");

      tft.setTextColor(WROVER_GREEN);
      tft.printf("$$ t=%lu c=%lu h=%lu b=%u r=%u",
                 millis() / 1000, connects, badhttp, reboots, restarts);

      html_footer();

      // Notify all connected browsers to reload the display page
      events.send("reload", "reload", millis());

      xSemaphoreGive(lock);
      vTaskDelay(pdMS_TO_TICKS(ALERT_CYCLE_MS));
   }
}

// ── FreeRTOS task setup ────────────────────────────────────────────────────────
static void setup_tasks()
{
   lock = xSemaphoreCreateMutex();
   if (lock == NULL) fatal("xSemaphoreCreateMutex() failed");

   BaseType_t r1 = xTaskCreatePinnedToCore(task1, "task1", 10000, NULL, 1, &htask1, 1);
   BaseType_t r2 = xTaskCreatePinnedToCore(task2, "task2", 10000, NULL, 1, &htask2, 0);
   if (r1 != pdPASS || r2 != pdPASS) fatal("xTaskCreatePinnedToCore() failed");
}

// ── NeoPixel init ─────────────────────────────────────────────────────────────
static void setup_leds()
{
   for (int i = 0; i < NUM_LEDS; i++) {
      numcolors[i] = 1; currcolor[i] = 0; currstep[i] = 0; first[i] = false;
      for (int j = 0; j < MAX_COLORS; j++) { colors[i][j] = 0; steps[i][j] = 1; }
   }

   runner.init();
   for (int i = 0; i < NUM_LEDS; i++) {
      tasks[i] = new Task(500, TASK_FOREVER, &t1_callback);
      if (tasks[i] == NULL) fatal("Task allocation failed in setup_leds()");
      tasks[i]->setId(i);
      runner.addTask(*tasks[i]);
      tasks[i]->enable();
   }

   strip.begin();

   if (!Udp.begin(UDP_PORT)) {
      Serial.printf("setup_leds: Udp.begin(%d) failed – UDP commands disabled\n", UDP_PORT);
      tft.setTextColor(WROVER_ORANGE);
      tft.println("UDP init failed");
   }
   Tcp.begin();
   Serial.printf("setup_leds: TCP listening on port %d\n", UDP_PORT);
}

// ── NVS zone config persistence ───────────────────────────────────────────────
// Keys used:
//   "saved"      uint8  – 1 if a config has been saved, else absent/0
//   "nz"         int32  – number of zones
//   "id0".."id14"        – zone IDs
//   "co0".."co14"        – zone codes
//   "ac0".."ac14"        – zone active flags (uint8 0/1)
//   "ts"                 – save timestamp string

static void prefs_save()
{
   xSemaphoreTake(zoneLock, portMAX_DELAY);
   int zc = numZones;
   Zone snap[MAX_ZONES];
   for (int i = 0; i < zc; i++) snap[i] = zones[i];
   xSemaphoreGive(zoneLock);

   prefs.begin("walert", false);  // read-write
   prefs.putInt("nz", zc);
   char key[8];
   for (int i = 0; i < zc; i++) {
      snprintf(key, sizeof(key), "id%d", i);  prefs.putString(key, snap[i].id);
      snprintf(key, sizeof(key), "co%d", i);  prefs.putString(key, snap[i].code);
      snprintf(key, sizeof(key), "ac%d", i);  prefs.putUChar(key, snap[i].active ? 1 : 0);
      snprintf(key, sizeof(key), "ty%d", i);  prefs.putUChar(key, (uint8_t)snap[i].type);
      snprintf(key, sizeof(key), "la%d", i);  prefs.putString(key, snap[i].lat);
      snprintf(key, sizeof(key), "ln%d", i);  prefs.putString(key, snap[i].lon);
   }
   // Timestamp
   struct tm ti;
   if (getLocalTime(&ti)) {
      strftime(savedAt, sizeof(savedAt), "%d %b %Y %H:%M:%S", &ti);
   } else {
      snprintf(savedAt, sizeof(savedAt), "uptime %lu s", millis() / 1000);
   }
   prefs.putString("ts", savedAt);
   prefs.putUChar("saved", 1);
   prefs.end();
   Serial.printf("prefs_save: saved %d zones at %s\n", zc, savedAt);
}

// Returns true if a saved config was found and loaded, false if none exists.
static bool prefs_load()
{
   prefs.begin("walert", true);  // read-only
   if (!prefs.isKey("saved") || prefs.getUChar("saved", 0) == 0) {
      prefs.end();
      Serial.println("prefs_load: no saved config found");
      return false;
   }
   int zc = prefs.getInt("nz", 0);
   if (zc < 0 || zc > MAX_ZONES) {
      prefs.end();
      Serial.printf("prefs_load: bad zone count %d, ignoring saved config\n", zc);
      return false;
   }
   // Read timestamp
   String ts = prefs.getString("ts", "");
   strncpy(savedAt, ts.c_str(), sizeof(savedAt) - 1);
   savedAt[sizeof(savedAt) - 1] = '\0';

   char key[8];
   numZones = 0;
   for (int i = 0; i < zc; i++) {
      snprintf(key, sizeof(key), "id%d", i);
      String id = prefs.getString(key, "");
      snprintf(key, sizeof(key), "co%d", i);
      String co = prefs.getString(key, "");
      snprintf(key, sizeof(key), "ac%d", i);
      uint8_t ac = prefs.getUChar(key, 1);
      snprintf(key, sizeof(key), "ty%d", i);
      uint8_t ty = prefs.getUChar(key, 0);
      snprintf(key, sizeof(key), "la%d", i);
      String la = prefs.getString(key, "");
      snprintf(key, sizeof(key), "ln%d", i);
      String ln = prefs.getString(key, "");
      if (id.length() == 0) continue;  // skip corrupted entry
      strncpy(zones[i].id,   id.c_str(), ZONE_ID_LEN   - 1);
      strncpy(zones[i].code, co.c_str(), ZONE_CODE_LEN - 1);
      zones[i].id[ZONE_ID_LEN   - 1] = '\0';
      zones[i].code[ZONE_CODE_LEN - 1] = '\0';
      zones[i].active = (ac != 0);
      zones[i].type   = (ty == 1) ? ZT_LATLON : ZT_SAME;
      strncpy(zones[i].lat, la.c_str(), LAT_LEN - 1); zones[i].lat[LAT_LEN - 1] = '\0';
      strncpy(zones[i].lon, ln.c_str(), LON_LEN - 1); zones[i].lon[LON_LEN - 1] = '\0';
      numZones++;
   }
   prefs.end();
   Serial.printf("prefs_load: loaded %d zones (saved %s)\n", numZones, savedAt);
   return true;
}

static void prefs_clear()
{
   prefs.begin("walert", false);
   prefs.clear();
   prefs.end();
   savedAt[0] = '\0';
   Serial.println("prefs_clear: saved config erased");
}

// Read saved zone IDs from NVS without touching runtime state.
// ids_out: array of MAX_ZONES char[ZONE_ID_LEN] buffers.
// Returns number of zones in saved config, or 0 if none saved.
static int prefs_read_saved_ids(char ids_out[][ZONE_ID_LEN])
{
   prefs.begin("walert", true);
   if (!prefs.isKey("saved") || prefs.getUChar("saved", 0) == 0) {
      prefs.end();
      return 0;
   }
   int zc = prefs.getInt("nz", 0);
   if (zc < 0 || zc > MAX_ZONES) { prefs.end(); return 0; }
   char key[8];
   for (int i = 0; i < zc; i++) {
      snprintf(key, sizeof(key), "id%d", i);
      String id = prefs.getString(key, "");
      strncpy(ids_out[i], id.c_str(), ZONE_ID_LEN - 1);
      ids_out[i][ZONE_ID_LEN - 1] = '\0';
   }
   prefs.end();
   return zc;
}

// ── Web server ────────────────────────────────────────────────────────────────
static void setup_webserver()
{
   // ── GET /events  →  SSE stream for display auto-reload ───────────────────
   events.onConnect([](AsyncEventSourceClient *client) {
      // Send a "connected" event so the browser knows the stream is live
      client->send("connected", "status", millis(), 3000);
   });
   server.addHandler(&events);

   // ── GET /display ──────────────────────────────────────────────────────────
   server.on("/display", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      if (html_page == NULL || html_page[0] == '\0')
         request->send(503, "text/plain", "Display not ready yet – try again shortly");
      else
         request->send(200, "text/html", html_page);
   });

   // ── GET /areas  →  zone status index; links to /area?num=N for raw JSON ────
   // NOTE: Raw JSON is NOT embedded here to avoid buffer overflow.
   // Each zone's content[] can be up to 100KB; with 15 zones that would
   // require 1.5MB in scratch_page (150KB). Instead we show a status table
   // and link to /area?num=N which streams content[] directly.
   server.on("/areas", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int  zc = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < zc; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      memset(scratch_page, 0, SCRATCH_BUF);
      scratch_nav("Areas");

      scratch_appendf(
         "<div class='page'>"
         "<div class='page-title'><span class='icon'>&#x1F4E1;</span>Zone Data</div>"
         "<div class='page-subtitle'>Fetch status and raw NWS JSON viewer &mdash; %s</div>",
         getFormattedLocalDateTime().c_str()
      );

      if (zc == 0) {
         scratch_appendf(
            "<div class='card'><div class='alert-banner alert-info'>"
            "No zones configured. Visit <a href='/config'>Config</a> to add zones."
            "</div></div>"
         );
      } else {
         scratch_appendf(
            "<div class='card'>"
            "<div class='card-title'>Zone Raw Data</div>"
            "<table class='zone-list'>"
            "<thead><tr>"
            "<th>#</th><th>Zone ID / Location</th><th>Label</th><th>Type</th>"
            "<th>Alerts</th><th>Size</th><th>Raw JSON</th>"
            "</tr></thead><tbody>"
         );

         for (int i = 0; i < zc; i++) {
            bool zact = snap[i].active;
            size_t clen = strlen(content[i]);

            // Type cell
            char typeCell[320];
            if (snap[i].type == ZT_LATLON) {
               snprintf(typeCell, sizeof(typeCell),
                  "<span style='color:var(--blue);font-size:11px;font-weight:600;"
                  "background:#3b82f611;border:1px solid var(--blue);"
                  "border-radius:3px;padding:1px 5px'>&#x1F4CD; Lat/Lon</span>"
                  "<br><span style='font-family:monospace;font-size:11px;"
                  "color:var(--text-muted)'>%s, %s</span>",
                  snap[i].lat, snap[i].lon);
            } else {
               snprintf(typeCell, sizeof(typeCell),
                  "<span style='color:var(--accent);font-size:11px;font-weight:600;"
                  "background:#f5c40011;border:1px solid var(--accent);"
                  "border-radius:3px;padding:1px 5px'>&#x1F4EF; SAME</span>");
            }

            // Alerts cell
            char alertCell[48];
            if (!zact) {
               snprintf(alertCell, sizeof(alertCell),
                  "<span style='color:var(--text-muted)'>-</span>");
            } else if (!zone_fetched[i]) {
               snprintf(alertCell, sizeof(alertCell),
                  "<span style='color:var(--text-muted);font-style:italic'>pending</span>");
            } else if (zone_alert_count[i] == 0) {
               snprintf(alertCell, sizeof(alertCell),
                  "<span style='color:var(--text-muted)'>None</span>");
            } else {
               snprintf(alertCell, sizeof(alertCell),
                  "<span style='color:var(--yellow);font-weight:700'>%d</span>",
                  zone_alert_count[i]);
            }

            // Size cell
            char sizeCell[24];
            if (!zact || clen == 0)
               snprintf(sizeCell, sizeof(sizeCell), "<span style='color:var(--text-muted)'>-</span>");
            else
               snprintf(sizeCell, sizeof(sizeCell), "%lu B", (unsigned long)clen);

            // View link
            char viewCell[128];
            if (!zact) {
               snprintf(viewCell, sizeof(viewCell),
                  "<span style='color:var(--text-muted);font-size:12px'>inactive</span>");
            } else if (clen == 0) {
               snprintf(viewCell, sizeof(viewCell),
                  "<span style='color:var(--text-muted);font-size:12px'>no data yet</span>");
            } else {
               snprintf(viewCell, sizeof(viewCell),
                  "<a href='/area?num=%d' target='_blank'"
                  " style='font-size:12px;font-weight:600'>"
                  "&#x1F4C4; View JSON</a>", i);
            }

            scratch_appendf(
               "<tr style='%s'>"
               "<td class='zone-idx'>%d</td>"
               "<td style='color:%s;font-family:monospace;font-weight:600'>%s</td>"
               "<td style='color:%s;font-family:monospace'>%s</td>"
               "<td>%s</td>"
               "<td>%s</td>"
               "<td style='font-family:monospace;font-size:12px;color:var(--text-muted)'>%s</td>"
               "<td>%s</td>"
               "</tr>",
               zact ? "" : "opacity:0.5",
               i,
               zact ? "var(--accent)" : "var(--text-muted)", snap[i].id,
               zact ? "var(--green)"  : "var(--text-muted)", snap[i].code,
               typeCell, alertCell, sizeCell, viewCell
            );
         }

         scratch_appendf(
            "</tbody></table>"
            "<div class='help-text' style='margin-top:10px'>"
            "&#x1F4C4; View JSON opens the raw NWS response in a new tab. "
            "Timing and fetch status are on the "
            "<a href='/stats'>Stats</a> page."
            "</div></div>"
         );
      }

      scratch_footer();
      request->send(200, "text/html", scratch_page);
   });

   // ── GET /area?num=N  →  raw JSON viewer for zone N ─────────────────────────
   // Streams content[] directly – no scratch_page, no size limit, no escaping loop.
   // Opens in a new tab from /areas; also usable as a plain JSON API endpoint.
   server.on("/area", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      const AsyncWebParameter *n = request->getParam("num");
      if (!n) { request->send(400, "text/plain", "Missing num parameter"); return; }
      int idx = n->value().toInt();

      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int zc = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < zc; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      if (idx < 0 || idx >= zc) {
         request->send(400, "text/plain", "num out of range");
         return;
      }

      // If client accepts JSON (API usage), send raw content directly
      // Otherwise wrap in a minimal styled HTML page for browser viewing
      String accept = "";
      if (request->hasHeader("Accept"))
         accept = request->getHeader("Accept")->value();

      if (accept.indexOf("application/json") >= 0 ||
          accept.indexOf("text/plain") >= 0) {
         // Raw JSON for API / curl usage
         request->send(200, "application/json", content[idx]);
         return;
      }

      // Browser view: serve a self-contained HTML page that displays the JSON.
      // Build it into scratch_page -- the HTML framing is tiny (~2KB),
      // the JSON itself is injected via a JS string to avoid server-side escaping.
      // We use JSON.stringify round-trip in the browser for pretty-printing.
      memset(scratch_page, 0, SCRATCH_BUF);

      scratch_appendf(
         "<!DOCTYPE html><html lang='en'><head>"
         "<meta charset='UTF-8'>"
         "<meta name='viewport' content='width=device-width,initial-scale=1'>"
         "<title>Zone %s &mdash; Raw JSON</title>"
         "%s"
         "</head><body>",
         snap[idx].id, SHARED_CSS
      );

      // Nav bar (no active tab -- this is a detail sub-page)
      scratch_appendf(
         "<nav>"
         "<div class='nav-brand'><span>&#x26A1; WeatherAlert</span></div>"
         "<div class='nav-links'>"
         "<a href='/display'><span class='icon'>&#x1F4CB;</span>Display</a>"
         "<a href='/stats'><span class='icon'>&#x1F4CA;</span>Stats</a>"
         "<a href='/desc'><span class='icon'>&#x1F4DC;</span>Detail</a>"
         "<a href='/areas' class='active'><span class='icon'>&#x1F4E1;</span>Areas</a>"
         "<a href='/config'><span class='icon'>&#x2699;&#xFE0F;</span>Config</a>"
         "</div></nav>"
      );

      // Page header + status
      const char *statusStr;
      char statusBuf[64];
      if (!snap[idx].active) {
         statusStr = "<span style='color:var(--text-muted)'>&#x25CB; Inactive</span>";
      } else if (!zone_fetched[idx]) {
         statusStr = "<span style='color:var(--text-muted)'>Pending first fetch</span>";
      } else if (zone_http_code[idx] == 200) {
         snprintf(statusBuf, sizeof(statusBuf),
            "<span style='color:var(--green)'>&#x2713; HTTP 200 &mdash; %d alert%s</span>",
            zone_alert_count[idx], zone_alert_count[idx] == 1 ? "" : "s");
         statusStr = statusBuf;
      } else {
         snprintf(statusBuf, sizeof(statusBuf),
            "<span style='color:var(--red)'>&#x2717; HTTP %d</span>", zone_http_code[idx]);
         statusStr = statusBuf;
      }

      size_t clen = strlen(content[idx]);
      scratch_appendf(
         "<div class='page'>"
         "<div class='page-title'>"
         "<span class='icon'>&#x1F4C4;</span>"
         "<span style='color:var(--accent)'>%s</span>"
         " &mdash; <span style='color:var(--green)'>%s</span>"
         "</div>"
         "<div class='page-subtitle'>%s"
         " &nbsp;|&nbsp; %lu bytes"
         " &nbsp;|&nbsp; <a href='/area?num=%d' download='%s.json'"
         " style='color:var(--accent)'>&#x2B07; Download JSON</a>"
         " &nbsp;|&nbsp; <a href='/stats'"
         " style='color:var(--text-muted)'>Timing &amp; stats &#x2192;</a>"
         "</div>",
         snap[idx].code, snap[idx].id,
         statusStr,
         (unsigned long)clen,
         idx, snap[idx].id
      );



      // Inject the raw JSON into the page via a <script> block.
      // The browser's JS parses and pretty-prints it -- zero server-side escaping.
      // content[idx] is valid JSON so embedding it directly in a JS variable is safe.
      scratch_appendf(
         "<div class='card' style='padding:0'>"
         "<div style='display:flex;justify-content:space-between;align-items:center;"
         "padding:12px 16px;border-bottom:1px solid var(--border)'>"
         "<span class='card-title' style='margin:0;border:none;padding:0'>Raw JSON</span>"
         "<button id='cpbtn' onclick='copyJson()' class='btn btn-secondary btn-sm'>&#x1F4CB; Copy</button>"
         "</div>"
         "<pre id='jv' style='white-space:pre-wrap;word-break:break-all;"
         "font-family:monospace;font-size:11px;color:var(--text);"
         "background:#111;margin:0;padding:16px;max-height:75vh;overflow-y:auto'>"
         "Loading...</pre>"
         "</div>"
         "<div class='footer-bar'>"
         "<span>&#x2190; <a href='/areas'>Back to Areas</a></span>"
         "</div>"
         "</div>"
      );

      // Script: fetch raw JSON from same URL with Accept: application/json,
      // pretty-print it, and wire up the copy button.
      // This avoids embedding the JSON in the HTML entirely -- the browser
      // makes a second request for the data, which the /area handler serves
      // as raw application/json. No server-side escaping, no size limit.
      scratch_appendf(
         "<script>"
         "fetch('/area?num=%d',{headers:{'Accept':'application/json'}})"
         ".then(r=>r.text())"
         ".then(t=>{"
           "try{document.getElementById('jv').textContent="
             "JSON.stringify(JSON.parse(t),null,2);}"
           "catch(e){document.getElementById('jv').textContent=t;}"
         "})"
         ".catch(e=>{document.getElementById('jv').textContent='Load error: '+e;});"
         "function copyJson(){"
           "var t=document.getElementById('jv').textContent;"
           "if(navigator.clipboard&&window.isSecureContext){"
             "navigator.clipboard.writeText(t)"
             ".then(function(){var b=document.getElementById('cpbtn');"
               "b.textContent='Copied!';"
               "setTimeout(function(){b.textContent='Copy';},2000);})"
             ".catch(function(){fallbackCopy(t);});"
           "}else{fallbackCopy(t);}"
         "}"
         "function fallbackCopy(t){"
           "var ta=document.createElement('textarea');"
           "ta.value=t;"
           "ta.style.position='fixed';"
           "ta.style.opacity='0';"
           "document.body.appendChild(ta);"
           "ta.focus();ta.select();"
           "document.execCommand('copy');"
           "document.body.removeChild(ta);"
           "var b=document.getElementById('cpbtn');"
           "b.textContent='Copied!';"
           "setTimeout(function(){b.textContent='Copy';},2000);"
         "}"
         "</script>"
         "</body></html>",
         idx
      );

      request->send(200, "text/html", scratch_page);
   });




   // ── GET /desc ─────────────────────────────────────────────────────────────
   // Renders the combined alert detail text as a styled HTML page.
   server.on("/desc", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      memset(scratch_page, 0, SCRATCH_BUF);
      scratch_nav("Detail", ALERT_CYCLE_MS / 1000);
      scratch_appendf(
         "<div class='page'>"
         "<div class='page-title'><span class='icon'>&#x1F4DC;</span>Alert Detail</div>"
         "<div class='page-subtitle'>Full text of all active alerts &mdash; %s</div>",
         getFormattedLocalDateTime().c_str()
      );

      // Parse desc line-by-line and render into cards per zone
      // Sections are delimited by "######################################" lines
      // Zone header lines follow immediately after
      // "---..." lines are alert separators; "$$$$$" is end-of-data

      // Take a zone snapshot for labels
      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int zc = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < zc; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      if (desc == NULL || desc[0] == '\0') {
         scratch_appendf("<div class='card'><div class='alert-banner alert-info'>No alert detail available yet. Data loads within %d seconds of boot.</div></div>", ALERT_CYCLE_MS / 1000);
      } else {
         // Walk the desc buffer character by character, splitting at \n
         // State machine: ZONE_HDR_PENDING -> IN_ZONE -> SEPARATOR -> done
         enum { S_START, S_ZONE_ID, S_IN_ALERT, S_DONE } state = S_START;
         bool cardOpen = false;
         bool preOpen  = false;

         // Work on a copy so we can strtok it safely
         // desc can be up to DESC_BUF bytes; we need a copy but can't stack-alloc that.
         // Instead, walk with strstr/memchr without modifying desc.
         const char *p   = desc;
         const char *end = desc + strlen(desc);

         while (p < end && state != S_DONE) {
            // Find end of this line
            const char *nl = (const char *)memchr(p, '\n', end - p);
            size_t linelen = nl ? (size_t)(nl - p) : (size_t)(end - p);

            // Copy line into a local buffer for inspection (cap at 300 chars)
            char line[301];
            size_t copy = linelen < 300 ? linelen : 300;
            memcpy(line, p, copy);
            line[copy] = '\0';

            if (strncmp(line, "######################################", 30) == 0) {
               // Close any open card
               if (preOpen)  { scratch_appendf("</pre></div>"); preOpen = false; }
               if (cardOpen) { scratch_appendf("</div>"); cardOpen = false; }
               state = S_ZONE_ID;
            } else if (state == S_ZONE_ID && strncmp(line, "######", 6) != 0) {
               // This line is the zone ID
               // Find matching label
               const char *zcode = "???";
               for (int zi = 0; zi < zc; zi++) {
                  if (strcmp(snap[zi].id, line) == 0) { zcode = snap[zi].code; break; }
               }
               scratch_appendf(
                  "<div class='card'>"
                  "<div class='card-title'>"
                  "<span style='color:var(--accent)'>%s</span>",
                  zcode
               );
               // For lat/lon zones show coordinates, for SAME zones show the ID
               bool foundLatLon = false;
               for (int zi2 = 0; zi2 < zc; zi2++) {
                  if (strcmp(snap[zi2].id, line) == 0 && snap[zi2].type == ZT_LATLON) {
                     scratch_appendf(
                        " &nbsp;<span style='font-size:11px;font-weight:400;"
                        "color:var(--blue)'>&#x1F4CD; %s, %s</span>",
                        snap[zi2].lat, snap[zi2].lon);
                     foundLatLon = true;
                     break;
                  }
               }
               if (!foundLatLon) {
                  scratch_appendf(
                     " &mdash; <span style='color:var(--green)'>%s</span>",
                     line);
               }
               scratch_appendf("</div>");
               cardOpen = true;
               state = S_IN_ALERT;
            } else if (state == S_IN_ALERT) {
               if (strncmp(line, "$$$$$", 5) == 0) {
                  if (preOpen)  { scratch_appendf("</pre></div>"); preOpen = false; }
                  state = S_DONE;
               } else if (strncmp(line, "---", 3) == 0) {
                  // Alert separator – close current pre block
                  if (preOpen) { scratch_appendf("</pre>"); preOpen = false; }
                  scratch_appendf("<hr style='border-color:var(--border);margin:8px 0'>");
               } else {
                  // Regular alert text line
                  if (!preOpen) {
                     scratch_appendf("<pre style='white-space:pre-wrap;font-family:monospace;"
                                  "font-size:12px;color:var(--text);margin:0;line-height:1.5'>");
                     preOpen = true;
                  }
                  // HTML-escape the line (basic: replace < > &)
                  for (size_t ci = 0; ci < copy; ci++) {
                     char c = line[ci];
                     if      (c == '<') scratch_appendf("&lt;");
                     else if (c == '>') scratch_appendf("&gt;");
                     else if (c == '&') scratch_appendf("&amp;");
                     else               scratch_appendf("%c", c);
                  }
                  scratch_appendf("\n");
               }
            }

            p = nl ? nl + 1 : end;
         }

         // Close any still-open card
         if (preOpen)  scratch_appendf("</pre>");
         if (cardOpen) scratch_appendf("</div>");

         if (state == S_START) {
            scratch_appendf("<div class='card'><div class='alert-banner alert-info'>No alert detail available yet.</div></div>");
         }
      }

      scratch_footer();
      request->send(200, "text/html", scratch_page);
   });

   // ── GET /stats ────────────────────────────────────────────────────────────
   server.on("/stats", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      memset(scratch_page, 0, SCRATCH_BUF);
      scratch_nav("Stats", 10);
      scratch_appendf(
         "<div class='page'>"
         "<div class='page-title'><span class='icon'>&#x1F4CA;</span>Runtime Statistics</div>"
         "<div class='page-subtitle'>Live counters &mdash; %s</div>",
         getFormattedLocalDateTime().c_str()
      );

      // stat boxes
      scratch_appendf(
         "<div class='stats-grid'>"
         "<div class='stat-box'><div class='stat-label'>Uptime</div><div class='stat-value'>%lu<span class='stat-unit'>s</span></div></div>"
         "<div class='stat-box'><div class='stat-label'>WiFi Connects</div><div class='stat-value'>%lu</div></div>"
         "<div class='stat-box'><div class='stat-label'>HTTP Errors</div><div class='stat-value'>%lu</div></div>"
         "<div class='stat-box'><div class='stat-label'>Reboots</div><div class='stat-value'>%u</div></div>"
         "<div class='stat-box'><div class='stat-label'>Restarts</div><div class='stat-value'>%u</div></div>"
         "<div class='stat-box'><div class='stat-label'>Free Heap</div><div class='stat-value'>%u<span class='stat-unit'>B</span></div></div>"
         "<div class='stat-box'><div class='stat-label'>Free PSRAM</div><div class='stat-value'>%u<span class='stat-unit'>B</span></div></div>",
         millis() / 1000, connects, badhttp, reboots, restarts,
         esp_get_free_heap_size(), ESP.getFreePsram()
      );

      scratch_appendf(
         "<div class='stat-box'><div class='stat-label'>Stack task1</div><div class='stat-value'>%u<span class='stat-unit'>B</span></div></div>"
         "<div class='stat-box'><div class='stat-label'>Stack task2</div><div class='stat-value'>%u<span class='stat-unit'>B</span></div></div>"
         "</div>",
         uxTaskGetStackHighWaterMark(htask1),
         uxTaskGetStackHighWaterMark(htask2)
      );

      // zone timing table
      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int zc = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < zc; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      scratch_appendf(
         "<div class='card'>"
         "<div class='card-title'>Zone Fetch Status</div>"
         "<table class='timing-table'>"
         "<thead><tr><th>#</th><th>Zone ID</th><th>Label</th><th>Status</th><th>Alerts</th><th>Size (B)</th><th>Load (ms)</th><th>Parse (ms)</th></tr></thead>"
         "<tbody>"
      );

      for (int i = 0; i < zc; i++) {
         bool zact = snap[i].active;
         char statusCell[128];
         if (!zact) {
            snprintf(statusCell, sizeof(statusCell),
               "<span style='color:var(--text-muted);font-style:italic'>"
               "&#x25CB; Inactive</span>");
         } else if (!zone_fetched[i]) {
            snprintf(statusCell, sizeof(statusCell),
               "<span style='color:var(--text-muted);font-style:italic'>Pending</span>");
         } else if (zone_http_code[i] == 200) {
            snprintf(statusCell, sizeof(statusCell),
               "<span style='color:var(--green);font-weight:600'>&#x2713; OK (200)</span>");
         } else if (zone_http_code[i] == 0) {
            snprintf(statusCell, sizeof(statusCell),
               "<span style='color:var(--orange)'>&#x26A0; Conn failed</span>");
         } else {
            snprintf(statusCell, sizeof(statusCell),
               "<span style='color:var(--red)'>&#x2717; HTTP %d</span>", zone_http_code[i]);
         }
         char alertCell[64];
         if (!zact || !zone_fetched[i] || zone_http_code[i] != 200) {
            snprintf(alertCell, sizeof(alertCell),
               "<span style='color:var(--text-muted)'>-</span>");
         } else if (zone_alert_count[i] == 0) {
            snprintf(alertCell, sizeof(alertCell),
               "<span style='color:var(--text-muted)'>None</span>");
         } else {
            snprintf(alertCell, sizeof(alertCell),
               "<span style='color:var(--yellow);font-weight:700'>%d</span>",
               zone_alert_count[i]);
         }
         const char *idColor   = zact ? "var(--accent)"    : "var(--text-muted)";
         const char *codeColor = zact ? "var(--green)"     : "var(--text-muted)";
         const char *rowStyle  = zact ? ""                 : "opacity:0.5";
         if (zact) {
            // Only show timing when all three timestamps are set
            // Use != 0 not > to handle same-millisecond completion.
            // times1 entries stay 0 until first set (global array init).
            bool hasLoad  = zone_fetched[i] && times1[i][1] != 0;
            bool hasParse = zone_fetched[i] && times1[i][2] != 0;
            char loadStr[20], parseStr[20];
            if (hasLoad)  snprintf(loadStr,  sizeof(loadStr),  "%lu",
                                  times1[i][1] - times1[i][0]);
            else          snprintf(loadStr,  sizeof(loadStr),  "-");
            if (hasParse) snprintf(parseStr, sizeof(parseStr), "%lu",
                                  times1[i][2] - times1[i][1]);
            else          snprintf(parseStr, sizeof(parseStr), "-");
            scratch_appendf(
               "<tr style='%s'>"
               "<td style='color:var(--text-muted)'>%d</td>"
               "<td style='color:%s'>%s</td>"
               "<td style='color:%s'>%s</td>"
               "<td>%s</td><td>%s</td>"
               "<td style='font-family:monospace'>%lu</td>"
               "<td style='font-family:monospace'>%s</td>"
               "<td style='font-family:monospace'>%s</td>"
               "</tr>",
               rowStyle, i, idColor, snap[i].id, codeColor, snap[i].code,
               statusCell, alertCell,
               (unsigned long)strlen(content[i]),
               loadStr, parseStr
            );
         } else {
            scratch_appendf(
               "<tr style='%s'>"
               "<td style='color:var(--text-muted)'>%d</td>"
               "<td style='color:%s'>%s</td>"
               "<td style='color:%s'>%s</td>"
               "<td>%s</td><td>%s</td>"
               "<td style='color:var(--text-muted)'>-</td>"
               "<td style='color:var(--text-muted)'>-</td>"
               "<td style='color:var(--text-muted)'>-</td>"
               "</tr>",
               rowStyle, i, idColor, snap[i].id, codeColor, snap[i].code,
               statusCell, alertCell
            );
         }
      }


      scratch_appendf(
         "</tbody></table></div>"
         "<div class='card'>"
         "<div class='card-title'>Buffer Utilisation</div>"
         "<table class='timing-table'><thead><tr><th>Buffer</th><th>Used (bytes)</th><th>Max (bytes)</th></tr></thead><tbody>"
         "<tr><td>desc</td><td>%lu</td><td>%d</td></tr>"
         "<tr><td>html_page</td><td>%lu</td><td>%d</td></tr>"
         "</tbody></table></div>",
         (unsigned long)strlen(desc), DESC_BUF,
         (unsigned long)strlen(html_page), HTML_BUF
      );

      scratch_appendf(
         "<div class='card'>"
         "<div class='card-title'>Actions</div>"
         "<a href='/flush' class='btn btn-danger' onclick=\"return confirm('Reset all counters?')\">&#x1F5D1; Reset Statistics</a>"
         "</div>"
      );

      scratch_footer();
      request->send(200, "text/html", scratch_page);
   });

   // ── GET /flush ────────────────────────────────────────────────────────────
   server.on("/flush", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      reboots  = 1; restarts = 0; connects = 1; badhttp = 0;
      EEPROM.write(0, reboots); EEPROM.write(1, restarts); EEPROM.commit();
      request->redirect("/stats");
   });

   // ── GET /config ───────────────────────────────────────────────────────────
   server.on("/config", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      const char *msg     = "";
      const char *msgType = "";

      if (request->hasParam("added"))   { msg = "Zone added successfully."; msgType = "success"; }
      else if (request->hasParam("exists"))  { msg = "Zone ID already exists in the list."; msgType = "error"; }
      else if (request->hasParam("full"))    { msg = "Maximum of 15 zones already configured."; msgType = "error"; }
      else if (request->hasParam("deleted")) { msg = "Zone removed successfully."; msgType = "success"; }
      else if (request->hasParam("enabled")) { msg = "Zone enabled &mdash; will be fetched on next cycle."; msgType = "success"; }
      else if (request->hasParam("disabled")){ msg = "Zone disabled &mdash; will be skipped on next cycle."; msgType = "info"; }
      else if (request->hasParam("saved"))    { msg = "Configuration saved to flash. Will be restored on next boot."; msgType = "success"; }
      else if (request->hasParam("cleared"))  { msg = "Saved configuration cleared. Compiled-in defaults will be used on next boot."; msgType = "info"; }
      else if (request->hasParam("restored")) { msg = "Saved configuration restored. Running zones now match the saved flash configuration."; msgType = "success"; }
      else if (request->hasParam("nosavedrestore")) { msg = "No saved configuration found &mdash; nothing to restore."; msgType = "error"; }
      else if (request->hasParam("invalid"))  { msg = "Invalid input. For SAME zones: ID must be 2&ndash;15 alphanumeric chars, label 1&ndash;7 chars. For Lat/Lon zones: latitude &minus;90..90, longitude &minus;180..180, label 1&ndash;7 chars."; msgType = "error"; }

      xSemaphoreTake(zoneLock, portMAX_DELAY);
      int  zc = numZones;
      Zone snap[MAX_ZONES];
      for (int i = 0; i < zc; i++) snap[i] = zones[i];
      xSemaphoreGive(zoneLock);

      memset(scratch_page, 0, SCRATCH_BUF);
      scratch_nav("Config");

      scratch_appendf(
         "<div class='page'>"
         "<div class='page-title'><span class='icon'>&#x2699;&#xFE0F;</span>Zone Configuration</div>"
         "<div class='page-subtitle'>Manage monitored alert areas &mdash; NWS SAME codes or geographic Lat/Lon points. Boot defaults always load on restart.</div>"
      );

      if (*msg) scratch_appendf("<div class='alert-banner alert-%s'>%s</div>", msgType, msg);

      // Count active zones for display
      int activeCount = 0;
      for (int i = 0; i < zc; i++) if (snap[i].active) activeCount++;

      // Read saved and default zone IDs for per-row indicators
      char savedIds[MAX_ZONES][ZONE_ID_LEN];
      int  savedCount = prefs_read_saved_ids(savedIds);

      // Zone list card
      bool atMax = (zc >= MAX_ZONES);
      scratch_appendf(
         "<div class='card'>"
         "<div class='card-title'>Configured Zones</div>"
         "<div class='zone-count'>"
         "<span class='num'>%d</span> zones loaded &nbsp;&mdash;&nbsp; "
         "<span class='num' style='color:var(--green)'>%d</span> active &nbsp;&mdash;&nbsp; "
         "<span class='num' style='color:var(--text-muted)'>%d</span> inactive%s"
         "</div>"
         "<table class='zone-list'>"
         "<thead><tr><th>#</th><th>Zone ID / Location</th><th>Label</th><th>Type</th><th>Status</th>"
         "<th title='Whether this zone is in the compiled-in default list'>Default</th>"
         "<th title='Whether this zone is in the last saved flash configuration'>Saved</th>"
         "<th>Actions</th></tr></thead>"
         "<tbody>",
         zc, activeCount, zc - activeCount,
         atMax ? " &nbsp;<span class='max-warn'>&#x26A0; Maximum reached</span>" : ""
      );

      if (zc == 0) {
         scratch_appendf("<tr><td colspan='8' style='color:var(--text-muted);font-style:italic;text-align:center;padding:16px'>No zones configured</td></tr>");
      }
      for (int i = 0; i < zc; i++) {
         bool zact = snap[i].active;

         // Check if this zone ID is in the compiled-in defaults
         bool inDefault = false;
         for (int d = 0; d < DEFAULT_NUM_ZONES; d++) {
            if (strcasecmp(snap[i].id, DEFAULT_ZONE_IDS[d]) == 0) { inDefault = true; break; }
         }

         // Check if this zone ID is in the saved NVS config
         bool inSaved = false;
         for (int s = 0; s < savedCount; s++) {
            if (strcasecmp(snap[i].id, savedIds[s]) == 0) { inSaved = true; break; }
         }

         // Status badge
         const char *statusBadge = zact
            ? "<span style='display:inline-flex;align-items:center;gap:4px;padding:3px 10px;"
              "border-radius:4px;font-size:12px;font-weight:600;"
              "background:#22c55e22;color:var(--green);border:1px solid var(--green)'>"
              "&#x25CF; Active</span>"
            : "<span style='display:inline-flex;align-items:center;gap:4px;padding:3px 10px;"
              "border-radius:4px;font-size:12px;font-weight:600;"
              "background:#44444422;color:var(--text-muted);border:1px solid #444'>"
              "&#x25CB; Inactive</span>";

         // Default / Saved indicator cells
         const char *defaultCell = inDefault
            ? "<span style='color:var(--accent);font-size:12px;font-weight:600'" 
              " title='Included in compiled-in defaults'>&#x2713; Yes</span>"
            : "<span style='color:var(--text-muted);font-size:12px'" 
              " title='Not in compiled-in defaults'>&#x2014;</span>";

         const char *savedCell;
         if (savedCount == 0) {
            savedCell = "<span style='color:var(--text-muted);font-size:12px'" 
                        " title='No saved configuration exists'>none</span>";
         } else if (inSaved) {
            savedCell = "<span style='color:var(--blue);font-size:12px;font-weight:600'" 
                        " title='Included in saved flash configuration'>&#x2713; Yes</span>";
         } else {
            savedCell = "<span style='color:var(--text-muted);font-size:12px'" 
                        " title='Not in saved flash configuration'>&#x2014;</span>";
         }

         // Zone type cell
         char typeCell[320];
         if (snap[i].type == ZT_LATLON) {
            snprintf(typeCell, sizeof(typeCell),
               "<span style='color:var(--blue);font-size:11px;font-weight:600;"
               "background:#3b82f611;border:1px solid var(--blue);"
               "border-radius:3px;padding:1px 5px'>&#x1F4CD; Lat/Lon</span>"
               "<br><span style='font-family:monospace;font-size:10px;"
               "color:var(--text-muted)'>%s, %s</span>",
               snap[i].lat, snap[i].lon);
         } else {
            snprintf(typeCell, sizeof(typeCell),
               "<span style='color:var(--accent);font-size:11px;font-weight:600;"
               "background:#f5c40011;border:1px solid var(--accent);"
               "border-radius:3px;padding:1px 5px'>&#x1F4EF; SAME</span>");
         }

         scratch_appendf(
            "<tr style='%s'>"
            "<td class='zone-idx'>%d</td>"
            "<td class='zone-id' style='%s'>%s</td>"
            "<td class='zone-code' style='%s'>%s</td>"
            "<td>%s</td>"
            "<td>%s</td>"
            "<td style='text-align:center'>%s</td>"
            "<td style='text-align:center'>%s</td>"
            "<td style='display:flex;gap:6px;flex-wrap:wrap'>"
              "<form method='POST' action='/config/toggle' style='display:inline'>"
                "<input type='hidden' name='idx' value='%d'>"
                "<button type='submit' class='btn btn-sm' style='%s'>"
                "%s"
                "</button>"
              "</form>"
              "<form method='POST' action='/config/delete' style='display:inline'"
              " onsubmit=\"return confirm('Remove zone %s?')\">"
                "<input type='hidden' name='idx' value='%d'>"
                "<button type='submit' class='btn btn-danger btn-sm'>&#x2715; Remove</button>"
              "</form>"
            "</td>"
            "</tr>",
            zact ? "" : "opacity:0.6",
            i,
            zact ? "" : "color:var(--text-muted)", snap[i].id,
            zact ? "" : "color:var(--text-muted)", snap[i].code,
            typeCell,
            statusBadge,
            defaultCell,
            savedCell,
            i,
            zact ? "background:#44444433;color:var(--text-muted);border:1px solid #555"
                 : "background:#22c55e22;color:var(--green);border:1px solid var(--green)",
            zact ? "&#x23F8; Disable" : "&#x25B6; Enable",
            snap[i].id, i
         );
      }
      scratch_appendf("</tbody></table></div>");

      // Add zone card – tabbed: NWS SAME Code | Lat/Lon
      if (!atMax) {
         scratch_appendf(
            "<div class='card'>"
            "<div class='card-title'>Add Alert Area</div>"
            // Tab bar
            "<div style='display:flex;gap:0;border-bottom:1px solid var(--border);margin-bottom:16px'>"
              "<button onclick=\"showTab('same')\" id='tab-same'"
              " style='padding:8px 18px;background:none;border:none;border-bottom:2px solid var(--accent);"
              "color:var(--accent);font-size:13px;font-weight:600;cursor:pointer;margin-bottom:-1px'>"
              "&#x1F4EF; NWS SAME Code</button>"
              "<button onclick=\"showTab('latlon')\" id='tab-latlon'"
              " style='padding:8px 18px;background:none;border:none;border-bottom:2px solid transparent;"
              "color:var(--text-muted);font-size:13px;font-weight:600;cursor:pointer;margin-bottom:-1px'>"
              "&#x1F4CD; Geographic Lat/Lon</button>"
            "</div>"

            // SAME code form
            "<div id='pane-same'>"
            "<form method='POST' action='/config/add'>"
              "<div class='add-form'>"
                "<div class='form-group'>"
                  "<label class='form-label'>NWS Zone ID</label>"
                  "<input type='text' name='id' placeholder='e.g. NCC183' maxlength='15' required>"
                  "<div class='help-text'>NWS SAME zone code (letters &amp; digits, e.g. NCC183)</div>"
                "</div>"
                "<div class='form-group'>"
                  "<label class='form-label'>Short Label</label>"
                  "<input type='text' name='code' placeholder='e.g. NC W' maxlength='7' required>"
                  "<div class='help-text'>Display label (up to 7 chars)</div>"
                "</div>"
                "<div class='form-group' style='justify-content:flex-end'>"
                  "<button type='submit' class='btn btn-primary'>&#x2B; Add SAME Zone</button>"
                "</div>"
              "</div>"
            "</form>"
            "</div>"

            // Lat/Lon form
            "<div id='pane-latlon' style='display:none'>"
            "<form method='POST' action='/config/addlatlon'>"
              "<div class='add-form'>"
                "<div class='form-group'>"
                  "<label class='form-label'>Latitude</label>"
                  "<input type='text' name='lat' placeholder='e.g. 35.7796' maxlength='11'"
                  " pattern='-?[0-9]{1,2}(\\.[0-9]*)?' required>"
                  "<div class='help-text'>Decimal degrees (&minus;90 to 90)</div>"
                "</div>"
                "<div class='form-group'>"
                  "<label class='form-label'>Longitude</label>"
                  "<input type='text' name='lon' placeholder='e.g. -78.6382' maxlength='12'"
                  " pattern='-?[0-9]{1,3}(\\.[0-9]*)?' required>"
                  "<div class='help-text'>Decimal degrees (&minus;180 to 180)</div>"
                "</div>"
                "<div class='form-group'>"
                  "<label class='form-label'>Short Label</label>"
                  "<input type='text' name='code' placeholder='e.g. RDU' maxlength='7' required>"
                  "<div class='help-text'>Display label (up to 7 chars)</div>"
                "</div>"
                "<div class='form-group' style='justify-content:flex-end'>"
                  "<button type='submit' class='btn btn-primary' style='background:var(--blue)'>"
                  "&#x2B; Add Lat/Lon Zone</button>"
                "</div>"
              "</div>"
              "<div class='help-text' style='margin-top:8px;padding:8px 10px;"
              "background:#3b82f611;border-left:3px solid var(--blue);border-radius:3px'>"
              "&#x2139; NWS <code>/alerts/active?point=lat,lon</code> returns alerts for "
              "the NWS forecast office that covers that geographic point. "
              "Use a coordinate inside your area of interest (e.g. city center)."
              "</div>"
            "</form>"
            "</div>"

            "<script>"
            "function showTab(t){"
              "document.getElementById('pane-same').style.display=t==='same'?'':'none';"
              "document.getElementById('pane-latlon').style.display=t==='latlon'?'':'none';"
              "var ts=document.getElementById('tab-same');"
              "var tl=document.getElementById('tab-latlon');"
              "ts.style.borderBottomColor=t==='same'?'var(--accent)':'transparent';"
              "ts.style.color=t==='same'?'var(--accent)':'var(--text-muted)';"
              "tl.style.borderBottomColor=t==='latlon'?'var(--blue)':'transparent';"
              "tl.style.color=t==='latlon'?'var(--blue)':'var(--text-muted)';"
            "}"
            "</script>"
            "</div>"
         );
      } else {
         scratch_appendf(
            "<div class='card'>"
            "<div class='card-title'>Add Zone</div>"
            "<div class='alert-banner alert-error'>Maximum of %d zones reached. Remove a zone before adding a new one.</div>"
            "</div>",
            MAX_ZONES
         );
      }

      // ── Save configuration card ──────────────────────────────────────────
      scratch_appendf(
         "<div class='card'>"
         "<div class='card-title'>&#x1F4BE; Save Configuration</div>"
      );
      if (savedAt[0]) {
         scratch_appendf(
            "<div class='alert-banner alert-success' style='margin-bottom:14px'>"
            "&#x2713; Saved configuration active &mdash; last saved: <b>%s</b>"
            "</div>",
            savedAt
         );
      } else {
         scratch_appendf(
            "<div class='alert-banner alert-info' style='margin-bottom:14px'>"
            "&#x2139; No saved configuration &mdash; compiled-in defaults will be used on next boot."
            "</div>"
         );
      }
      scratch_appendf(
         "<div style='display:flex;gap:10px;flex-wrap:wrap;align-items:center'>"
           "<form method='POST' action='/config/save' style='display:inline'>"
             "<button type='submit' class='btn btn-primary'>"
             "&#x1F4BE; Save Current Zones to Flash"
             "</button>"
           "</form>"
           "<form method='POST' action='/config/restore' style='display:inline'"
           " onsubmit=\"return confirm('Replace current zones with saved config?')\">"
             "<button type='submit' class='btn btn-secondary'"
             " %s>&#x21BA; Restore from Saved</button>"
           "</form>"
           "<form method='POST' action='/config/clearsave' style='display:inline'"
           " onsubmit=\"return confirm('Clear saved config? Defaults will load on next boot.')\">"
             "<button type='submit' class='btn btn-secondary'"
             " %s>&#x1F5D1; Clear Saved Config</button>"
           "</form>"
         "</div>"
         "<div class='help-text' style='margin-top:10px'>"
         "<b>Save</b> writes the current zone list to flash (survives reboot). "
         "<b>Restore</b> replaces the running zones with the saved flash config immediately, without rebooting. "
         "<b>Clear</b> erases the saved config so compiled-in defaults are used on next boot."
         "</div>"
         "</div>",
         savedAt[0] ? "" : "disabled",
         savedAt[0] ? "" : "disabled"
      );

      // ── Compiled-in defaults reference card ──────────────────────────────
      scratch_appendf(
         "<div class='card'>"
         "<div class='card-title'>Compiled-in Default Zones (fallback)</div>"
         "<table class='zone-list'>"
         "<thead><tr><th>#</th><th>Zone ID</th><th>Label</th><th>Default State</th></tr></thead><tbody>"
      );
      for (int i = 0; i < DEFAULT_NUM_ZONES; i++) {
         scratch_appendf(
            "<tr><td class='zone-idx'>%d</td><td class='zone-id'>%s</td>"
            "<td class='zone-code'>%s</td>"
            "<td><span style='color:var(--green);font-size:12px'>&#x25CF; Active</span></td></tr>",
            i, DEFAULT_ZONE_IDS[i], DEFAULT_ZONE_CODES[i]
         );
      }
      scratch_appendf(
         "</tbody></table>"
         "<div class='help-text' style='margin-top:10px;padding:8px;"
         "background:#1a1a00;border-radius:4px;border-left:3px solid var(--accent)'>"
         "&#x2139; These zones are used on boot <b>only</b> when no saved configuration exists."
         "</div>"
         "</div>"
      );

      scratch_footer();
      request->send(200, "text/html", scratch_page);
   });

   // ── POST /config/add ──────────────────────────────────────────────────────
   server.on("/config/add", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      // Validate parameters exist
      if (!request->hasParam("id", true) || !request->hasParam("code", true)) {
         request->redirect("/config?invalid");
         return;
      }

      String idStr   = request->getParam("id",   true)->value();
      String codeStr = request->getParam("code", true)->value();
      idStr.trim();
      codeStr.trim();
      idStr.toUpperCase();

      // Basic validation: non-empty, length limits, alphanumeric
      if (idStr.length() < 2 || idStr.length() >= ZONE_ID_LEN ||
          codeStr.length() < 1 || codeStr.length() >= ZONE_CODE_LEN)
      {
         request->redirect("/config?invalid");
         return;
      }

      xSemaphoreTake(zoneLock, portMAX_DELAY);

      if (numZones >= MAX_ZONES) {
         xSemaphoreGive(zoneLock);
         request->redirect("/config?full");
         return;
      }

      // Check for duplicate ID
      for (int i = 0; i < numZones; i++) {
         if (strcasecmp(zones[i].id, idStr.c_str()) == 0) {
            xSemaphoreGive(zoneLock);
            request->redirect("/config?exists");
            return;
         }
      }

      // Append zone
      int idx = numZones++;
      strncpy(zones[idx].id,   idStr.c_str(),   ZONE_ID_LEN   - 1);
      strncpy(zones[idx].code, codeStr.c_str(), ZONE_CODE_LEN - 1);
      zones[idx].id[ZONE_ID_LEN   - 1] = '\0';
      zones[idx].code[ZONE_CODE_LEN - 1] = '\0';
      zones[idx].active = true;
      zones[idx].type   = ZT_SAME;
      zones[idx].lat[0] = '\0';
      zones[idx].lon[0] = '\0';
      memset(content[idx], 0, CONTENT_BUF);
      memset(&times1[idx], 0, sizeof(times1[idx]));
      zone_http_code[idx]    = 0;
      zone_alert_count[idx]  = 0;
      zone_fetched[idx]      = false;

      xSemaphoreGive(zoneLock);

      Serial.printf("config/add: added SAME zone[%d] id=%s code=%s\n", idx, zones[idx].id, zones[idx].code);
      request->redirect("/config?added");
   });

   // ── POST /config/addlatlon ────────────────────────────────────────────────
   server.on("/config/addlatlon", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      if (!request->hasParam("lat", true) || !request->hasParam("lon", true) ||
          !request->hasParam("code", true)) {
         request->redirect("/config?invalid");
         return;
      }

      String latStr  = request->getParam("lat",  true)->value();
      String lonStr  = request->getParam("lon",  true)->value();
      String codeStr = request->getParam("code", true)->value();
      latStr.trim();  lonStr.trim();  codeStr.trim();

      // Basic validation
      if (latStr.length() < 1 || latStr.length() >= LAT_LEN ||
          lonStr.length() < 1 || lonStr.length() >= LON_LEN ||
          codeStr.length() < 1 || codeStr.length() >= ZONE_CODE_LEN) {
         request->redirect("/config?invalid");
         return;
      }

      // Validate numeric range
      float fLat = latStr.toFloat();
      float fLon = lonStr.toFloat();
      if (fLat < -90.0f || fLat > 90.0f || fLon < -180.0f || fLon > 180.0f) {
         request->redirect("/config?invalid");
         return;
      }

      // Build a synthetic unique ID: "LL:lat,lon" (truncated to ZONE_ID_LEN-1)
      char synId[ZONE_ID_LEN];
      snprintf(synId, sizeof(synId), "LL:%.5s,%.6s", latStr.c_str(), lonStr.c_str());
      // Replace any problematic characters
      for (int ci = 0; synId[ci]; ci++) {
         char c = synId[ci];
         if (!isalnum(c) && c != ':' && c != ',' && c != '-' && c != '.') synId[ci] = '_';
      }

      xSemaphoreTake(zoneLock, portMAX_DELAY);

      if (numZones >= MAX_ZONES) {
         xSemaphoreGive(zoneLock);
         request->redirect("/config?full");
         return;
      }

      // Check for duplicate by lat/lon
      for (int i = 0; i < numZones; i++) {
         if (zones[i].type == ZT_LATLON &&
             strcmp(zones[i].lat, latStr.c_str()) == 0 &&
             strcmp(zones[i].lon, lonStr.c_str()) == 0) {
            xSemaphoreGive(zoneLock);
            request->redirect("/config?exists");
            return;
         }
      }

      int idx = numZones++;
      strncpy(zones[idx].id,   synId,           ZONE_ID_LEN   - 1);
      strncpy(zones[idx].code, codeStr.c_str(), ZONE_CODE_LEN - 1);
      strncpy(zones[idx].lat,  latStr.c_str(),  LAT_LEN       - 1);
      strncpy(zones[idx].lon,  lonStr.c_str(),  LON_LEN       - 1);
      zones[idx].id[ZONE_ID_LEN   - 1] = '\0';
      zones[idx].code[ZONE_CODE_LEN - 1] = '\0';
      zones[idx].lat[LAT_LEN - 1] = '\0';
      zones[idx].lon[LON_LEN - 1] = '\0';
      zones[idx].active = true;
      zones[idx].type   = ZT_LATLON;
      memset(content[idx], 0, CONTENT_BUF);
      memset(&times1[idx], 0, sizeof(times1[idx]));
      zone_http_code[idx]    = 0;
      zone_alert_count[idx]  = 0;
      zone_fetched[idx]      = false;

      xSemaphoreGive(zoneLock);

      Serial.printf("config/addlatlon: added lat/lon zone[%d] lat=%s lon=%s code=%s\n",
                    idx, zones[idx].lat, zones[idx].lon, zones[idx].code);
      request->redirect("/config?added");
   });

   // ── POST /config/delete ───────────────────────────────────────────────────
   server.on("/config/delete", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      if (!request->hasParam("idx", true)) {
         request->redirect("/config");
         return;
      }

      int idx = request->getParam("idx", true)->value().toInt();

      xSemaphoreTake(zoneLock, portMAX_DELAY);

      if (idx < 0 || idx >= numZones) {
         xSemaphoreGive(zoneLock);
         request->redirect("/config");
         return;
      }

      Serial.printf("config/delete: removing zone[%d] id=%s\n", idx, zones[idx].id);

      // Shift remaining zones down
      for (int i = idx; i < numZones - 1; i++) {
         zones[i] = zones[i + 1];
         // shift content and timing buffers too
         char *tmp = content[i];
         content[i] = content[i + 1];
         content[i + 1] = tmp;
         memcpy(&times1[i], &times1[i + 1], sizeof(times1[0]));
         zone_http_code[i]   = zone_http_code[i + 1];
         zone_alert_count[i] = zone_alert_count[i + 1];
         zone_fetched[i]     = zone_fetched[i + 1];
      }
      numZones--;
      memset(content[numZones], 0, CONTENT_BUF);
      memset(&times1[numZones], 0, sizeof(times1[0]));
      zone_http_code[numZones]   = 0;
      zone_alert_count[numZones] = 0;
      zone_fetched[numZones]     = false;

      xSemaphoreGive(zoneLock);

      request->redirect("/config?deleted");
   });

   // ── POST /config/toggle ───────────────────────────────────────────────────
   server.on("/config/toggle", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      if (!request->hasParam("idx", true)) {
         request->redirect("/config");
         return;
      }

      int idx = request->getParam("idx", true)->value().toInt();

      xSemaphoreTake(zoneLock, portMAX_DELAY);

      if (idx < 0 || idx >= numZones) {
         xSemaphoreGive(zoneLock);
         request->redirect("/config");
         return;
      }

      zones[idx].active = !zones[idx].active;
      bool nowActive = zones[idx].active;
      Serial.printf("config/toggle: zone[%d] %s -> %s\n",
                    idx, zones[idx].id, nowActive ? "active" : "inactive");

      xSemaphoreGive(zoneLock);

      request->redirect(nowActive ? "/config?enabled" : "/config?disabled");
   });

   // ── POST /config/save ─────────────────────────────────────────────────────
   server.on("/config/save", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      prefs_save();
      request->redirect("/config?saved");
   });

   // ── POST /config/clearsave ────────────────────────────────────────────────
   server.on("/config/clearsave", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      prefs_clear();
      request->redirect("/config?cleared");
   });

   // ── POST /config/restore ──────────────────────────────────────────────────
   // Loads the saved NVS config into the live zones[] table immediately,
   // without requiring a reboot. Useful for recovering from unwanted changes.
   server.on("/config/restore", HTTP_POST, [](AsyncWebServerRequest *request)
   {
      prefs.begin("walert", true);  // read-only
      if (!prefs.isKey("saved") || prefs.getUChar("saved", 0) == 0) {
         prefs.end();
         request->redirect("/config?nosavedrestore");
         return;
      }
      int zc = prefs.getInt("nz", 0);
      if (zc < 0 || zc > MAX_ZONES) {
         prefs.end();
         request->redirect("/config?nosavedrestore");
         return;
      }

      // Build replacement zone list from NVS under zoneLock
      Zone newZones[MAX_ZONES];
      int  newCount = 0;
      char key[8];
      for (int i = 0; i < zc; i++) {
         snprintf(key, sizeof(key), "id%d", i); String id = prefs.getString(key, "");
         snprintf(key, sizeof(key), "co%d", i); String co = prefs.getString(key, "");
         snprintf(key, sizeof(key), "ac%d", i); uint8_t ac = prefs.getUChar(key, 1);
         snprintf(key, sizeof(key), "ty%d", i); uint8_t ty = prefs.getUChar(key, 0);
         snprintf(key, sizeof(key), "la%d", i); String la = prefs.getString(key, "");
         snprintf(key, sizeof(key), "ln%d", i); String ln = prefs.getString(key, "");
         if (id.length() == 0) continue;
         strncpy(newZones[newCount].id,   id.c_str(), ZONE_ID_LEN   - 1);
         strncpy(newZones[newCount].code, co.c_str(), ZONE_CODE_LEN - 1);
         strncpy(newZones[newCount].lat,  la.c_str(), LAT_LEN       - 1);
         strncpy(newZones[newCount].lon,  ln.c_str(), LON_LEN       - 1);
         newZones[newCount].id[ZONE_ID_LEN   - 1] = '\0';
         newZones[newCount].code[ZONE_CODE_LEN - 1] = '\0';
         newZones[newCount].lat[LAT_LEN - 1] = '\0';
         newZones[newCount].lon[LON_LEN - 1] = '\0';
         newZones[newCount].active = (ac != 0);
         newZones[newCount].type   = (ty == 1) ? ZT_LATLON : ZT_SAME;
         newCount++;
      }
      prefs.end();

      // Apply to live zones[]
      xSemaphoreTake(zoneLock, portMAX_DELAY);
      numZones = newCount;
      for (int i = 0; i < newCount; i++) {
         zones[i] = newZones[i];
         memset(content[i], 0, CONTENT_BUF);
         memset(&times1[i], 0, sizeof(times1[0]));
         zone_http_code[i]   = 0;
         zone_alert_count[i] = 0;
         zone_fetched[i]     = false;
      }
      // Clear any slots beyond the restored count
      for (int i = newCount; i < MAX_ZONES; i++) {
         memset(content[i], 0, CONTENT_BUF);
         memset(&times1[i], 0, sizeof(times1[0]));
         zone_http_code[i]   = 0;
         zone_alert_count[i] = 0;
         zone_fetched[i]     = false;
      }
      xSemaphoreGive(zoneLock);

      Serial.printf("config/restore: restored %d zones from flash\n", newCount);
      request->redirect("/config?restored");
   });

   // ── GET / → redirect to /display ─────────────────────────────────────────
   server.on("/", HTTP_GET, [](AsyncWebServerRequest *request)
   {
      request->redirect("/display");
   });

   server.begin();
}

// ── Arduino setup ─────────────────────────────────────────────────────────────
void setup()
{
   Serial.begin(9600);
   tft.begin();
   tft_init();

   // ── PSRAM ─────────────────────────────────────────────────────────────────
   if (!psramInit())
      fatal("psramInit() failed – PSRAM not available");

   for (int i = 0; i < MAX_ZONES; i++) {
      content[i] = (char *)ps_calloc(CONTENT_BUF, 1);
      if (content[i] == NULL) {
         char msg[48];
         snprintf(msg, sizeof(msg), "ps_calloc failed for content[%d]", i);
         fatal(msg);
      }
   }

   desc = (char *)ps_calloc(DESC_BUF, 1);
   if (desc == NULL) fatal("ps_calloc failed for desc");

   html_page = (char *)ps_calloc(HTML_BUF, 1);
   if (html_page == NULL) fatal("ps_calloc failed for html_page");

   scratch_page = (char *)ps_calloc(SCRATCH_BUF, 1);
   if (scratch_page == NULL) fatal("ps_calloc failed for scratch_page");

   // ── Zone mutex and zone loading ───────────────────────────────────────────
   zoneLock = xSemaphoreCreateMutex();
   if (zoneLock == NULL) fatal("xSemaphoreCreateMutex() for zoneLock failed");

   memset(zone_http_code,   0, sizeof(zone_http_code));
   memset(zone_alert_count, 0, sizeof(zone_alert_count));
   memset(zone_fetched,     0, sizeof(zone_fetched));
   numZones = 0;

   // Try saved NVS config first; fall back to compiled-in defaults
   if (!prefs_load()) {
      Serial.println("setup: using compiled-in default zones");
      for (int i = 0; i < DEFAULT_NUM_ZONES && i < MAX_ZONES; i++) {
         strncpy(zones[i].id,   DEFAULT_ZONE_IDS[i],   ZONE_ID_LEN   - 1);
         strncpy(zones[i].code, DEFAULT_ZONE_CODES[i], ZONE_CODE_LEN - 1);
         zones[i].id[ZONE_ID_LEN   - 1] = '\0';
         zones[i].code[ZONE_CODE_LEN - 1] = '\0';
         zones[i].active = true;
         zones[i].type   = ZT_SAME;
         zones[i].lat[0] = '\0';
         zones[i].lon[0] = '\0';
         numZones++;
      }
   }
   Serial.printf("setup: %d zones loaded\n", numZones);

   tft_init();
   tft.setTextColor(savedAt[0] ? WROVER_GREEN : WROVER_YELLOW);
   tft.printf("%d zones %s\n", numZones,
              savedAt[0] ? "(saved config)" : "(defaults)");
   delay(1500);

   // ── EEPROM ────────────────────────────────────────────────────────────────
   EEPROM.begin(2);
   reboots  = EEPROM.read(0) + 1;
   restarts = EEPROM.read(1);
   EEPROM.write(0, reboots);
   EEPROM.commit();
   Serial.printf("Boot count: reboots=%u restarts=%u\n", reboots, restarts);

   // ── Network ───────────────────────────────────────────────────────────────
   wifi_connect();

   configTzTime(TZ_INFO, NTP_SERVER);
   {
      struct tm timeinfo;
      unsigned long deadline = millis() + NTP_SYNC_TIMEOUT_MS;
      while (!getLocalTime(&timeinfo) && millis() < deadline) delay(200);
      if (!getLocalTime(&timeinfo))
         Serial.println("setup: NTP sync timed out");
      else
         Serial.printf("setup: NTP synced – %02d:%02d:%02d\n",
                       timeinfo.tm_hour, timeinfo.tm_min, timeinfo.tm_sec);
   }

   ArduinoOTA.begin();
   setup_webserver();
   setup_tasks();
   setup_leds();
}

// ── Arduino loop ──────────────────────────────────────────────────────────────
void loop()
{
   ArduinoOTA.handle();
   vTaskDelay(pdMS_TO_TICKS(5000));
}
