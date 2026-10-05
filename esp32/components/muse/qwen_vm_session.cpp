/*
 * Fork-local Qwen-VM voice session (thin client).
 *
 * Replaces muse_chat_session.cpp when CONFIG_MUSE_QWEN_VM is set. Implements
 * the same extern "C" contract from muse_chat.h/muse_chat_priv.h, but the
 * turn pipeline (ASR, agent, TTS) lives on a self-hosted LAN server (qwen-vm).
 * This file only:
 *   - streams 16 kHz mono int16 PCM up as WebSocket binary frames while the
 *     talk button is held,
 *   - plays back the 16 kHz PCM the server sends down (no MP3 decode),
 *   - maps the server's JSON events (heard/reply/done/error) onto the Muse
 *     event, caption and console models.
 *
 * Wire protocol (ws://<host>:<port>/vm, proto 1):
 *   up:   {t:hello|turn_begin|turn_end|turn_cancel|text|ping}, binary = PCM
 *   down: {t:heard|reply|done|error|pong}, binary = reply PCM
 * The turn id is the device generation number; the server drops older ids and
 * so does this file (events and audio of a cancelled turn are ignored).
 *
 * Threading: the esp_websocket_client task delivers frames (ws_event) and the
 * session task owns the turn state machine (hatch_task), mirroring the split
 * of the original session. Cross-task turn fields are std::atomic; the reply
 * text buffer is written by ws_event and read by captions only after, so the
 * active flag orders them.
 */

#include <atomic>
#include <climits>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#include "esp_heap_caps.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_websocket_client.h"
#include "freertos/FreeRTOS.h"
#include "freertos/idf_additions.h"
#include "freertos/queue.h"
#include "freertos/stream_buffer.h"
#include "freertos/task.h"

extern "C" {
#include "cJSON.h"
#include "minimp3.h"
#include "muse_settings.h"
#include "muse_wifi.h"
}
#include "muse_chat_priv.h"

static const char *TAG = "qwen_vm";

#define MIC_RATE 16000
#define IN_BYTES (MIC_RATE * 2 * 8)        /* 8 s of mic backlog while connecting */
#define OUT_BYTES (MIC_RATE * 2 * 10)      /* 10 s of reply audio: LAN is cheap */
#define EV_TEXT 72
#define TEXT_MAX 8192                      /* the reply text, for captions timed to its speech */
#define RX_LINE_MAX 16384                  /* one downlink JSON frame, reassembled */
#define SEND_CHUNK 2048                    /* one uplink binary frame of mic PCM */
#define SPEECH_CHARS_PER_S 14              /* caption pacing until the audio length is known */
#define NOTE_MAX_BYTES (MIC_RATE * 2 * 20) /* 20 s of speech; the server caps anyway */

#define PING_US (20 * 1000000LL)           /* app-level {t:ping} keepalive */
#define AUTO_RETRY_MIN_US (5 * 1000000LL)  /* connecting without a turn, after a failure */
#define AUTO_RETRY_MAX_US (120 * 1000000LL)
#define CONNECT_WAIT_US (3 * 1000000LL)    /* a turn's wait for the client to come up */
#define REPLY_TIMEOUT_US (60 * 1000000LL)  /* release -> first reply text */
#define TURN_CAP_US (180 * 1000000LL)

/* ---- Voice task <-> session task (same shape as the original session) ---- */

enum cmd_type_t : uint8_t { CMD_CONNECT, CMD_FORGET, CMD_BEGIN, CMD_END, CMD_CANCEL, CMD_TEXT, CMD_TEXT_CANCEL, CMD_WAKE };

struct cmd_t {
    cmd_type_t type;
    uint32_t gen;
    char *text;              /* CMD_TEXT: malloc'd, freed by the session task */
};

struct ev_t {
    muse_hatch_ev_t type;
    uint32_t gen;
    char text[EV_TEXT];
};

static QueueHandle_t s_cmds, s_events;
static StreamBufferHandle_t s_in, s_out;
static std::atomic<uint32_t> s_gen{0};
static std::atomic<uint32_t> s_text_id{0};
static std::atomic<bool> s_resting{false};

/* ---- Connection ---- */

static esp_websocket_client_handle_t s_client;
static bool s_connected;             /* session task's view; ws_event sets it */
static char s_uri[96];
static int64_t s_last_ping_us;
static int64_t s_auto_next_us;
static int64_t s_auto_backoff_us = AUTO_RETRY_MIN_US;

/* ---- The current turn ---- */

enum phase_t : uint8_t { P_IDLE, P_LISTEN, P_WAIT_FINAL, P_WAIT_REPLY };

struct turn_t {
    std::atomic<uint8_t> phase;      /* P_IDLE unless a turn runs */
    uint32_t gen;                    /* wire id of the running turn */
    std::atomic<bool> text;          /* typed at the console: reply goes there */
    std::atomic<bool> active;        /* downlink handlers may touch the turn */
    bool end_requested, end_sent;
    int64_t start_us, end_sent_us;
    uint64_t sent_bytes;             /* uplink PCM so far */
    size_t reply_len;                /* reply text length so far */
    uint32_t pcm_frames;             /* reply audio frames received */
    bool msg_done;
};

static turn_t s_turn;
static char *s_reply_text;           /* TEXT_MAX, PSRAM */
static char *s_line;                 /* RX_LINE_MAX, PSRAM: downlink JSON reassembly */
static size_t s_line_len;            /* ws task only */
static uint8_t s_audio_carry;        /* ws task only: odd byte bridging reply-audio fragments */
static bool s_audio_have_carry;      /* ws task only: s_audio_carry holds a pending byte */

/* ---- Helpers ---- */

static int64_t now_us(void)
{
    return esp_timer_get_time();
}

static void *psram_alloc(size_t n)
{
    return heap_caps_malloc_prefer(n, 2, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT, MALLOC_CAP_DEFAULT);
}

/* turn_t holds std::atomic members, so it can't be assigned from a temporary;
 * reset each field instead. */
static void turn_clear(void)
{
    s_turn.phase.store(P_IDLE, std::memory_order_relaxed);
    s_turn.gen = 0;
    s_turn.text.store(false, std::memory_order_relaxed);
    s_turn.active.store(false, std::memory_order_relaxed);
    s_turn.end_requested = false;
    s_turn.end_sent = false;
    s_turn.start_us = 0;
    s_turn.end_sent_us = 0;
    s_turn.sent_bytes = 0;
    s_turn.reply_len = 0;
    s_turn.pcm_frames = 0;
    s_turn.msg_done = false;
}

/* ---- Events to the voice task ---- */

static void emit(muse_hatch_ev_t type, const char *text)
{
    if (s_turn.text.load(std::memory_order_relaxed)) {
        return;   /* typed turns report to the console instead */
    }
    ev_t ev = {};
    ev.type = type;
    ev.gen = s_turn.gen;
    if (type == MUSE_HATCH_EV_HEARD) {
        muse_hatch_tail_words(text ? text : "", ev.text, sizeof(ev.text));
    } else if (text) {
        strlcpy(ev.text, text, sizeof(ev.text));
    }
    /* Captions are lossy; the end of a turn must get through. */
    TickType_t wait = (type == MUSE_HATCH_EV_DONE || type == MUSE_HATCH_EV_ERROR || type == MUSE_HATCH_EV_SENT)
                          ? pdMS_TO_TICKS(200)
                          : 0;
    xQueueSend(s_events, &ev, wait);
}

/* ---- Uplink JSON ---- */

static bool send_json(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

static bool send_json(const char *fmt, ...)
{
    if (!s_client || !esp_websocket_client_is_connected(s_client)) {
        return false;
    }
    char buf[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    return esp_websocket_client_send_text(s_client, buf, strlen(buf), pdMS_TO_TICKS(2000)) >= 0;
}

static void send_hello(void)
{
    if (send_json("{\"t\":\"hello\",\"dev\":\"muse-qwen\",\"proto\":1}")) {
        ESP_LOGI(TAG, "hello sent");
    }
}

/* ---- Downlink handling (ws client task) ---- */

static void on_json(cJSON *m)
{
    const char *t = cJSON_GetStringValue(cJSON_GetObjectItem(m, "t"));
    if (!t) {
        return;
    }
    if (!strcmp(t, "pong")) {
        return;
    }
    cJSON *id = cJSON_GetObjectItem(m, "id");
    if (cJSON_IsNumber(id) && (uint32_t)id->valuedouble != s_turn.gen) {
        return;   /* a cancelled or superseded turn */
    }
    if (!s_turn.active.load(std::memory_order_relaxed)) {
        return;
    }
    if (!strcmp(t, "heard")) {
        const char *text = cJSON_GetStringValue(cJSON_GetObjectItem(m, "text"));
        ESP_LOGI(TAG, "heard: %.60s", text ? text : "");
        emit(MUSE_HATCH_EV_HEARD, text);
    } else if (!strcmp(t, "reply")) {
        const char *text = cJSON_GetStringValue(cJSON_GetObjectItem(m, "text"));
        if (!text) {
            return;
        }
        size_t n = strlen(text);
        if (s_reply_text && n < TEXT_MAX) {
            memcpy(s_reply_text, text, n + 1);
            s_turn.reply_len = n;
        }
        if (s_turn.text.load(std::memory_order_relaxed)) {
            muse_hatch_console("text", text, "\"msg\":%d", 0);
        } else {
            emit(MUSE_HATCH_EV_REPLY, text);
        }
    } else if (!strcmp(t, "done")) {
        s_turn.msg_done = true;
        int ms = s_turn.end_sent_us ? (int)((now_us() - s_turn.end_sent_us) / 1000) : -1;
        ESP_LOGI(TAG, "turn done: %u chars, %u audio frames, %d ms after release",
                 (unsigned)s_turn.reply_len, (unsigned)s_turn.pcm_frames, ms);
        s_turn.active.store(false, std::memory_order_relaxed);
        s_turn.phase.store(P_IDLE, std::memory_order_relaxed);
        if (s_turn.text.load(std::memory_order_relaxed)) {
            muse_hatch_console("message_done", nullptr, "\"msg\":%d,\"bytes\":%u", 0, (unsigned)s_turn.reply_len);
            muse_hatch_console("done", nullptr, "\"messages\":%d,\"complete\":%s", 1,
                               s_turn.msg_done ? "true" : "false");
        } else {
            emit(MUSE_HATCH_EV_DONE, nullptr);
        }
    } else if (!strcmp(t, "error")) {
        const char *msg = cJSON_GetStringValue(cJSON_GetObjectItem(m, "msg"));
        ESP_LOGW(TAG, "server error: %s", msg ? msg : "?");
        s_turn.active.store(false, std::memory_order_relaxed);
        s_turn.phase.store(P_IDLE, std::memory_order_relaxed);
        if (s_turn.text.load(std::memory_order_relaxed)) {
            muse_hatch_console("error", msg && msg[0] ? msg : "SERVER ERROR", nullptr);
        } else {
            emit(MUSE_HATCH_EV_ERROR, msg && msg[0] ? msg : "SERVER ERROR");
        }
    } else {
        ESP_LOGW(TAG, "unknown downlink type %.16s", t);
    }
}

static void on_text_frame(const char *data, int len)
{
    if (!s_line) {
        return;
    }
    if ((size_t)len >= RX_LINE_MAX - s_line_len) {
        ESP_LOGW(TAG, "downlink JSON over %d bytes, dropped", RX_LINE_MAX);
        s_line_len = 0;
        return;
    }
    memcpy(s_line + s_line_len, data, len);
    s_line_len += len;
    s_line[s_line_len] = '\0';
    cJSON *m = cJSON_Parse(s_line);
    s_line_len = 0;
    if (m) {
        on_json(m);
        cJSON_Delete(m);
    } else {
        ESP_LOGW(TAG, "bad JSON frame dropped");
    }
}

/*
 * Copies a downlink reply-audio fragment into s_out, which the voice task drains
 * as int16 frames. Only whole frames may ever enter it: a single stray byte would
 * shift every later sample by one and turn the rest of the reply into loud
 * static. esp_websocket_client hands one reply message over in fragments split at
 * arbitrary TCP boundaries (esp_websocket_client_recv -> esp_transport_read), so a
 * fragment's length can be odd; a one-byte carry bridges it to the next. Each
 * write is all-or-nothing -- the free space is checked first and this task is
 * s_out's only producer, so a fit at check time always fits at send time -- which
 * means a stalled playback drops whole frames instead of leaving a partial,
 * odd-length block that would corrupt alignment.
 */
static void queue_reply_audio(const uint8_t *p, size_t n)
{
    if (s_audio_have_carry) {
        if (n == 0) {
            return;   /* keep the carry for the next fragment */
        }
        const uint8_t pair[2] = { s_audio_carry, p[0] };
        s_audio_have_carry = false;
        if (xStreamBufferSpacesAvailable(s_out) < sizeof(pair)) {
            ESP_LOGW(TAG, "reply audio dropped (playback stalled)");
            return;
        }
        xStreamBufferSend(s_out, pair, sizeof(pair), 0);
        s_turn.pcm_frames += 1;
        p++;
        n--;
    }
    const size_t whole = n & ~(size_t)1;   /* complete int16 frames in this fragment */
    if (n & 1) {
        s_audio_carry = p[whole];          /* the odd trailing byte waits for the next fragment */
        s_audio_have_carry = true;
    }
    if (whole == 0) {
        return;
    }
    if (xStreamBufferSpacesAvailable(s_out) < whole) {
        ESP_LOGW(TAG, "reply audio dropped (playback stalled)");
        return;
    }
    xStreamBufferSend(s_out, p, whole, 0);
    s_turn.pcm_frames += whole / 2;
}

static void ws_event(void *arg, esp_event_base_t base, int32_t id, void *data)
{
    (void)arg;
    (void)base;
    auto *evt = static_cast<esp_websocket_event_data_t *>(data);
    switch (id) {
    case WEBSOCKET_EVENT_CONNECTED:
        s_connected = true;
        s_audio_have_carry = false;   /* a fresh connection can't resume a split frame */
        s_last_ping_us = now_us();
        s_auto_backoff_us = AUTO_RETRY_MIN_US;
        muse_hatch_report(MUSE_HATCH_REACHABLE, "Connected to Qwen-VM");
        send_hello();
        break;
    case WEBSOCKET_EVENT_DISCONNECTED:
        if (s_connected) {
            ESP_LOGW(TAG, "server connection lost");
        }
        s_connected = false;   /* hatch_task notices and fails any turn */
        break;
    case WEBSOCKET_EVENT_DATA:
        if (!evt || !evt->data_ptr || evt->data_len <= 0) {
            break;
        }
        if (evt->op_code == 0x02) {   /* binary: 16 kHz reply PCM */
            if (s_out && !s_turn.text.load(std::memory_order_relaxed) &&
                s_turn.active.load(std::memory_order_relaxed)) {
                queue_reply_audio(reinterpret_cast<const uint8_t *>(evt->data_ptr), (size_t)evt->data_len);
            } else {
                s_audio_have_carry = false;   /* not accepting audio: don't bridge into a later turn */
            }
        } else if (evt->op_code == 0x01 && evt->fin) {
            on_text_frame(evt->data_ptr, evt->data_len);
        } else if (evt->op_code == 0x01) {
            ESP_LOGW(TAG, "fragmented text frame ignored");
        }
        break;
    case WEBSOCKET_EVENT_ERROR:
        ESP_LOGW(TAG, "websocket error (sock errno %d)", evt ? evt->error_handle.esp_transport_sock_errno : 0);
        break;
    default:
        break;
    }
}

/* ---- Connection management (session task) ---- */

/* The "Muse server" settings row defaults to Meta's host; treat that (and an
 * empty value) as unset so the build-time Qwen-VM host wins unless the user
 * typed a real override. An explicit :port in the host overrides the default. */
static bool build_uri(void)
{
    char host[MUSE_HOST_MAX + 1] = "";
    muse_settings_hatch_host(host);
    if (!host[0] || !strcmp(host, "hatch.metaaivm.com")) {
        strlcpy(host, CONFIG_MUSE_QWEN_VM_HOST, sizeof(host));
    }
    int port = CONFIG_MUSE_QWEN_VM_PORT;
    char *colon = strrchr(host, ':');
    if (colon && colon != host) {
        *colon = '\0';
        int p = atoi(colon + 1);
        if (p > 0 && p <= 65535) {
            port = p;
        }
    }
    if (!host[0]) {
        return false;
    }
    snprintf(s_uri, sizeof(s_uri), "ws://%s:%d/vm", host, port);
    return true;
}

static bool client_running(void)
{
    return s_client && esp_websocket_client_is_connected(s_client);
}

static bool ensure_connected(void)
{
    if (client_running()) {
        return true;
    }
    if (!muse_hatch_configured() || !muse_wifi_connected()) {
        return false;
    }
    char uri[96];
    strlcpy(uri, s_uri, sizeof(uri));
    if (!build_uri()) {
        muse_hatch_report(MUSE_HATCH_NOT_SET, "No Qwen-VM host");
        return false;
    }
    if (s_client && strcmp(uri, s_uri) != 0) {
        /* The settings row changed the server: rebuild the client on it. */
        esp_websocket_client_destroy(s_client);
        s_client = nullptr;
    }
    if (!s_client) {
        esp_websocket_client_config_t cfg = {};
        cfg.uri = s_uri;
        cfg.buffer_size = 8192;
        cfg.task_stack = 6144;
        cfg.task_prio = 5;
        cfg.ping_interval_sec = 10;
        cfg.reconnect_timeout_ms = 5000;
        cfg.network_timeout_ms = 10000;
        muse_hatch_report(MUSE_HATCH_TESTING, "Connecting...");
        s_client = esp_websocket_client_init(&cfg);
        if (s_client) {
            esp_websocket_register_events(s_client, WEBSOCKET_EVENT_ANY, ws_event, nullptr);
        }
    }
    if (!s_client) {
        muse_hatch_report(MUSE_HATCH_UNREACHABLE, "Client init failed");
        return false;
    }
    esp_websocket_client_start(s_client);   /* EAGAIN if already running: fine */
    send_hello();                           /* in case CONNECTED fired before start returned */
    int64_t deadline = now_us() + CONNECT_WAIT_US;
    while (now_us() < deadline) {
        if (client_running()) {
            return true;
        }
        vTaskDelay(pdMS_TO_TICKS(100));
    }
    muse_hatch_report(MUSE_HATCH_UNREACHABLE, "Can't reach Qwen-VM");
    return false;
}

static void drop_connection(const char *why)
{
    ESP_LOGW(TAG, "%s", why);
    s_connected = false;
    if (s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
        s_turn.active.store(false, std::memory_order_relaxed);
        s_turn.phase.store(P_IDLE, std::memory_order_relaxed);
        if (s_turn.text.load(std::memory_order_relaxed)) {
            muse_hatch_console("error", "LOST CONNECTION", nullptr);
        }
        emit(MUSE_HATCH_EV_ERROR, "LOST CONNECTION");
    }
    muse_hatch_report(MUSE_HATCH_UNTESTED, "");
    s_auto_next_us = now_us() + s_auto_backoff_us;
    s_auto_backoff_us = s_auto_backoff_us * 2 < AUTO_RETRY_MAX_US ? s_auto_backoff_us * 2 : AUTO_RETRY_MAX_US;
}

/* ---- Turn lifecycle (session task) ---- */

static void turn_finish(void)
{
    s_turn.active.store(false, std::memory_order_relaxed);
    s_turn.phase.store(P_IDLE, std::memory_order_relaxed);
}

static void turn_fail(const char *why)
{
    ESP_LOGW(TAG, "turn failed: %s", why);
    if (s_turn.text.load(std::memory_order_relaxed)) {
        muse_hatch_console("error", why, nullptr);
    }
    emit(MUSE_HATCH_EV_ERROR, why);
    turn_finish();
}

/* Ends any turn in progress and starts a fresh one. False if the server can't
 * be reached; the caller's turn has already been failed. */
static bool turn_start(uint32_t gen, bool text)
{
    if (s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
        if (s_turn.text.load(std::memory_order_relaxed)) {
            turn_fail("INTERRUPTED");
        } else {
            turn_finish();
        }
    }
    turn_clear();
    s_turn.gen = gen;
    s_turn.text.store(text, std::memory_order_relaxed);
    s_turn.start_us = now_us();
    if (s_reply_text) {
        s_reply_text[0] = '\0';
    }
    if (!build_uri()) {
        turn_fail("QWEN-VM NOT SET UP");
        return false;
    }
    if (!ensure_connected()) {
        turn_fail(muse_hatch_configured() ? "CAN'T REACH QWEN-VM" : "QWEN-VM NOT SET UP");
        return false;
    }
    s_turn.active.store(true, std::memory_order_relaxed);
    s_turn.phase.store(P_LISTEN, std::memory_order_relaxed);
    return true;
}

static void turn_begin(uint32_t gen)
{
    if (!turn_start(gen, false)) {
        return;
    }
    if (!send_json("{\"t\":\"turn_begin\",\"id\":%u}", (unsigned)gen)) {
        drop_connection("turn_begin send failed");
        turn_fail("LOST CONNECTION");
        return;
    }
    ESP_LOGI(TAG, "turn %u begun", (unsigned)gen);
}

/* Moves mic audio to the server as binary frames; sends turn_end on release. */
static bool pump_mic(void)
{
    static uint8_t chunk[SEND_CHUNK];
    for (;;) {
        size_t got = xStreamBufferReceive(s_in, chunk, sizeof(chunk), 0);
        if (!got) {
            break;
        }
        if (esp_websocket_client_send_bin(s_client, (const char *)chunk, got, pdMS_TO_TICKS(2000)) < 0) {
            return false;
        }
        s_turn.sent_bytes += got;
        if (s_turn.sent_bytes >= NOTE_MAX_BYTES) {
            ESP_LOGW(TAG, "note cap reached, ending the turn");
            s_turn.end_requested = true;
        }
    }
    if (s_turn.end_requested && !s_turn.end_sent) {
        if (!send_json("{\"t\":\"turn_end\",\"id\":%u}", (unsigned)s_turn.gen)) {
            return false;
        }
        s_turn.end_sent = true;
        s_turn.end_sent_us = now_us();
        s_turn.phase.store(P_WAIT_FINAL, std::memory_order_relaxed);
        ESP_LOGI(TAG, "release: %u bytes of speech sent", (unsigned)s_turn.sent_bytes);
    }
    return true;
}

static void text_begin(char *text)
{
    uint32_t id = ++s_text_id;
    if (!turn_start(id, true)) {
        free(text);
        return;
    }
    size_t text_len = strlen(text);
    /* The reply streams to the console; escape it into one JSON string. */
    char *body = cJSON_PrintUnformatted(cJSON_CreateString(text));
    bool sent = false;
    if (body) {
        sent = send_json("{\"t\":\"text\",\"id\":%u,\"text\":%s}", (unsigned)id, body);
        cJSON_free(body);
    }
    free(text);
    if (!sent) {
        drop_connection("text send failed");
        turn_fail("LOST CONNECTION");
        return;
    }
    s_turn.phase.store(P_WAIT_REPLY, std::memory_order_relaxed);
    s_turn.end_sent_us = now_us();
    muse_hatch_console("sent", nullptr, "\"bytes\":%u", (unsigned)text_len);
    ESP_LOGI(TAG, "typed turn %u posted", (unsigned)id);
}

static void check_turn(void)
{
    uint8_t phase = s_turn.phase.load(std::memory_order_relaxed);
    if (phase == P_IDLE) {
        return;
    }
    int64_t t = now_us();
    if (t - s_turn.start_us > TURN_CAP_US) {
        turn_fail("TURN TIMED OUT");
    } else if (phase == P_WAIT_FINAL && s_turn.end_sent && !s_turn.reply_len &&
               t - s_turn.end_sent_us > REPLY_TIMEOUT_US) {
        turn_fail("NO REPLY");
    }
}

/* ---- Commands ---- */

static void handle(const cmd_t &cmd)
{
    switch (cmd.type) {
    case CMD_CONNECT:
        if (s_turn.phase.load(std::memory_order_relaxed) == P_IDLE) {
            if (build_uri()) {
                ensure_connected();
            } else {
                muse_hatch_report(MUSE_HATCH_NOT_SET, "No Qwen-VM host");
            }
        }
        break;
    case CMD_FORGET:
        if (s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
            turn_fail("SETTINGS CHANGED");
        }
        if (s_client) {
            esp_websocket_client_destroy(s_client);
            s_client = nullptr;
        }
        s_connected = false;
        s_auto_next_us = 0;
        s_auto_backoff_us = AUTO_RETRY_MIN_US;
        muse_hatch_report(MUSE_HATCH_UNTESTED, "");
        break;
    case CMD_BEGIN:
        if (cmd.gen == s_gen.load()) {
            turn_begin(cmd.gen);
        }
        break;
    case CMD_END:
        if (cmd.gen == s_turn.gen && !s_turn.text.load(std::memory_order_relaxed) &&
            s_turn.phase.load(std::memory_order_relaxed) == P_LISTEN) {
            s_turn.end_requested = true;
        }
        break;
    case CMD_CANCEL:
        if (cmd.gen == s_turn.gen && !s_turn.text.load(std::memory_order_relaxed) &&
            s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
            ESP_LOGI(TAG, "turn cancelled");
            send_json("{\"t\":\"turn_cancel\",\"id\":%u}", (unsigned)cmd.gen);
            turn_finish();
        }
        break;
    case CMD_TEXT:
        if (s_turn.phase.load(std::memory_order_relaxed) != P_IDLE &&
            !s_turn.text.load(std::memory_order_relaxed)) {
            muse_hatch_console("error", "BUSY WITH A VOICE TURN", nullptr);
            free(cmd.text);
        } else {
            text_begin(cmd.text);   /* takes ownership of cmd.text */
        }
        break;
    case CMD_TEXT_CANCEL:
        if (s_turn.text.load(std::memory_order_relaxed) &&
            s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
            send_json("{\"t\":\"turn_cancel\",\"id\":%u}", (unsigned)s_turn.gen);
            turn_fail("CANCELLED");
        }
        break;
    case CMD_WAKE:   /* only ends hatch_task's resting wait */
        break;
    }
}

static void hatch_task(void *arg)
{
    (void)arg;
    for (;;) {
        cmd_t cmd;
        int wait_ms = !s_connected ? (s_resting ? -1 : 200)
                      : s_turn.phase.load(std::memory_order_relaxed) != P_IDLE ? 2
                      : s_resting ? 500 : 20;
        TickType_t wait = wait_ms < 0 ? portMAX_DELAY : pdMS_TO_TICKS(wait_ms);
        if (xQueueReceive(s_cmds, &cmd, wait) == pdTRUE) {
            handle(cmd);
            while (xQueueReceive(s_cmds, &cmd, 0) == pdTRUE) {
                handle(cmd);
            }
        }
        if (s_client && s_connected && !esp_websocket_client_is_connected(s_client)) {
            s_connected = false;   /* the DISCONNECTED event may be late */
        }
        if (!s_connected) {
            /* The socket dropped: fail any turn still awaiting final/reply so the
             * voice loop unblocks instead of hanging on "SENDING VOICE NOTE" until
             * the user barges in (which would then discard the note). turn_fail()
             * resets the phase to P_IDLE, so this fires at most once per turn. */
            if (s_turn.phase.load(std::memory_order_relaxed) != P_IDLE) {
                turn_fail("LOST CONNECTION");
            }
            if (!muse_wifi_connected()) {
                s_auto_next_us = 0;
                s_auto_backoff_us = AUTO_RETRY_MIN_US;
            } else if (muse_hatch_configured()) {
                if (s_auto_next_us == INT64_MAX) {
                    /* Was connected, now dropped: re-arm the reconnect. */
                    s_auto_next_us = now_us() + AUTO_RETRY_MIN_US;
                    s_auto_backoff_us = AUTO_RETRY_MIN_US;
                }
                if (now_us() >= s_auto_next_us) {
                    if (build_uri() && ensure_connected()) {
                        s_auto_next_us = INT64_MAX;   /* until it drops */
                        s_auto_backoff_us = AUTO_RETRY_MIN_US;
                    } else {
                        s_auto_next_us = now_us() + s_auto_backoff_us;
                        s_auto_backoff_us = s_auto_backoff_us * 2 < AUTO_RETRY_MAX_US ? s_auto_backoff_us * 2
                                                                                       : AUTO_RETRY_MAX_US;
                    }
                }
            }
            continue;
        }
        if (s_resting && !muse_wifi_connected()) {
            drop_connection("Wi-Fi down");
            continue;
        }
        if (s_turn.phase.load(std::memory_order_relaxed) == P_LISTEN && !pump_mic()) {
            drop_connection("send failed");
            continue;
        }
        check_turn();
        int64_t t = now_us();
        if (t - s_last_ping_us > PING_US) {
            s_last_ping_us = t;
            if (!send_json("{\"t\":\"ping\"}")) {
                drop_connection("ping failed");
            }
        }
    }
}

/* ---- Public API ---- */

static void post(cmd_type_t type, uint32_t gen)
{
    if (s_cmds) {
        cmd_t cmd{ type, gen, nullptr };
        xQueueSend(s_cmds, &cmd, pdMS_TO_TICKS(100));
    }
}

static void drain_out(void)
{
    static int16_t junk[256];
    while (xStreamBufferReceive(s_out, junk, sizeof(junk), 0)) {
    }
}

extern "C" void muse_hatch_start(void)
{
    if (s_cmds) {
        return;
    }
    cJSON_Hooks hooks = { psram_alloc, heap_caps_free };
    cJSON_InitHooks(&hooks);
    s_cmds = xQueueCreate(16, sizeof(cmd_t));
    s_events = xQueueCreate(16, sizeof(ev_t));
    s_in = xStreamBufferCreateWithCaps(IN_BYTES, 1, MALLOC_CAP_SPIRAM);
    s_out = xStreamBufferCreateWithCaps(OUT_BYTES, 1, MALLOC_CAP_SPIRAM);
    s_reply_text = static_cast<char *>(psram_alloc(TEXT_MAX));
    s_line = static_cast<char *>(psram_alloc(RX_LINE_MAX));
    turn_clear();
    if (!s_cmds || !s_events || !s_in || !s_out || !s_reply_text || !s_line) {
        ESP_LOGE(TAG, "allocation failed");
        return;
    }
    /* The client is created on the first connection attempt, once Wi-Fi and
     * the settings store are up and the server host is known. */
    if (xTaskCreatePinnedToCoreWithCaps(hatch_task, "qwen_vm", 16 * 1024, nullptr, 5, nullptr, 0,
                                        MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT) != pdPASS) {
        ESP_LOGE(TAG, "task create failed");
        return;
    }
    build_uri();
    ESP_LOGI(TAG, "session task started, target %s", s_uri[0] ? s_uri : "(no host)");
}

extern "C" void muse_hatch_chat_connect(void)
{
    post(CMD_CONNECT, 0);
}

extern "C" void muse_hatch_chat_forget(void)
{
    post(CMD_FORGET, 0);
}

extern "C" bool muse_hatch_ready(void)
{
    return s_cmds && muse_hatch_configured() && muse_wifi_connected();
}

extern "C" void muse_hatch_turn_begin(void)
{
    uint32_t gen = ++s_gen;
    xStreamBufferReset(s_in);
    drain_out();
    post(CMD_BEGIN, gen);
}

extern "C" void muse_hatch_turn_audio(const int16_t *pcm, size_t frames)
{
    size_t bytes = frames * sizeof(int16_t);
    if (xStreamBufferSend(s_in, pcm, bytes, 0) != bytes) {
        ESP_LOGW(TAG, "mic backlog full, dropped audio");
    }
}

/* Both ends move whole frames, so the buffer never splits one. */
extern "C" size_t muse_hatch_turn_audio_wait(const int16_t *pcm, size_t frames, int wait_ms)
{
    return xStreamBufferSend(s_in, pcm, frames * sizeof(int16_t), pdMS_TO_TICKS(wait_ms)) / sizeof(int16_t);
}

extern "C" void muse_hatch_turn_end(void)
{
    post(CMD_END, s_gen.load());
}

extern "C" void muse_hatch_turn_cancel(void)
{
    uint32_t gen = s_gen.load();
    ++s_gen;
    post(CMD_CANCEL, gen);
    drain_out();
}

extern "C" void muse_hatch_set_resting(bool resting)
{
    if (s_resting.exchange(resting) && !resting) {
        post(CMD_WAKE, 0);
    }
}

extern "C" void muse_hatch_text_turn(char *text)
{
    cmd_t cmd{ CMD_TEXT, 0, text };
    if (!s_cmds || !muse_hatch_configured()) {
        muse_hatch_console("error", "QWEN-VM NOT SET UP", nullptr);
        free(text);
    } else if (xQueueSend(s_cmds, &cmd, pdMS_TO_TICKS(1000)) != pdTRUE) {
        muse_hatch_console("error", "BUSY", nullptr);
        free(text);
    }
}

extern "C" void muse_hatch_text_cancel(void)
{
    post(CMD_TEXT_CANCEL, 0);
}

extern "C" muse_hatch_ev_t muse_hatch_turn_event(char *text, size_t cap)
{
    ev_t ev;
    while (xQueueReceive(s_events, &ev, 0) == pdTRUE) {
        if (ev.gen == s_gen.load()) {
            strlcpy(text, ev.text, cap);
            return ev.type;
        }
    }
    return MUSE_HATCH_EV_NONE;
}

extern "C" bool muse_hatch_turn_caption(size_t played, char *out, size_t cap)
{
    if (s_turn.text.load(std::memory_order_relaxed) || !s_reply_text || !s_turn.reply_len) {
        return false;
    }
    size_t len = s_turn.reply_len;
    uint32_t frames = s_turn.pcm_frames ? s_turn.pcm_frames : (uint32_t)(len * MIC_RATE / SPEECH_CHARS_PER_S);
    size_t at = frames ? (size_t)((uint64_t)played * len / frames) : 0;
    if (at >= len) {
        at = len - 1;
    }
    return muse_hatch_caption_at(s_reply_text, at, out, cap);
}

extern "C" size_t muse_hatch_turn_read(int16_t *pcm, size_t frames, int wait_ms)
{
    return xStreamBufferReceive(s_out, pcm, frames * sizeof(int16_t), pdMS_TO_TICKS(wait_ms)) / sizeof(int16_t);
}

/* ---- Bench test: decode the embedded test_reply.mp3, as the original ---- */

struct resampler_t {
    uint32_t step;           /* Q16 input samples per output sample */
    uint32_t pos;
    int16_t prev;
};

static void resampler_init(resampler_t *r, int in_rate, int out_rate)
{
    r->step = (uint32_t)(((uint64_t)in_rate << 16) / out_rate);
    r->pos = 0;
    r->prev = 0;
}

/* Linear interpolation; state carries across calls. out must hold n*out/in + 2. */
static size_t resample(resampler_t *r, const int16_t *in, size_t n, int16_t *out)
{
    size_t o = 0;
    if (!n) {
        return 0;
    }
    while ((r->pos >> 16) < n) {
        size_t i = r->pos >> 16;
        int32_t a = i ? in[i - 1] : r->prev;
        int32_t b = in[i];
        out[o++] = a + (((b - a) * (int32_t)(r->pos & 0xffff)) >> 16);
        r->pos += r->step;
    }
    r->pos -= n << 16;
    r->prev = in[n - 1];
    return o;
}

static size_t mp3_selftest(int16_t **pcm_out)
{
    extern const uint8_t mp3_start[] asm("_binary_test_reply_mp3_start");
    extern const uint8_t mp3_end[] asm("_binary_test_reply_mp3_end");
    size_t len = mp3_end - mp3_start;
    mp3dec_t *dec = (mp3dec_t *)psram_alloc(sizeof(mp3dec_t));
    int16_t *pcm = (int16_t *)psram_alloc(MINIMP3_MAX_SAMPLES_PER_FRAME * sizeof(int16_t));
    size_t cap = MIC_RATE * 10;
    int16_t *out = (int16_t *)psram_alloc(cap * sizeof(int16_t));
    if (!dec || !pcm || !out) {
        free(dec);
        free(pcm);
        free(out);
        return 0;
    }
    mp3dec_init(dec);
    resampler_t rs = {};
    int rate = 0, frames = 0;
    size_t off = 0, n = 0;
    int64_t t0 = now_us();
    while (off < len) {
        mp3dec_frame_info_t info;
        int samples = mp3dec_decode_frame(dec, mp3_start + off, len - off, pcm, &info);
        if (!info.frame_bytes) {
            break;
        }
        off += info.frame_bytes;
        if (!samples) {
            continue;
        }
        frames++;
        if (info.channels == 2) {
            for (int k = 0; k < samples; k++) {
                pcm[k] = (pcm[2 * k] + pcm[2 * k + 1]) / 2;
            }
        }
        if (rate != info.hz) {
            rate = info.hz;
            resampler_init(&rs, info.hz, MIC_RATE);
        }
        if (n + (size_t)samples * MIC_RATE / rate + 2 > cap) {
            break;
        }
        n += resample(&rs, pcm, samples, out + n);
    }
    ESP_LOGI(TAG, "mp3 selftest: %u bytes, %d frames at %d Hz -> %u samples (%.2f s) in %lld ms",
             (unsigned)len, frames, rate, (unsigned)n, n / (double)MIC_RATE, (now_us() - t0) / 1000);
    free(dec);
    free(pcm);
    *pcm_out = out;
    return n;
}

struct selftest_t {
    TaskHandle_t caller;
    int16_t *pcm;
    size_t n;
};

/* minimp3 wants ~16 KB of stack, more than the voice task has. */
extern "C" size_t muse_hatch_mp3_selftest(int16_t **pcm_out)
{
    selftest_t st = { xTaskGetCurrentTaskHandle(), nullptr, 0 };
    auto body = [](void *arg) {
        auto *st = (selftest_t *)arg;
        st->n = mp3_selftest(&st->pcm);
        xTaskNotifyGive(st->caller);
        vTaskSuspend(NULL);   /* the caller deletes it, which frees the PSRAM stack */
    };
    TaskHandle_t task;
    if (xTaskCreatePinnedToCoreWithCaps(body, "mp3_selftest", 32 * 1024, &st, 5, &task, 0,
                                        MALLOC_CAP_SPIRAM) != pdPASS) {
        return 0;
    }
    ulTaskNotifyTake(pdTRUE, portMAX_DELAY);
    vTaskDeleteWithCaps(task);
    *pcm_out = st.pcm;
    return st.n;
}
