/*
 * alice_say — отправка текстового запроса Алисе на станции Яндекса (quasar/YandexIO).
 *
 * Делает то же, что "maind --cli" (q cli) по команде 'q': шлёт в aliced
 * Remoting{AliceCapability, START_REQUEST, VinsRequest{text_input}}.
 * Есть и прямой режим озвучки (-v): Remoting START_VOCALIZE с TVocalizeDirective.
 *
 * IPC quasar: TCP 127.0.0.1:<aliced.port из quasar.cfg>,
 * кадр = int32 LE длина + сериализованный quasar.proto.QuasarMessage.
 *
 * Без внешних зависимостей, protobuf кодируется вручную. Собирать статически.
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define VERSION "1.0"

/* ---- номера полей (yandex_io/protos/...) ---- */
#define QM_REMOTING 210            /* QuasarMessage.remoting */
/* Новые прошивки: QuasarMessage-"конверт" {252: bytes содержимое поля, 253: номер поля} */
#define QM_ENV_PAYLOAD 252
#define QM_ENV_TYPE 253
#define QM_ALICE_STATE 3           /* QuasarMessage.alice_state */
/* Очень старые прошивки (напр. yandexstation_2 2021 г.): нет Remoting, текстовый запрос — vins_call */
#define QM_REQUEST_ID 1            /* QuasarMessage.request_id */
#define QM_VINS_CALL 79            /* QuasarMessage.vins_call (VinsCall) */
#define QM_VINS_CALL_RESPONSE 80   /* QuasarMessage.vins_call_response (VinsCallResponse) */
#define VC_TEXT_INPUT 1            /* VinsCall.text_input */
#define VCR_STATUS 2               /* VinsCallResponse: OK=0, ERROR=1 */
#define VCR_ERROR_CODE 4
#define VCR_ERROR_TEXT 5
#define VCR_VINS_RESPONSE 7
#define AS_STATE 1                 /* AliceState.state: IDLE=0 LISTENING=1 SPEAKING=2 BUSY=3 */
#define AS_SPEAKING 2
#define AS_RESPONSE_STATE 14       /* AliceState.response_state */
#define RS_TEXT 1                  /* ResponseState.text */
#define RS_REQUEST_ID 4
#define RM_REMOTE_OBJECT_ID 7      /* Remoting.remote_object_id */
#define RM_ALICE_CAP_METHOD 8      /* Remoting.alice_capability_method */
#define RM_ALICE_REQ_EVENTS 9      /* Remoting.alice_request_events_method */
#define RM_ALICE_CAP_LISTENER 18   /* Remoting.alice_capability_listener_method */

#define ACM_METHOD 1               /* AliceCapabilityMethod.method */
#define ACM_VINS_REQUEST 2
#define ACM_EVENTS 3
#define ACM_VOCALIZE_DIRECTIVE 13
#define ACM_START_REQUEST 0
#define ACM_STOP_TTS 14
#define ACM_START_VOCALIZE 18

#define VR_ID 1                    /* VinsRequest */
#define VR_EVENT_JSON 2
#define VR_RESET_SESSION 3
#define VR_IS_SILENT 4
#define VR_IS_ENQUEUED 5
#define VR_IS_PARALLEL 6
#define VR_EVENT_SOURCE 7
#define VR_IGNORE_ANSWER 8
#define VR_VOICE_SESSION 12
#define VR_IGNORE_CRITICAL_UPDATE 11

#define ES_EVENT 1                 /* NAlice.TEventSource */
#define ES_SOURCE 2
#define ES_TYPE 3
#define ES_ID 4
#define ES_EVENT_DIRECTIVE 2
#define ES_SOURCE_SOFTWARE 3
#define ES_TYPE_TEXT 1
#define ES_TYPE_VOCALIZE 6

#define VD_TEXT 1                  /* TAliceCapability.TVocalizeDirective */
#define VD_MODE 2                  /* 1 = Append, 2 = Interrupt */

#define REV_METHOD 1               /* AliceRequestEventsMethod */
#define REV_REQUEST_ID 2
#define REV_VINS_RESPONSE_JSON 3
#define REV_ERROR_CODE 4
#define REV_ERROR_TEXT 5
#define REV_COMPLETED 0
#define REV_ERROR 1
#define REV_STARTED 2

#define ACL_METHOD 1               /* AliceCapabilityListenerMethod */
#define ACL_STATE 2                /* AliceCapabilityListenerMethod.state (AliceState) */
#define ACL_STATE_CHANGED 0
#define ACL_TTS_COMPLETED 1
#define ACL_TTS_STARTED 6

static int g_verbose = 0;

static void vlog(const char* fmt, ...) {
    if (!g_verbose) return;
    va_list ap;
    va_start(ap, fmt);
    fputs("[alice_say] ", stderr);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static void die(const char* fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fputs("alice_say: ", stderr);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
    exit(2);
}

/* ================= минимальный protobuf-энкодер ================= */
typedef struct {
    uint8_t* p;
    size_t len, cap;
} buf_t;

static void b_reserve(buf_t* b, size_t n) {
    if (b->len + n <= b->cap) return;
    size_t nc = b->cap ? b->cap * 2 : 256;
    while (nc < b->len + n) nc *= 2;
    b->p = realloc(b->p, nc);
    if (!b->p) die("out of memory");
    b->cap = nc;
}
static void b_put(buf_t* b, const void* d, size_t n) {
    b_reserve(b, n);
    memcpy(b->p + b->len, d, n);
    b->len += n;
}
static void b_free(buf_t* b) { free(b->p); b->p = NULL; b->len = b->cap = 0; }

static void pb_varint(buf_t* b, uint64_t v) {
    uint8_t t[10];
    int n = 0;
    do {
        t[n] = v & 0x7f;
        v >>= 7;
        if (v) t[n] |= 0x80;
        n++;
    } while (v);
    b_put(b, t, n);
}
static void pb_tag(buf_t* b, uint32_t field, int wt) { pb_varint(b, ((uint64_t)field << 3) | wt); }
static void pb_uint(buf_t* b, uint32_t field, uint64_t v) { pb_tag(b, field, 0); pb_varint(b, v); }
static void pb_bytes(buf_t* b, uint32_t field, const void* d, size_t n) {
    pb_tag(b, field, 2);
    pb_varint(b, n);
    b_put(b, d, n);
}
static void pb_str(buf_t* b, uint32_t field, const char* s) { pb_bytes(b, field, s, strlen(s)); }
static void pb_msg(buf_t* b, uint32_t field, const buf_t* m) { pb_bytes(b, field, m->p, m->len); }

/* ================= минимальный protobuf-декодер ================= */
typedef struct {
    uint32_t field;
    int wt;
    uint64_t v;          /* для varint */
    const uint8_t* d;    /* для length-delimited */
    size_t n;
} pb_field_t;

static int rd_varint(const uint8_t** p, const uint8_t* e, uint64_t* out) {
    uint64_t v = 0;
    int sh = 0;
    while (*p < e && sh < 64) {
        uint8_t c = *(*p)++;
        v |= (uint64_t)(c & 0x7f) << sh;
        if (!(c & 0x80)) { *out = v; return 1; }
        sh += 7;
    }
    return 0;
}

/* возвращает 1 — поле прочитано, 0 — конец, -1 — ошибка */
static int pb_next(const uint8_t** p, const uint8_t* e, pb_field_t* f) {
    if (*p >= e) return 0;
    uint64_t key;
    if (!rd_varint(p, e, &key)) return -1;
    f->field = (uint32_t)(key >> 3);
    f->wt = key & 7;
    f->d = NULL; f->n = 0; f->v = 0;
    switch (f->wt) {
        case 0: return rd_varint(p, e, &f->v) ? 1 : -1;
        case 1: if (e - *p < 8) return -1; f->d = *p; f->n = 8; *p += 8; return 1;
        case 5: if (e - *p < 4) return -1; f->d = *p; f->n = 4; *p += 4; return 1;
        case 2: {
            uint64_t n;
            if (!rd_varint(p, e, &n) || n > (uint64_t)(e - *p)) return -1;
            f->d = *p; f->n = (size_t)n; *p += n;
            return 1;
        }
        default: return -1;
    }
}

/* найти поле (сообщение/строку) верхнего уровня */
static int pb_find(const uint8_t* d, size_t n, uint32_t field, pb_field_t* out) {
    const uint8_t *p = d, *e = d + n;
    pb_field_t f;
    int r, found = 0;
    while ((r = pb_next(&p, e, &f)) == 1)
        if (f.field == field) { *out = f; found = 1; } /* последнее значение побеждает */
    return found;
}

/* ================= утилиты ================= */
static void json_escape(buf_t* b, const char* s) {
    for (const unsigned char* p = (const unsigned char*)s; *p; p++) {
        char t[8];
        switch (*p) {
            case '"': b_put(b, "\\\"", 2); break;
            case '\\': b_put(b, "\\\\", 2); break;
            case '\n': b_put(b, "\\n", 2); break;
            case '\r': b_put(b, "\\r", 2); break;
            case '\t': b_put(b, "\\t", 2); break;
            default:
                if (*p < 0x20) { snprintf(t, sizeof t, "\\u%04x", *p); b_put(b, t, 6); }
                else b_put(b, p, 1);
        }
    }
}

static void make_uuid(char out[37]) {
    unsigned char r[16];
    int fd = open("/dev/urandom", O_RDONLY);
    if (fd < 0 || read(fd, r, 16) != 16) {
        struct timeval tv;
        gettimeofday(&tv, NULL);
        srand((unsigned)(tv.tv_sec ^ tv.tv_usec ^ getpid()));
        for (int i = 0; i < 16; i++) r[i] = rand() & 0xff;
    }
    if (fd >= 0) close(fd);
    r[6] = (r[6] & 0x0f) | 0x40;
    r[8] = (r[8] & 0x3f) | 0x80;
    snprintf(out, 37, "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
             r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12], r[13], r[14], r[15]);
}

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Найти "aliced" : { ... "port" : N ... } в quasar.cfg (JSON) — порт на 1-м уровне вложенности секции. */
static int port_from_config(const char* path) {
    FILE* f = fopen(path, "rb");
    if (!f) return -1;
    buf_t b = {0};
    char tmp[65536];
    size_t n;
    while ((n = fread(tmp, 1, sizeof tmp, f)) > 0) b_put(&b, tmp, n);
    fclose(f);
    b_put(&b, "", 1);
    const char* s = (const char*)b.p;
    int port = -1;
    const char* k = s;
    while ((k = strstr(k, "\"aliced\"")) != NULL) {
        const char* p = k + 8;
        while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') p++;
        if (*p != ':') { k++; continue; }
        p++;
        while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') p++;
        if (*p != '{') { k++; continue; }
        int depth = 0, instr = 0;
        for (; *p; p++) {
            if (instr) {
                if (*p == '\\' && p[1]) p++;
                else if (*p == '"') instr = 0;
                continue;
            }
            if (*p == '{' || *p == '[') depth++;
            else if (*p == '}' || *p == ']') { if (--depth == 0) break; }
            else if (*p == '"') {
                if (depth == 1 && strncmp(p, "\"port\"", 6) == 0) {
                    const char* q = p + 6;
                    while (*q == ' ' || *q == '\t' || *q == '\r' || *q == '\n') q++;
                    if (*q == ':') {
                        port = atoi(q + 1);
                        goto done;
                    }
                }
                instr = 1;
            }
        }
        break;
    }
done:
    b_free(&b);
    return port;
}

static int write_all(int fd, const void* d, size_t n) {
    const uint8_t* p = d;
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        p += w; n -= (size_t)w;
    }
    return 0;
}

static int send_frame(int fd, const buf_t* msg) {
    uint32_t len = (uint32_t)msg->len;
    uint8_t hdr[4] = {len & 0xff, (len >> 8) & 0xff, (len >> 16) & 0xff, (len >> 24) & 0xff};
    if (write_all(fd, hdr, 4) < 0) return -1;
    return write_all(fd, msg->p, msg->len);
}

/* заменить в сериализованном сообщении один uuid (36 символов) на другой той же длины */
static void replace_id(buf_t* b, const char* from, const char* to) {
    if (!b->len) return;
    uint8_t *p = b->p, *e = b->p + b->len;
    while (p < e && (p = memmem(p, (size_t)(e - p), from, 36)) != NULL) {
        memcpy(p, to, 36);
        p += 36;
    }
}

/* Обработка quasar.proto.AliceState: печать ответа (-j) и отслеживание речи (SPEAKING -> другое) */
static void handle_state(const uint8_t* d, size_t n, const char* reqid, int print_json, int got_reply,
                         int* printed, int* tts_started, int* got_tts) {
    pb_field_t sf, rs, rt, rid;
    int state = pb_find(d, n, AS_STATE, &sf) && sf.wt == 0 ? (int)sf.v : 0;
    vlog("  state=%d", state);
    if (print_json && !*printed && pb_find(d, n, AS_RESPONSE_STATE, &rs) && rs.wt == 2 &&
        pb_find(rs.d, rs.n, RS_REQUEST_ID, &rid) && rid.wt == 2 && rid.n == 36 && memcmp(rid.d, reqid, 36) == 0 &&
        pb_find(rs.d, rs.n, RS_TEXT, &rt) && rt.wt == 2 && rt.n) {
        printf("%.*s\n", (int)rt.n, (const char*)rt.d);
        *printed = 1;
    }
    if (state == AS_SPEAKING) *tts_started = 1;
    else if (got_reply && *tts_started) *got_tts = 1;
}

static void usage(const char* argv0) {
    fprintf(stderr,
        "alice_say " VERSION " — отправить фразу/запрос Алисе на станции (через IPC aliced)\n"
        "\n"
        "Использование: %s [опции] <фраза...>\n"
        "  (фраза \"-\" — текст читается из stdin)\n"
        "\n"
        "Режимы:\n"
        "  по умолчанию   запрос Алисе \"повтори за мной <фраза>\" (как 'q' в q cli)\n"
        "  -q             отправить текст как есть (произвольный запрос: \"сколько времени\")\n"
        "  -P <префикс>   свой префикс вместо \"повтори за мной\" (напр. -P \"скажи\")\n"
        "  -v             прямая озвучка через TTS (START_VOCALIZE), без запроса в диалог\n"
        "  -a             (для -v) добавить в очередь, а не прерывать текущую речь\n"
        "  -x             остановить текущую речь (STOP_TTS) и выйти\n"
        "\n"
        "Опции:\n"
        "  -p <порт>      порт aliced (по умолчанию из quasar.cfg, иначе 9875)\n"
        "  -c <файл>      путь к quasar.cfg (по умолчанию /system/vendor/quasar/quasar.cfg)\n"
        "  -H <хост>      адрес (по умолчанию 127.0.0.1)\n"
        "  -t <сек>       сколько ждать ответа на запрос (по умолчанию 60; 0 — не ждать);\n"
        "                 если станция «не готова» (code=2), запрос повторяется раз в секунду\n"
        "  -T <сек>       (для -w) сколько ждать окончания речи после ответа (по умолчанию 60)\n"
        "  -w             ждать окончания речи (по alice_state: SPEAKING -> не SPEAKING)\n"
        "  -j             напечатать ответ: JSON VINS (старые прошивки) или текст ответа Алисы\n"
        "  -L / -E        принудительно старый формат IPC (remoting=210) / новый (конверт 252/253);\n"
        "                 по умолчанию определяется по первому сообщению от aliced\n"
        "  -O             сразу старый API vins_call (прошивки без Remoting, напр. yandexstation_2 2021);\n"
        "                 по умолчанию переход на него — если Remoting-запрос не подтверждён за 3 с\n"
        "  -V             подробный лог в stderr (-VV — с hex-дампом)\n"
        "\n"
        "Коды выхода: 0 — успех, 1 — ошибка Алисы/таймаут, 2 — ошибка аргументов/соединения\n",
        argv0);
}

int main(int argc, char** argv) {
    const char* host = "127.0.0.1";
    const char* cfg = NULL;
    const char* prefix = "повтори за мной";
    int port = -1, timeout_s = 60, tts_timeout_s = 60, raw = 0, vocalize = 0, append = 0, stop_tts = 0;
    int wait_tts = 0, print_json = 0, legacy = -1; /* -1 — автоопределение */
    int old_api = 0, vincall_sent = 0;
    int opt;

    while ((opt = getopt(argc, argv, "qP:vaxp:c:H:t:T:wjLEOVh")) != -1) {
        switch (opt) {
            case 'q': raw = 1; break;
            case 'P': prefix = optarg; break;
            case 'v': vocalize = 1; break;
            case 'a': append = 1; break;
            case 'x': stop_tts = 1; break;
            case 'p': port = atoi(optarg); break;
            case 'c': cfg = optarg; break;
            case 'H': host = optarg; break;
            case 't': timeout_s = atoi(optarg); break;
            case 'T': tts_timeout_s = atoi(optarg); break;
            case 'w': wait_tts = 1; break;
            case 'j': print_json = 1; break;
            case 'L': legacy = 1; break;
            case 'E': legacy = 0; break;
            case 'O': old_api = 1; legacy = 1; break;
            case 'V': g_verbose++; break;
            case 'h': default: usage(argv[0]); return opt == 'h' ? 0 : 2;
        }
    }

    /* текст фразы */
    buf_t text = {0};
    if (!stop_tts) {
        if (optind >= argc) { usage(argv[0]); return 2; }
        if (!(argc - optind == 1 && strcmp(argv[optind], "-") == 0)) {
            for (int i = optind; i < argc; i++) {
                if (i > optind) b_put(&text, " ", 1);
                b_put(&text, argv[i], strlen(argv[i]));
            }
        } else {
            /* "-" — фраза из stdin */
            char tmp[4096];
            size_t n;
            while ((n = fread(tmp, 1, sizeof tmp, stdin)) > 0) b_put(&text, tmp, n);
            while (text.len && (text.p[text.len - 1] == '\n' || text.p[text.len - 1] == '\r')) text.len--;
        }
        b_put(&text, "", 1);
        if (text.len <= 1) { usage(argv[0]); return 2; }
    }

    /* порт */
    if (port <= 0) {
        static const char* cfgs[] = {"/system/vendor/quasar/quasar.cfg", "/system/vendor/quasar/config/quasar.cfg",
                                     "/vendor/quasar/quasar.cfg", "/data/quasar/quasar.cfg", NULL};
        if (cfg) port = port_from_config(cfg);
        else
            for (int i = 0; cfgs[i] && port <= 0; i++) {
                port = port_from_config(cfgs[i]);
                if (port > 0) vlog("порт aliced из %s: %d", cfgs[i], port);
            }
        if (port <= 0) { port = 9875; vlog("порт aliced не найден в конфиге, беру %d", port); }
    }

    /* ---- собираем сообщение ---- */
    char reqid[37];
    make_uuid(reqid);

    buf_t acm = {0}, vincall = {0};
    if (stop_tts) {
        pb_uint(&acm, ACM_METHOD, ACM_STOP_TTS);
    } else if (vocalize) {
        buf_t vd = {0};
        pb_str(&vd, VD_TEXT, (const char*)text.p);
        pb_uint(&vd, VD_MODE, append ? 1 : 2);
        pb_uint(&acm, ACM_METHOD, ACM_START_VOCALIZE);
        pb_msg(&acm, ACM_VOCALIZE_DIRECTIVE, &vd);
        b_free(&vd);
    } else {
        buf_t ev = {0};
        b_put(&ev, "{\"text\":\"", 9);
        if (!raw && prefix && *prefix) {
            json_escape(&ev, prefix);
            b_put(&ev, " ", 1);
        }
        json_escape(&ev, (const char*)text.p);
        b_put(&ev, "\",\"type\":\"text_input\"}", 22);
        b_put(&ev, "", 1);
        vlog("event_json: %s", (const char*)ev.p);

        buf_t es = {0};
        pb_uint(&es, ES_EVENT, ES_EVENT_DIRECTIVE);
        pb_uint(&es, ES_SOURCE, ES_SOURCE_SOFTWARE);
        pb_uint(&es, ES_TYPE, ES_TYPE_TEXT);
        pb_str(&es, ES_ID, "");

        /* как VinsRequest::convertToVinsRequestProtobuf с дефолтами из vins_request.h */
        buf_t vr = {0};
        pb_str(&vr, VR_ID, reqid);
        pb_str(&vr, VR_EVENT_JSON, (const char*)ev.p);
        pb_uint(&vr, VR_RESET_SESSION, 0);
        pb_uint(&vr, VR_IS_SILENT, 1);
        pb_uint(&vr, VR_IS_ENQUEUED, 0);
        pb_uint(&vr, VR_IS_PARALLEL, 0);
        pb_uint(&vr, VR_IGNORE_ANSWER, 0);
        /* как у будильников и серверных действий: не отказывать, пока применяется критическое обновление */
        pb_uint(&vr, VR_IGNORE_CRITICAL_UPDATE, 1);
        pb_uint(&vr, VR_VOICE_SESSION, 1); /* без voice_session ответ не озвучивается */
        pb_msg(&vr, VR_EVENT_SOURCE, &es);

        pb_uint(&acm, ACM_METHOD, ACM_START_REQUEST);
        pb_msg(&acm, ACM_VINS_REQUEST, &vr);
        pb_uint(&acm, ACM_EVENTS, 1);
        b_free(&ev); b_free(&es); b_free(&vr);

        /* очень старые прошивки (без Remoting): QuasarMessage{request_id, vins_call{text_input}} */
        buf_t q = {0}, vcm = {0};
        if (!raw && prefix && *prefix) {
            b_put(&q, prefix, strlen(prefix));
            b_put(&q, " ", 1);
        }
        b_put(&q, text.p, strlen((const char*)text.p));
        pb_bytes(&vcm, VC_TEXT_INPUT, q.p, q.len);
        pb_str(&vincall, QM_REQUEST_ID, reqid);
        pb_msg(&vincall, QM_VINS_CALL, &vcm);
        b_free(&q); b_free(&vcm);
    }

    buf_t rem = {0};
    pb_str(&rem, RM_REMOTE_OBJECT_ID, "AliceCapability");
    pb_msg(&rem, RM_ALICE_CAP_METHOD, &acm);
    b_free(&acm);

    /* ---- соединение ---- */
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) die("socket: %s", strerror(errno));
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &sa.sin_addr) != 1) die("неверный адрес: %s", host);
    if (connect(fd, (struct sockaddr*)&sa, sizeof sa) < 0) die("connect %s:%d: %s", host, port, strerror(errno));
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    vlog("подключено к %s:%d", host, port);

    /* ---- определение формата IPC ----
     * Сразу после подключения aliced присылает свои сообщения (alice_state и др.).
     * Новые прошивки шлют конверт {252,253}, старые — обычные поля QuasarMessage. */
    buf_t in = {0};
    if (legacy < 0) {
        long long end = now_ms() + 2000;
        while (legacy < 0) {
            long long left = end - now_ms();
            if (left <= 0) break;
            struct pollfd pf = {fd, POLLIN, 0};
            int pr = poll(&pf, 1, (int)left);
            if (pr < 0) { if (errno == EINTR) continue; die("poll: %s", strerror(errno)); }
            if (pr == 0) break;
            char tmp[65536];
            ssize_t r = recv(fd, tmp, sizeof tmp, 0);
            if (r <= 0) die("соединение закрыто сервером");
            b_put(&in, tmp, (size_t)r);
            if (in.len >= 4) {
                uint32_t len = in.p[0] | (in.p[1] << 8) | (in.p[2] << 16) | ((uint32_t)in.p[3] << 24);
                if (in.len - 4 >= len) {
                    pb_field_t x;
                    legacy = pb_find(in.p + 4, len, QM_ENV_TYPE, &x) ? 0 : 1;
                }
            }
        }
        if (legacy < 0) vlog("формат IPC не определён — отправляю в обоих форматах");
        else vlog("формат IPC: %s", legacy ? "старый (remoting=210)" : "конверт 252/253");
    }

    /* отправленные кадры храним — для повтора запроса, если станция не готова */
    buf_t qm_old = {0}, qm_env = {0};
    if (old_api && vincall.len) {
        /* -O: только vins_call (прошивки без Remoting) */
        if (send_frame(fd, &vincall) < 0) die("send: %s", strerror(errno));
        vincall_sent = 1;
        vlog("отправлен vins_call (старый API)");
    } else if (legacy != 0) { /* старый формат (или неизвестно) */
        pb_msg(&qm_old, QM_REMOTING, &rem);
        if (send_frame(fd, &qm_old) < 0) die("send: %s", strerror(errno));
    }
    if (!vincall_sent && legacy != 1) { /* конверт (или неизвестно) */
        pb_msg(&qm_env, QM_ENV_PAYLOAD, &rem);
        pb_uint(&qm_env, QM_ENV_TYPE, QM_REMOTING);
        if (send_frame(fd, &qm_env) < 0) die("send: %s", strerror(errno));
    }
    vlog("запрос отправлен, request_id=%s", reqid);
    b_free(&rem);

    /* для -x / -v ответов с request_id нет */
    int need_reply = !stop_tts && !vocalize && timeout_s > 0;
    int need_tts = wait_tts && timeout_s > 0 && !stop_tts;
    if (!need_reply && !need_tts) {
        /* дать серверу прочитать данные до закрытия сокета */
        shutdown(fd, SHUT_WR);
        struct pollfd pf = {fd, POLLIN, 0};
        long long end = now_ms() + 300;
        char tmp[4096];
        while (now_ms() < end && poll(&pf, 1, 100) >= 0) {
            if ((pf.revents & POLLIN) && recv(fd, tmp, sizeof tmp, 0) <= 0) break;
        }
        close(fd);
        printf("OK\n");
        return 0;
    }

    /* ---- чтение ответов ---- */
    int rc = need_reply ? 1 : 0, got_reply = !need_reply, got_tts = !need_tts, tts_started = 0, printed = 0;
    long long start_ms = now_ms();
    long long reply_ms = got_reply ? start_ms : 0; /* момент ответа — от него ждём речь */
    size_t skip = in.len; /* байты, полученные до отправки запроса */
    /* Старый формат: если Remoting-запрос не подтверждён (ALICE_REQUEST_STARTED) за 3 с,
     * прошивка, видимо, ещё без Remoting — переотправляем через vins_call. */
    int remoting_ack = 0;
    long long fallback_ms = (!vincall_sent && legacy != 0 && vincall.len && need_reply) ? start_ms + 3000 : 0;

    /* «Станция не готова» (DeviceNotReady: идёт настройка/применение обновления, блокировка Алисы) —
     * обычно состояние временное, повторяем запрос раз в секунду, пока не истечёт -t. */
    long long retry_ms = 0;
    int retries = 0;

    while (!(got_reply && got_tts)) {
        if (retry_ms && now_ms() >= retry_ms) {
            char nid[37];
            make_uuid(nid);
            replace_id(&qm_old, reqid, nid);
            replace_id(&qm_env, reqid, nid);
            replace_id(&vincall, reqid, nid);
            memcpy(reqid, nid, sizeof nid);
            if (vincall_sent) {
                if (send_frame(fd, &vincall) < 0) die("send: %s", strerror(errno));
            } else {
                if (qm_old.len && send_frame(fd, &qm_old) < 0) die("send: %s", strerror(errno));
                if (qm_env.len && send_frame(fd, &qm_env) < 0) die("send: %s", strerror(errno));
            }
            retry_ms = 0;
            retries++;
            vlog("повтор запроса #%d, request_id=%s", retries, reqid);
        }
        if (fallback_ms && !remoting_ack && !vincall_sent && now_ms() >= fallback_ms) {
            vlog("нет подтверждения Remoting-запроса за 3 с — отправляю vins_call (старый API)");
            if (send_frame(fd, &vincall) < 0) die("send: %s", strerror(errno));
            vincall_sent = 1;
        }
        if (got_reply && !got_tts && !tts_started && now_ms() - reply_ms > 5000) {
            vlog("речь не началась за 5 с после ответа — завершаю");
            got_tts = 1;
            break;
        }
        /* ответ на запрос — не дольше timeout_s; конец речи — не дольше tts_timeout_s от ответа */
        long long deadline = got_reply ? reply_ms + (long long)tts_timeout_s * 1000
                                       : start_ms + (long long)timeout_s * 1000;
        long long left = deadline - now_ms();
        if (left <= 0) {
            fprintf(stderr, "alice_say: таймаут (%d с) — %s\n", got_reply ? tts_timeout_s : timeout_s,
                    !got_reply ? "нет ответа на запрос" : "не дождались окончания речи");
            if (got_reply) rc = 0; /* запрос выполнен, просто не дождались TTS */
            break;
        }
        struct pollfd pf = {fd, POLLIN, 0};
        int pr = poll(&pf, 1, (int)(left > 500 ? 500 : left));
        if (pr < 0) { if (errno == EINTR) continue; die("poll: %s", strerror(errno)); }
        if (pr == 0) continue;
        char tmp[65536];
        ssize_t r = recv(fd, tmp, sizeof tmp, 0);
        if (r <= 0) { fprintf(stderr, "alice_say: соединение закрыто сервером\n"); break; }
        b_put(&in, tmp, (size_t)r);

        size_t off = 0;
        while (in.len - off >= 4) {
            const uint8_t* h = in.p + off;
            uint32_t len = h[0] | (h[1] << 8) | (h[2] << 16) | ((uint32_t)h[3] << 24);
            if (len > 64u * 1024 * 1024) die("битый кадр (len=%u)", len);
            if (in.len - off - 4 < len) break;
            const uint8_t* m = h + 4;
            off += 4 + len;

            pb_field_t rf, f, env_t, env_p, st;
            int is_rem, is_state;
            if (pb_find(m, len, QM_ENV_TYPE, &env_t) && env_t.wt == 0) {
                /* новый формат: 253 = номер поля, 252 = его содержимое */
                int has_p = pb_find(m, len, QM_ENV_PAYLOAD, &env_p) && env_p.wt == 2;
                is_rem = has_p && env_t.v == QM_REMOTING;
                is_state = has_p && env_t.v == QM_ALICE_STATE;
                if (is_rem) rf = env_p;
                if (is_state) st = env_p;
                if (!is_rem) vlog("сообщение (обёртка) для поля QuasarMessage #%llu, %u байт", (unsigned long long)env_t.v, len);
            } else {
                is_rem = pb_find(m, len, QM_REMOTING, &rf) && rf.wt == 2;
                is_state = pb_find(m, len, QM_ALICE_STATE, &st) && st.wt == 2;
            }
            /* кадры, пришедшие до отправки запроса (начальное состояние) — не учитываем */
            if (skip) {
                size_t fl = 4 + (size_t)len;
                if (skip >= fl) { skip -= fl; vlog("пропускаю кадр, полученный до запроса"); continue; }
                skip = 0;
            }
            if (is_state) {
                vlog("alice_state:");
                handle_state(st.d, st.n, reqid, print_json, got_reply, &printed, &tts_started, &got_tts);
            }
            if (!is_rem && is_state) continue;
            /* ответ старого API на vins_call */
            pb_field_t vcr;
            if (!is_rem && vincall_sent && pb_find(m, len, QM_VINS_CALL_RESPONSE, &vcr) && vcr.wt == 2) {
                pb_field_t rid, sf, js, ec, et;
                if (pb_find(m, len, QM_REQUEST_ID, &rid) && rid.wt == 2 && rid.n && (rid.n != 36 || memcmp(rid.d, reqid, 36) != 0)) {
                    vlog("vins_call_response для чужого request_id, пропускаю");
                    continue;
                }
                int status = pb_find(vcr.d, vcr.n, VCR_STATUS, &sf) && sf.wt == 0 ? (int)sf.v : 0;
                vlog("vins_call_response: status=%d", status);
                if (print_json && pb_find(vcr.d, vcr.n, VCR_VINS_RESPONSE, &js) && js.wt == 2 && js.n) {
                    printf("%.*s\n", (int)js.n, (const char*)js.d);
                    printed = 1;
                }
                if (status != 0) {
                    int hc = pb_find(vcr.d, vcr.n, VCR_ERROR_CODE, &ec) && ec.wt == 2;
                    int ht = pb_find(vcr.d, vcr.n, VCR_ERROR_TEXT, &et) && et.wt == 2;
                    if (hc && memmem(ec.d, ec.n, "NotReady", 8) &&
                        now_ms() + 1000 < start_ms + (long long)timeout_s * 1000) {
                        if (!retries)
                            fprintf(stderr, "alice_say: станция не готова (%.*s), повторяю запрос...\n",
                                    ht ? (int)et.n : 0, ht ? (const char*)et.d : "");
                        retry_ms = now_ms() + 1000;
                        continue;
                    }
                }
                got_reply = 1;
                reply_ms = now_ms();
                if (status == 0) {
                    rc = 0;
                } else {
                    int hc = pb_find(vcr.d, vcr.n, VCR_ERROR_CODE, &ec) && ec.wt == 2;
                    int ht = pb_find(vcr.d, vcr.n, VCR_ERROR_TEXT, &et) && et.wt == 2;
                    fprintf(stderr, "alice_say: ошибка Алисы (%.*s): %.*s\n", hc ? (int)ec.n : 0, hc ? (const char*)ec.d : "",
                            ht ? (int)et.n : 0, ht ? (const char*)et.d : "");
                    got_tts = 1;
                    rc = 1;
                }
                continue;
            }
            if (!is_rem && g_verbose < 2 && pb_find(m, len, QM_ENV_TYPE, &env_t)) continue;
            if (!is_rem) {
                if (g_verbose) {
                    const uint8_t *p = m, *e = m + len;
                    pb_field_t x;
                    fprintf(stderr, "[alice_say] сообщение %u байт (не remoting), поля:", len);
                    while (pb_next(&p, e, &x) == 1) fprintf(stderr, " %u/%d", x.field, x.wt);
                    fputc('\n', stderr);
                    if (g_verbose > 1) {
                        for (uint32_t i = 0; i < len; i++) fprintf(stderr, "%02x%s", m[i], (i % 32 == 31) ? "\n" : " ");
                        fputc('\n', stderr);
                    }
                }
                continue;
            }
            pb_field_t oid;
            if (pb_find(rf.d, rf.n, RM_REMOTE_OBJECT_ID, &oid) && oid.wt == 2)
                vlog("remoting для '%.*s', %zu байт", (int)oid.n, (const char*)oid.d, rf.n);

            if (pb_find(rf.d, rf.n, RM_ALICE_REQ_EVENTS, &f) && f.wt == 2) {
                pb_field_t mf = {0}, idf = {0}, js = {0}, ec = {0}, et = {0};
                int method = pb_find(f.d, f.n, REV_METHOD, &mf) ? (int)mf.v : 0;
                int has_id = pb_find(f.d, f.n, REV_REQUEST_ID, &idf) && idf.wt == 2;
                if (has_id && (idf.n != 36 || memcmp(idf.d, reqid, 36) != 0)) {
                    vlog("событие запроса чужого id, пропускаю");
                    continue;
                }
                remoting_ack = 1;
                if (method == REV_STARTED) {
                    vlog("ALICE_REQUEST_STARTED");
                } else if (method == REV_COMPLETED) {
                    vlog("ALICE_REQUEST_COMPLETED");
                    if (print_json && pb_find(f.d, f.n, REV_VINS_RESPONSE_JSON, &js) && js.wt == 2) {
                        printf("%.*s\n", (int)js.n, (const char*)js.d);
                        printed = 1;
                    }
                    got_reply = 1;
                    rc = 0;
                    reply_ms = now_ms();
                } else if (method == REV_ERROR) {
                    int code = pb_find(f.d, f.n, REV_ERROR_CODE, &ec) ? (int)ec.v : -1;
                    int has_t = pb_find(f.d, f.n, REV_ERROR_TEXT, &et) && et.wt == 2;
                    if (code == 2 /* ErrorDeviceNotReady */ &&
                        now_ms() + 1000 < start_ms + (long long)timeout_s * 1000) {
                        if (!retries)
                            fprintf(stderr, "alice_say: станция не готова (%.*s), повторяю запрос...\n",
                                    has_t ? (int)et.n : 0, has_t ? (const char*)et.d : "");
                        retry_ms = now_ms() + 1000;
                        continue;
                    }
                    fprintf(stderr, "alice_say: ошибка Алисы (code=%d): %.*s\n", code,
                            has_t ? (int)et.n : 0, has_t ? (const char*)et.d : "");
                    got_reply = 1;
                    got_tts = 1;
                    rc = 1;
                }
            }
            if (pb_find(rf.d, rf.n, RM_ALICE_CAP_LISTENER, &f) && f.wt == 2) {
                pb_field_t mf;
                int method = pb_find(f.d, f.n, ACL_METHOD, &mf) ? (int)mf.v : 0;
                vlog("AliceCapabilityListener method=%d", method);
                if (method == ACL_TTS_STARTED) tts_started = 1;
                if (method == ACL_TTS_COMPLETED && (got_reply || tts_started)) got_tts = 1;
                pb_field_t ls;
                /* старые прошивки: смена состояния приходит как STATE_CHANGED{state: AliceState} */
                if (method == ACL_STATE_CHANGED && pb_find(f.d, f.n, ACL_STATE, &ls) && ls.wt == 2)
                    handle_state(ls.d, ls.n, reqid, print_json, got_reply, &printed, &tts_started, &got_tts);
            }
        }
        if (off) {
            memmove(in.p, in.p + off, in.len - off);
            in.len -= off;
        }
    }
    close(fd);
    b_free(&in);
    b_free(&text);
    if (rc == 0) printf("OK\n");
    return rc;
}
