/*
 * common.h  -  Shared code for the Fault Tolerant Topic-based File
 *              Distribution Service (IT305, Groups 035 & 038).
 *
 * The same header is copied into every case directory so that each
 * directory builds on its own with a plain `make`.
 *
 * ---------------------------------------------------------------------
 * WIRE PROTOCOL (all integers are big-endian / network byte order)
 * ---------------------------------------------------------------------
 * Client -> Server : one text request line terminated by '\n'
 *     GET <topic>                         every case
 *     RESUME <offset> <topic>/<file>      Part2_Case2 and Enhanced
 *     LIST <topic>                        Enhanced only
 *     BATCH <n> <topic>                   Enhanced only, followed by
 *       <offset> <file>     (n lines)     the files this connection wants
 *
 * Server -> Client : binary frames, each starting with a 4-byte tag
 *     "TOPC" u32 nfiles  u64 payload_bytes      what will be sent now
 *     "FILE" u32 namelen name u64 size u64 offset
 *            followed by exactly (size - offset) bytes of file data
 *     "ENTR" u32 namelen name u64 size          (LIST answer entries)
 *     "ENDT" u32 nfiles  u64 payload_bytes      transfer complete
 *     "ERR " u32 len     message                fatal error
 *
 * Because every FILE frame carries explicit lengths, binary data (JPEG
 * images) is never interpreted as a string.
 */
#ifndef COMMON_H
#define COMMON_H

#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE
#endif
#ifndef _XOPEN_SOURCE
#define _XOPEN_SOURCE 700
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <time.h>
#include <stdint.h>
#include <inttypes.h>
#include <dirent.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>

#define PROTO_CHUNK   (64 * 1024)   /* default I/O buffer size            */
#define MAX_LINE      4096          /* longest request line accepted      */
#define MAX_FNAME     255           /* longest file / topic name          */
#define MAX_PATH_LEN  4096
#define FULL_PATH_LEN (MAX_PATH_LEN + MAX_FNAME + 16) /* dir + "/" + name + ".part" */
#define RECV_TIMEOUT_SEC 30         /* client gives up on a silent socket */

/* ===================================================================== */
/*  Time                                                                  */
/* ===================================================================== */
static inline double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* ===================================================================== */
/*  Byte order helpers (portable: Linux and macOS)                        */
/* ===================================================================== */
static inline void put_u32(unsigned char *b, uint32_t v)
{
    b[0] = (unsigned char)(v >> 24); b[1] = (unsigned char)(v >> 16);
    b[2] = (unsigned char)(v >> 8);  b[3] = (unsigned char)v;
}
static inline uint32_t get_u32(const unsigned char *b)
{
    return ((uint32_t)b[0] << 24) | ((uint32_t)b[1] << 16) |
           ((uint32_t)b[2] << 8)  |  (uint32_t)b[3];
}
static inline void put_u64(unsigned char *b, uint64_t v)
{
    put_u32(b, (uint32_t)(v >> 32));
    put_u32(b + 4, (uint32_t)v);
}
static inline uint64_t get_u64(const unsigned char *b)
{
    return ((uint64_t)get_u32(b) << 32) | get_u32(b + 4);
}

/* ===================================================================== */
/*  Reliable socket I/O (TCP may deliver fewer bytes than requested)      */
/* ===================================================================== */
static inline int send_all(int fd, const void *buf, size_t n)
{
    const char *p = (const char *)buf;
    while (n > 0) {
        ssize_t k = send(fd, p, n, 0);
        if (k < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += k;
        n -= (size_t)k;
    }
    return 0;
}

/* returns 0 when exactly n bytes were read, -1 on error / EOF / timeout */
static inline int recv_all(int fd, void *buf, size_t n)
{
    char *p = (char *)buf;
    while (n > 0) {
        ssize_t k = recv(fd, p, n, 0);
        if (k < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (k == 0) return -1;          /* peer closed */
        p += k;
        n -= (size_t)k;
    }
    return 0;
}

/* reads one '\n'-terminated line (without the '\n'); -1 on error */
static inline int recv_line(int fd, char *buf, size_t max)
{
    size_t i = 0;
    for (;;) {
        char c;
        ssize_t k = recv(fd, &c, 1, 0);
        if (k < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (k == 0) return -1;
        if (c == '\n') break;
        if (i + 1 >= max) return -1;    /* line too long */
        buf[i++] = c;
    }
    if (i > 0 && buf[i - 1] == '\r') i--;
    buf[i] = '\0';
    return (int)i;
}

/* ===================================================================== */
/*  Names, paths, directories                                             */
/* ===================================================================== */
/* A topic or file name must be a single path component. */
static inline int is_safe_name(const char *s)
{
    size_t n = strlen(s);
    if (n == 0 || n > MAX_FNAME) return 0;
    if (!strcmp(s, ".") || !strcmp(s, "..")) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c == '/' || c == '\\' || c < 32 || c == 127) return 0;
    }
    return 1;
}

static inline int mkdir_p(const char *path)
{
    char tmp[MAX_PATH_LEN];
    if (snprintf(tmp, sizeof tmp, "%s", path) >= (int)sizeof tmp) return -1;
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
    return 0;
}

static inline int is_directory(const char *path)
{
    struct stat st;
    return stat(path, &st) == 0 && S_ISDIR(st.st_mode);
}

/*
 * The reference dataset (Animals-10, folder raw-img/) uses Italian folder
 * names. The table below (a corrected version of translate.py) lets a
 * client ask for either "gatto" or "cat". Matching is case-insensitive,
 * so "Gatto", "GATTO" and "gatto" are the same topic.
 */
static const char *TOPIC_ALIASES[][2] = {
    {"dog", "cane"},        {"horse", "cavallo"},  {"elephant", "elefante"},
    {"butterfly", "farfalla"}, {"chicken", "gallina"}, {"cat", "gatto"},
    {"cow", "mucca"},       {"sheep", "pecora"},   {"spider", "ragno"},
    {"squirrel", "scoiattolo"},
};

static inline int find_dir_ci(const char *root, const char *want,
                              char *path, size_t pathsz,
                              char *canon, size_t canonsz)
{
    DIR *d = opendir(root);
    if (!d) return -1;
    int found = -1;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] == '.') continue;
        if (strcasecmp(e->d_name, want) != 0) continue;
        char p[MAX_PATH_LEN];
        if (snprintf(p, sizeof p, "%s/%s", root, e->d_name) >= (int)sizeof p)
            continue;
        if (!is_directory(p)) continue;
        snprintf(path, pathsz, "%s", p);
        snprintf(canon, canonsz, "%s", e->d_name);
        found = 0;
        break;
    }
    closedir(d);
    return found;
}

/* Topic name -> directory path. Returns 0 on success. */
static inline int resolve_topic(const char *root, const char *req,
                                char *path, size_t pathsz,
                                char *canon, size_t canonsz)
{
    if (!is_safe_name(req)) return -1;
    if (find_dir_ci(root, req, path, pathsz, canon, canonsz) == 0) return 0;
    size_t n = sizeof TOPIC_ALIASES / sizeof TOPIC_ALIASES[0];
    for (size_t i = 0; i < n; i++) {
        const char *alt = NULL;
        if (!strcasecmp(req, TOPIC_ALIASES[i][0])) alt = TOPIC_ALIASES[i][1];
        else if (!strcasecmp(req, TOPIC_ALIASES[i][1])) alt = TOPIC_ALIASES[i][0];
        if (alt && find_dir_ci(root, alt, path, pathsz, canon, canonsz) == 0)
            return 0;
    }
    return -1;
}

/* ===================================================================== */
/*  Topic file list (sorted by name -> same order on every connection)   */
/* ===================================================================== */
typedef struct {
    char     name[MAX_FNAME + 1];
    uint64_t size;
} FileEntry;

typedef struct {
    FileEntry *v;
    size_t     n, cap;
    uint64_t   total;
} FileList;

static inline int fe_cmp(const void *a, const void *b)
{
    return strcmp(((const FileEntry *)a)->name, ((const FileEntry *)b)->name);
}

static inline int filelist_push(FileList *fl, const char *name, uint64_t size)
{
    if (fl->n == fl->cap) {
        size_t nc = fl->cap ? fl->cap * 2 : 256;
        FileEntry *nv = (FileEntry *)realloc(fl->v, nc * sizeof *nv);
        if (!nv) return -1;
        fl->v = nv;
        fl->cap = nc;
    }
    snprintf(fl->v[fl->n].name, sizeof fl->v[fl->n].name, "%s", name);
    fl->v[fl->n].size = size;
    fl->n++;
    fl->total += size;
    return 0;
}

static inline void filelist_free(FileList *fl)
{
    free(fl->v);
    memset(fl, 0, sizeof *fl);
}

/* Regular, non-hidden files only (skips .DS_Store etc.). */
static inline int list_topic_files(const char *dir, FileList *fl)
{
    memset(fl, 0, sizeof *fl);
    DIR *d = opendir(dir);
    if (!d) return -1;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] == '.') continue;
        if (strlen(e->d_name) > MAX_FNAME) continue;
        char p[MAX_PATH_LEN];
        if (snprintf(p, sizeof p, "%s/%s", dir, e->d_name) >= (int)sizeof p)
            continue;
        struct stat st;
        if (stat(p, &st) != 0 || !S_ISREG(st.st_mode)) continue;
        if (filelist_push(fl, e->d_name, (uint64_t)st.st_size) != 0) {
            closedir(d);
            filelist_free(fl);
            return -1;
        }
    }
    closedir(d);
    if (fl->n > 1) qsort(fl->v, fl->n, sizeof *fl->v, fe_cmp);
    return 0;
}

static inline long find_file(const FileList *fl, const char *name)
{
    if (fl->n == 0 || strlen(name) > MAX_FNAME) return -1;
    FileEntry key;
    snprintf(key.name, sizeof key.name, "%s", name);
    FileEntry *r = (FileEntry *)bsearch(&key, fl->v, fl->n, sizeof *fl->v, fe_cmp);
    return r ? (long)(r - fl->v) : -1;
}

/* ===================================================================== */
/*  Networking setup                                                      */
/* ===================================================================== */
static inline int parse_port(const char *s)
{
    char *end;
    long v = strtol(s, &end, 10);
    if (*s == '\0' || *end != '\0' || v < 1 || v > 65535) return -1;
    return (int)v;
}

static inline int make_listener(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        perror("bind"); close(fd); return -1;
    }
    if (listen(fd, 128) < 0) { perror("listen"); close(fd); return -1; }
    return fd;
}

static inline int connect_to(const char *host, const char *port)
{
    struct addrinfo hints, *res, *ai;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    int rc = getaddrinfo(host, port, &hints, &res);
    if (rc != 0) {
        fprintf(stderr, "[client] cannot resolve %s: %s\n", host, gai_strerror(rc));
        return -1;
    }
    int fd = -1;
    for (ai = res; ai; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0) {
        struct timeval tv = { RECV_TIMEOUT_SEC, 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    }
    return fd;
}

static inline void peer_string(const struct sockaddr_in *a, char *out, size_t n)
{
    char ip[INET_ADDRSTRLEN] = "?";
    inet_ntop(AF_INET, &a->sin_addr, ip, sizeof ip);
    snprintf(out, n, "%s:%u", ip, (unsigned)ntohs(a->sin_port));
}

/* ===================================================================== */
/*  Server side: frames                                                   */
/* ===================================================================== */
static inline int send_counted(int fd, const char tag[4], uint32_t n, uint64_t bytes)
{
    unsigned char b[16];
    memcpy(b, tag, 4);
    put_u32(b + 4, n);
    put_u64(b + 8, bytes);
    return send_all(fd, b, sizeof b);
}

static inline int send_err(int fd, const char *msg)
{
    unsigned char b[8];
    uint32_t len = (uint32_t)strlen(msg);
    memcpy(b, "ERR ", 4);
    put_u32(b + 4, len);
    if (send_all(fd, b, 8)) return -1;
    return send_all(fd, msg, len);
}

static inline int send_entry(int fd, const FileEntry *fe)
{
    unsigned char b[4 + 4 + MAX_FNAME + 8];
    uint32_t nl = (uint32_t)strlen(fe->name);
    memcpy(b, "ENTR", 4);
    put_u32(b + 4, nl);
    memcpy(b + 8, fe->name, nl);
    put_u64(b + 8 + nl, fe->size);
    return send_all(fd, b, 16 + nl);
}

/* ===================================================================== */
/*  Server side: fault injection                                          */
/* ===================================================================== */
/*
 * The failure decision is made ONCE per connection, just before the
 * first byte of file data is sent:
 *     r = uniform random in [0,1)   (rand_r with a per-connection seed)
 *     if r < failure_probability:
 *         fail_at = uniform random byte position in [0, payload)
 * where payload is the number of file-data bytes this connection is
 * about to send. When the sender reaches byte fail_at it sends nothing
 * more and aborts the connection with a TCP RST (SO_LINGER = 0), which
 * the client sees exactly like a real network failure.
 *
 * So failure_probability = probability that any one connection is
 * interrupted. Every reconnect gets a fresh, independent decision.
 */
typedef struct {
    int64_t  fail_at;   /* -1 = this connection will not fail */
    uint64_t sent;      /* file-data bytes sent on this connection */
} Fault;

enum { XFER_OK = 0, XFER_IO_ERR = -1, XFER_INJECTED = -2 };

static inline double rand_unit(unsigned *seed)
{
    return (double)rand_r(seed) / ((double)RAND_MAX + 1.0);
}

static inline uint64_t rand_u64(unsigned *seed)
{
    uint64_t r = 0;
    for (int i = 0; i < 4; i++)
        r = (r << 16) ^ (uint64_t)(rand_r(seed) & 0xFFFF);
    return r;
}

static inline void fault_plan(Fault *f, double p, uint64_t payload, unsigned *seed)
{
    f->sent = 0;
    f->fail_at = -1;
    if (p <= 0.0 || payload == 0) return;
    if (rand_unit(seed) < p)
        f->fail_at = (int64_t)(rand_u64(seed) % payload);
}

static inline void abort_connection(int fd)
{
    struct linger lg = { 1, 0 };   /* close() now sends RST */
    setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
    close(fd);
}

/* Sends one FILE frame starting at byte `off` of the file. */
static inline int send_file_frame(int fd, const char *dir, const FileEntry *fe,
                                  uint64_t off, Fault *ft,
                                  char *buf, size_t bufsz)
{
    char path[FULL_PATH_LEN];
    snprintf(path, sizeof path, "%s/%s", dir, fe->name);
    FILE *f = fopen(path, "rb");
    if (!f) return XFER_IO_ERR;
    if (off > 0 && fseeko(f, (off_t)off, SEEK_SET) != 0) {
        fclose(f);
        return XFER_IO_ERR;
    }

    unsigned char hdr[4 + 4 + MAX_FNAME + 16];
    uint32_t nl = (uint32_t)strlen(fe->name);
    memcpy(hdr, "FILE", 4);
    put_u32(hdr + 4, nl);
    memcpy(hdr + 8, fe->name, nl);
    put_u64(hdr + 8 + nl, fe->size);
    put_u64(hdr + 16 + nl, off);
    if (send_all(fd, hdr, 24 + nl)) { fclose(f); return XFER_IO_ERR; }

    uint64_t left = fe->size - off;
    while (left > 0) {
        size_t want = left < bufsz ? (size_t)left : bufsz;
        size_t got = fread(buf, 1, want, f);
        if (got == 0) { fclose(f); return XFER_IO_ERR; }

        if (ft->fail_at >= 0 && ft->sent + got > (uint64_t)ft->fail_at) {
            size_t part = (size_t)((uint64_t)ft->fail_at - ft->sent);
            if (part > 0 && send_all(fd, buf, part) == 0) ft->sent += part;
            fclose(f);
            return XFER_INJECTED;               /* fault injected here */
        }
        if (send_all(fd, buf, got)) { fclose(f); return XFER_IO_ERR; }
        ft->sent += got;
        left -= got;
    }
    fclose(f);
    return XFER_OK;
}

/*
 * Sends TOPC, then the selected files (idx[i] starting at off[i]), then
 * ENDT. Fault injection is planned over the whole selection.
 */
static inline int serve_selection(int fd, const char *dir, const FileList *fl,
                                  const size_t *idx, const uint64_t *off, size_t cnt,
                                  double p, unsigned *seed, Fault *ft,
                                  char *buf, size_t bufsz)
{
    uint64_t payload = 0;
    for (size_t i = 0; i < cnt; i++) payload += fl->v[idx[i]].size - off[i];
    fault_plan(ft, p, payload, seed);

    if (send_counted(fd, "TOPC", (uint32_t)cnt, payload)) return XFER_IO_ERR;
    for (size_t i = 0; i < cnt; i++) {
        int r = send_file_frame(fd, dir, &fl->v[idx[i]], off[i], ft, buf, bufsz);
        if (r != XFER_OK) return r;
    }
    if (send_counted(fd, "ENDT", (uint32_t)cnt, payload)) return XFER_IO_ERR;
    return XFER_OK;
}

/* Builds a selection = files [start .. n-1], first one from start_off. */
static inline int select_range(const FileList *fl, size_t start, uint64_t start_off,
                               size_t **idx, uint64_t **off, size_t *cnt)
{
    size_t c = start < fl->n ? fl->n - start : 0;
    *idx = (size_t *)malloc((c ? c : 1) * sizeof **idx);
    *off = (uint64_t *)calloc(c ? c : 1, sizeof **off);
    if (!*idx || !*off) { free(*idx); free(*off); return -1; }
    for (size_t i = 0; i < c; i++) (*idx)[i] = start + i;
    if (c > 0) (*off)[0] = start_off;
    *cnt = c;
    return 0;
}

/* ===================================================================== */
/*  Server side: logging (one line per connection, parsed by scripts)     */
/* ===================================================================== */
static pthread_mutex_t g_log_mu = PTHREAD_MUTEX_INITIALIZER;

static inline void log_conn(unsigned long id, const char *peer, const char *req,
                            const char *topic, size_t files, uint64_t sent,
                            double secs, const char *status, const char *note)
{
    pthread_mutex_lock(&g_log_mu);
    printf("[server] conn=%lu peer=%s req=%s topic=%s files=%zu bytes_sent=%" PRIu64
           " time=%.6f rate_MBps=%.3f status=%s%s%s\n",
           id, peer, req, topic, files, sent, secs,
           secs > 0 ? (double)sent / secs / 1e6 : 0.0, status,
           note && *note ? " note=" : "", note ? note : "");
    fflush(stdout);
    pthread_mutex_unlock(&g_log_mu);
}

/* ===================================================================== */
/*  Client side: frame receiver                                           */
/* ===================================================================== */
enum { RX_DONE = 0, RX_CONN_FAIL = -1, RX_FATAL = -2 };

typedef struct RecvCtx RecvCtx;
/* called every checkpoint_every bytes, at the end of each file and on failure */
typedef void (*progress_fn)(RecvCtx *c, const char *name, uint64_t off,
                            uint64_t size, int complete);

struct RecvCtx {
    char        dir[MAX_PATH_LEN];  /* <output_dir>/<topic>                 */
    int         use_part;           /* write name.part, rename when done    */
    uint64_t    checkpoint_every;   /* 0 = only at file end / failure       */
    progress_fn progress;
    void       *user;

    FileList   *list_out;           /* filled by ENTR frames (LIST)         */

    /* statistics (accumulate over all connections of this context) */
    uint64_t    rx_payload;         /* every file-data byte received        */
    uint64_t    useful;             /* bytes received for the first time    */
    uint32_t    files_completed;
    uint32_t    expect_files;       /* from the latest TOPC frame           */
    uint64_t    expect_bytes;

    char        cur[MAX_FNAME + 1]; /* high-water mark of the current file  */
    uint64_t    cur_hw;
    char        errmsg[512];

    unsigned char *buf;
    size_t      bufsz;
};

static inline int rx_fatal(RecvCtx *c, const char *msg)
{
    snprintf(c->errmsg, sizeof c->errmsg, "%s", msg);
    return RX_FATAL;
}

static inline int rx_file(int fd, RecvCtx *c)
{
    unsigned char b[16];
    char name[MAX_FNAME + 1];
    if (recv_all(fd, b, 4)) return RX_CONN_FAIL;
    uint32_t nl = get_u32(b);
    if (nl == 0 || nl > MAX_FNAME) return rx_fatal(c, "bad file name length");
    if (recv_all(fd, name, nl)) return RX_CONN_FAIL;
    name[nl] = '\0';
    if (recv_all(fd, b, 16)) return RX_CONN_FAIL;
    uint64_t size = get_u64(b), off = get_u64(b + 8);
    if (!is_safe_name(name) || off > size) return rx_fatal(c, "bad FILE header");

    char final_path[FULL_PATH_LEN], wpath[FULL_PATH_LEN + 8];
    snprintf(final_path, sizeof final_path, "%s/%s", c->dir, name);
    snprintf(wpath, sizeof wpath, "%s%s", final_path, c->use_part ? ".part" : "");

    FILE *f;
    if (off == 0) {
        f = fopen(wpath, "wb");
    } else {
        f = fopen(wpath, "r+b");               /* resume an existing file */
        if (f && (ftruncate(fileno(f), (off_t)off) != 0 ||
                  fseeko(f, (off_t)off, SEEK_SET) != 0)) {
            fclose(f);
            f = NULL;
        }
    }
    if (!f) {
        snprintf(c->errmsg, sizeof c->errmsg, "cannot open %.300s: %s", wpath, strerror(errno));
        return RX_FATAL;
    }

    if (strcmp(name, c->cur) != 0) {
        snprintf(c->cur, sizeof c->cur, "%s", name);
        c->cur_hw = off;
    }

    uint64_t pos = off, since_cp = 0;
    while (pos < size) {
        uint64_t rem = size - pos;
        size_t want = rem < c->bufsz ? (size_t)rem : c->bufsz;
        ssize_t k = recv(fd, c->buf, want, 0);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) {                           /* connection failed */
            fflush(f);
            fclose(f);
            if (c->progress) c->progress(c, name, pos, size, 0);
            return RX_CONN_FAIL;
        }
        if (fwrite(c->buf, 1, (size_t)k, f) != (size_t)k) {
            fclose(f);
            return rx_fatal(c, "disk write failed");
        }
        pos += (uint64_t)k;
        c->rx_payload += (uint64_t)k;
        if (pos > c->cur_hw) { c->useful += pos - c->cur_hw; c->cur_hw = pos; }
        since_cp += (uint64_t)k;
        if (c->checkpoint_every && since_cp >= c->checkpoint_every && pos < size) {
            fflush(f);                          /* data reaches the file first */
            since_cp = 0;
            if (c->progress) c->progress(c, name, pos, size, 0);
        }
    }
    if (fclose(f) != 0) return rx_fatal(c, "disk close failed");
    if (c->use_part && rename(wpath, final_path) != 0)
        return rx_fatal(c, "rename failed");
    c->files_completed++;
    if (c->progress) c->progress(c, name, size, size, 1);
    return 0;
}

/* Reads frames until ENDT (RX_DONE), a broken connection or an error. */
static inline int recv_frames(int fd, RecvCtx *c)
{
    unsigned char tag[4], b[12];
    for (;;) {
        if (recv_all(fd, tag, 4)) return RX_CONN_FAIL;
        if (!memcmp(tag, "FILE", 4)) {
            int r = rx_file(fd, c);
            if (r != 0) return r;
        } else if (!memcmp(tag, "TOPC", 4)) {
            if (recv_all(fd, b, 12)) return RX_CONN_FAIL;
            c->expect_files = get_u32(b);
            c->expect_bytes = get_u64(b + 4);
        } else if (!memcmp(tag, "ENDT", 4)) {
            if (recv_all(fd, b, 12)) return RX_CONN_FAIL;
            return RX_DONE;
        } else if (!memcmp(tag, "ENTR", 4)) {
            char name[MAX_FNAME + 1];
            if (recv_all(fd, b, 4)) return RX_CONN_FAIL;
            uint32_t nl = get_u32(b);
            if (nl == 0 || nl > MAX_FNAME) return rx_fatal(c, "bad ENTR");
            if (recv_all(fd, name, nl)) return RX_CONN_FAIL;
            name[nl] = '\0';
            if (recv_all(fd, b, 8)) return RX_CONN_FAIL;
            if (!is_safe_name(name)) return rx_fatal(c, "bad ENTR name");
            if (c->list_out && filelist_push(c->list_out, name, get_u64(b)))
                return rx_fatal(c, "out of memory");
        } else if (!memcmp(tag, "ERR ", 4)) {
            if (recv_all(fd, b, 4)) return RX_CONN_FAIL;
            uint32_t len = get_u32(b);
            if (len >= sizeof c->errmsg) len = sizeof c->errmsg - 1;
            if (recv_all(fd, c->errmsg, len)) return RX_CONN_FAIL;
            c->errmsg[len] = '\0';
            return RX_FATAL;
        } else {
            return rx_fatal(c, "unknown frame from server");
        }
    }
}

static inline int recvctx_init(RecvCtx *c, const char *outdir, const char *topic,
                               size_t bufsz)
{
    memset(c, 0, sizeof *c);
    if (snprintf(c->dir, sizeof c->dir, "%s/%s", outdir, topic) >= (int)sizeof c->dir)
        return -1;
    if (mkdir_p(c->dir) != 0) {
        fprintf(stderr, "[client] cannot create %s: %s\n", c->dir, strerror(errno));
        return -1;
    }
    c->bufsz = bufsz;
    c->buf = (unsigned char *)malloc(bufsz);
    return c->buf ? 0 : -1;
}

/*
 * Final statistics. The RESULT line is machine-readable and is parsed by
 * experiments/run_experiments.py:
 * RESULT,<topic>,<files>,<useful>,<received>,<redundant>,<attempts>,<secs>,<MB/s>
 */
static inline void print_result(const char *topic, uint32_t files, uint64_t useful,
                                uint64_t rx, int attempts, double secs)
{
    uint64_t redundant = rx > useful ? rx - useful : 0;
    double mbps = secs > 0 ? (double)useful / secs / 1e6 : 0.0;
    printf("[client] topic=%s files=%u useful_bytes=%" PRIu64 " received_bytes=%" PRIu64
           " redundant_bytes=%" PRIu64 " overhead=%.2f%% connections=%d time=%.6fs"
           " throughput=%.3fMB/s\n",
           topic, files, useful, rx, redundant,
           useful ? 100.0 * (double)redundant / (double)useful : 0.0,
           attempts, secs, mbps);
    printf("RESULT,%s,%u,%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%d,%.6f,%.3f\n",
           topic, files, useful, rx, redundant, attempts, secs, mbps);
    fflush(stdout);
}

static inline double parse_probability(const char *s)
{
    char *end;
    double p = strtod(s, &end);
    if (*s == '\0' || *end != '\0' || p < 0.0 || p > 1.0) return -1.0;
    return p;
}

static inline unsigned initial_seed(void)
{
    const char *e = getenv("FAULT_SEED");      /* reproducible experiments */
    if (e && *e) return (unsigned)strtoul(e, NULL, 10);
    return (unsigned)time(NULL) ^ (unsigned)getpid();
}

#endif /* COMMON_H */
