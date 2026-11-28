/*
 * Part-II Case 2 Enhanced client: session management + parallel TCP
 * connections.
 *
 *   ./client <server_ip> <server_port> <topic> <output_dir> [connections]
 *
 * [connections] is optional (default 4, max 32), so the required
 * 4-argument invocation stays valid.
 *
 * 1. One LIST connection fetches the file list of the topic
 *    (name + size of every file).
 * 2. Files already complete in <output_dir>/<topic>/ are skipped.
 * 3. The remaining files are divided among K connections with the
 *    "longest processing time first" rule: biggest file first, always to
 *    the connection with the fewest bytes so far -> balanced byte load.
 * 4. Each connection runs in its own thread and sends
 *        BATCH <n> <topic>
 *        <offset> <file>      (one line per file still missing)
 *    Data is written to <file>.part and renamed to <file> when complete,
 *    so the files themselves need no reassembly step: every file arrives
 *    whole over exactly one connection.
 * 5. Session management / checkpoint: the checkpoint of a file is the
 *    length of its .part file (data is flushed before a reconnect). When
 *    a connection fails only THAT connection reconnects and asks again
 *    for its unfinished files, each from its checkpoint offset; the other
 *    connections are not affected. A restarted client also resumes.
 *
 * Optional environment: CLIENT_MAX_ATTEMPTS (default 1000 per connection).
 */
#include "common.h"

#define ENH_CHUNK    (256 * 1024)
#define ENH_SOCKBUF  (2 * 1024 * 1024)
#define MAX_CONNS    32

typedef struct {
    int         id;
    const char *host, *port, *topic;
    char        dir[MAX_PATH_LEN];
    FileEntry  *files;          /* files assigned to this connection */
    char       *done;
    size_t      n, remaining;
    uint64_t    assigned_bytes;
    int         max_attempts;
    /* results */
    int         attempts, failures, ok;
    uint64_t    rx, useful;
    uint32_t    completed;
    char        err[512];
} Worker;

static void tune_socket(int fd)
{
    int b = ENH_SOCKBUF;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &b, sizeof b);
}

static void on_progress(RecvCtx *c, const char *name, uint64_t off, uint64_t size, int complete)
{
    (void)off; (void)size;
    if (!complete) return;          /* the .part length is the checkpoint */
    Worker *w = (Worker *)c->user;
    for (size_t i = 0; i < w->n; i++) {
        if (!w->done[i] && !strcmp(w->files[i].name, name)) {
            w->done[i] = 1;
            w->remaining--;
            break;
        }
    }
}

static uint64_t part_offset(const char *dir, const FileEntry *fe)
{
    char p[FULL_PATH_LEN];
    struct stat st;
    snprintf(p, sizeof p, "%s/%s.part", dir, fe->name);
    if (stat(p, &st) != 0) return 0;
    return (uint64_t)st.st_size <= fe->size ? (uint64_t)st.st_size : 0;
}

static void *worker_main(void *arg)
{
    Worker *w = (Worker *)arg;
    RecvCtx c;
    memset(&c, 0, sizeof c);
    snprintf(c.dir, sizeof c.dir, "%s", w->dir);
    c.use_part = 1;
    c.progress = on_progress;
    c.user = w;
    c.bufsz = ENH_CHUNK;
    c.buf = malloc(ENH_CHUNK);
    size_t reqcap = 64 + w->n * (MAX_FNAME + 24);
    char *req = malloc(reqcap);
    if (!c.buf || !req) { snprintf(w->err, sizeof w->err, "out of memory"); goto end; }

    while (w->remaining > 0 && w->attempts < w->max_attempts) {
        w->attempts++;
        /* request = every unfinished file of this connection, from its checkpoint */
        size_t len = (size_t)snprintf(req, reqcap, "BATCH %zu %s\n", w->remaining, w->topic);
        for (size_t i = 0; i < w->n; i++) {
            if (w->done[i]) continue;
            len += (size_t)snprintf(req + len, reqcap - len, "%" PRIu64 " %s\n",
                                    part_offset(w->dir, &w->files[i]), w->files[i].name);
        }
        int fd = connect_to(w->host, w->port);
        if (fd < 0) { usleep(200 * 1000); continue; }
        tune_socket(fd);
        int r = send_all(fd, req, len) == 0 ? recv_frames(fd, &c) : RX_CONN_FAIL;
        close(fd);

        if (r == RX_FATAL) {
            snprintf(w->err, sizeof w->err, "server error: %.400s", c.errmsg);
            goto end;
        }
        if (r == RX_DONE && w->remaining > 0) {
            snprintf(w->err, sizeof w->err, "server skipped %zu files", w->remaining);
            goto end;
        }
        if (r != RX_DONE) {
            w->failures++;
            fprintf(stderr, "[client] connection %d failed (failure #%d), %zu files left"
                    " -> reconnecting and resuming\n", w->id, w->failures, w->remaining);
            usleep(50 * 1000);
        }
    }
    w->ok = (w->remaining == 0);
    if (!w->ok && !w->err[0]) snprintf(w->err, sizeof w->err, "too many attempts");
end:
    w->rx = c.rx_payload;
    w->useful = c.useful;
    w->completed = c.files_completed;
    free(c.buf);
    free(req);
    return NULL;
}

static int cmp_size_desc(const void *a, const void *b)
{
    uint64_t x = ((const FileEntry *)a)->size, y = ((const FileEntry *)b)->size;
    return x < y ? 1 : x > y ? -1 : 0;
}

int main(int argc, char **argv)
{
    if (argc != 5 && argc != 6) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir> [connections]\n", argv[0]);
        return 1;
    }
    const char *host = argv[1], *port = argv[2], *topic = argv[3], *outdir = argv[4];
    int nconn = argc == 6 ? atoi(argv[5]) : 4;
    if (parse_port(port) < 0) { fprintf(stderr, "Invalid port: %s\n", port); return 1; }
    if (!is_safe_name(topic)) { fprintf(stderr, "Invalid topic name: %s\n", topic); return 1; }
    if (nconn < 1 || nconn > MAX_CONNS) { fprintf(stderr, "connections must be 1..%d\n", MAX_CONNS); return 1; }
    signal(SIGPIPE, SIG_IGN);
    int max_attempts = 1000;
    if (getenv("CLIENT_MAX_ATTEMPTS")) max_attempts = atoi(getenv("CLIENT_MAX_ATTEMPTS"));
    if (max_attempts < 1) max_attempts = 1;

    double t0 = now_sec();

    /* ---- 1. file list ---- */
    RecvCtx lc;
    if (recvctx_init(&lc, outdir, topic, 4096) != 0) return 1;
    FileList fl = { 0 };
    lc.list_out = &fl;
    int list_attempts = 0, r = RX_CONN_FAIL;
    char req[MAX_LINE];
    snprintf(req, sizeof req, "LIST %s\n", topic);
    while (r != RX_DONE && list_attempts < max_attempts) {
        list_attempts++;
        filelist_free(&fl);
        int fd = connect_to(host, port);
        if (fd < 0) { usleep(200 * 1000); continue; }
        r = send_all(fd, req, strlen(req)) == 0 ? recv_frames(fd, &lc) : RX_CONN_FAIL;
        close(fd);
        if (r == RX_FATAL) { fprintf(stderr, "[client] server error: %s\n", lc.errmsg); return 1; }
    }
    if (r != RX_DONE) { fprintf(stderr, "[client] could not get file list\n"); return 1; }

    /* ---- 2. skip files that are already complete ---- */
    FileEntry *todo = malloc((fl.n ? fl.n : 1) * sizeof *todo);
    size_t ntodo = 0;
    for (size_t i = 0; i < fl.n; i++) {
        char p[FULL_PATH_LEN];
        struct stat st;
        snprintf(p, sizeof p, "%s/%s", lc.dir, fl.v[i].name);
        if (stat(p, &st) == 0 && (uint64_t)st.st_size == fl.v[i].size) continue;
        todo[ntodo++] = fl.v[i];
    }

    /* ---- 3. LPT partition across connections ---- */
    if ((size_t)nconn > ntodo) nconn = ntodo ? (int)ntodo : 1;
    qsort(todo, ntodo, sizeof *todo, cmp_size_desc);
    Worker *ws = calloc((size_t)nconn, sizeof *ws);
    for (int k = 0; k < nconn; k++) {
        ws[k].id = k + 1;
        ws[k].host = host; ws[k].port = port; ws[k].topic = topic;
        snprintf(ws[k].dir, sizeof ws[k].dir, "%s", lc.dir);
        ws[k].files = malloc((ntodo ? ntodo : 1) * sizeof(FileEntry));
        ws[k].done = calloc(ntodo ? ntodo : 1, 1);
        ws[k].max_attempts = max_attempts;
    }
    for (size_t i = 0; i < ntodo; i++) {
        int best = 0;
        for (int k = 1; k < nconn; k++)
            if (ws[k].assigned_bytes < ws[best].assigned_bytes) best = k;
        ws[best].files[ws[best].n++] = todo[i];
        ws[best].assigned_bytes += todo[i].size;
    }
    for (int k = 0; k < nconn; k++) ws[k].remaining = ws[k].n;

    printf("[client] topic=%s: %zu files, %zu to download over %d parallel connections\n",
           topic, fl.n, ntodo, ntodo ? nconn : 0);
    fflush(stdout);

    /* ---- 4. run the connections in parallel ---- */
    pthread_t th[MAX_CONNS];
    for (int k = 0; k < nconn; k++)
        if (ws[k].n) pthread_create(&th[k], NULL, worker_main, &ws[k]);
    for (int k = 0; k < nconn; k++)
        if (ws[k].n) pthread_join(th[k], NULL);
    double secs = now_sec() - t0;

    /* ---- 5. totals ---- */
    int ok = 1, attempts = list_attempts;
    uint64_t rx = 0, useful = 0;
    for (int k = 0; k < nconn; k++) {
        if (!ws[k].n) continue;
        if (!ws[k].ok) { ok = 0; fprintf(stderr, "[client] connection %d: %s\n", ws[k].id, ws[k].err); }
        attempts += ws[k].attempts;
        rx += ws[k].rx;
        useful += ws[k].useful;
    }
    if (!ok) return 1;
    print_result(topic, (uint32_t)fl.n, useful, rx, attempts, secs);

    for (int k = 0; k < nconn; k++) { free(ws[k].files); free(ws[k].done); }
    free(ws);
    free(todo);
    filelist_free(&fl);
    free(lc.buf);
    return 0;
}
