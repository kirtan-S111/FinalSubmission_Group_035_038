/*
 * Part-II Case 2 Enhanced server: session management + performance
 * enhancements.
 *
 *   ./server <port> <topics_root_dir> <failure_probability>
 *
 * Requests (GET and RESUME are identical to Case 2, so a Case 2 client
 * also works against this server):
 *   GET <topic>
 *   RESUME <offset> <topic>/<file>
 *   LIST <topic>                 -> TOPC, one ENTR per file, ENDT
 *   BATCH <n> <topic>            -> followed by n lines "<offset> <file>";
 *                                   the server sends exactly those files,
 *                                   each from its offset (one parallel
 *                                   connection of the enhanced client)
 *
 * Enhancements compared to Case 2:
 *   1. Parallel TCP connections: the client opens several BATCH
 *      connections at once; each one is served by its own thread and has
 *      its own independent fault-injection decision.
 *   2. Larger I/O buffer (256 KiB instead of 64 KiB) and larger kernel
 *      socket buffers (SO_SNDBUF 2 MiB) -> fewer system calls.
 *   3. Socket mode: blocking sockets were chosen. With one thread per
 *      connection a blocking send() simply parks that thread while the
 *      others continue, so non-blocking I/O would add an event loop and
 *      partial-write bookkeeping without increasing throughput.
 */
#include "common.h"

#define ENH_CHUNK     (256 * 1024)
#define ENH_SOCKBUF   (2 * 1024 * 1024)
#define MAX_BATCH     1000000

static char g_root[MAX_PATH_LEN];
static double g_fail_p;
static unsigned g_seed;
static unsigned long g_next_id = 0;
static pthread_mutex_t g_id_mu = PTHREAD_MUTEX_INITIALIZER;

typedef struct {
    int fd;
    unsigned long id;
    char peer[64];
} ConnArg;

static void handle_client(int fd, const char *peer, unsigned long id)
{
    double t0 = now_sec();
    unsigned seed = g_seed ^ (unsigned)(id * 2654435761u);
    char line[MAX_LINE], dir[MAX_PATH_LEN], topic[MAX_FNAME + 1] = "-";
    char note[MAX_FNAME + 64] = "";
    const char *status = "error", *req = "?";
    Fault ft = { -1, 0 };
    FileList fl = { 0 };
    size_t *idx = NULL, cnt = 0;
    uint64_t *off = NULL;
    char *buf = malloc(ENH_CHUNK);
    int r = XFER_IO_ERR;
    const char *topic_req = NULL, *file_req = NULL;
    uint64_t resume_off = 0;
    long batch_n = -1;

    int sb = ENH_SOCKBUF;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sb, sizeof sb);

    if (!buf) goto out;
    if (recv_line(fd, line, sizeof line) < 0) { status = "bad_request"; goto out; }

    if (!strncmp(line, "GET ", 4)) {
        req = "GET";
        topic_req = line + 4;
    } else if (!strncmp(line, "LIST ", 5)) {
        req = "LIST";
        topic_req = line + 5;
    } else if (!strncmp(line, "RESUME ", 7) || !strncmp(line, "BATCH ", 6)) {
        int is_batch = line[0] == 'B';
        req = is_batch ? "BATCH" : "RESUME";
        char *start = line + (is_batch ? 6 : 7), *end;
        errno = 0;
        unsigned long long v = strtoull(start, &end, 10);
        if (end == start || *end != ' ' || errno) {
            send_err(fd, "malformed request");
            status = "bad_request";
            goto out;
        }
        if (is_batch) {
            if (v > MAX_BATCH) { send_err(fd, "batch too large"); status = "bad_request"; goto out; }
            batch_n = (long)v;
            topic_req = end + 1;
        } else {
            char *slash = strchr(end + 1, '/');
            if (!slash) { send_err(fd, "malformed RESUME"); status = "bad_request"; goto out; }
            *slash = '\0';
            resume_off = v;
            topic_req = end + 1;
            file_req = slash + 1;
        }
    } else {
        send_err(fd, "unknown request");
        status = "bad_request";
        goto out;
    }

    if (resolve_topic(g_root, topic_req, dir, sizeof dir, topic, sizeof topic) != 0) {
        send_err(fd, "unknown topic");
        snprintf(topic, sizeof topic, "%.200s", topic_req);
        status = "unknown_topic";
        goto out;
    }
    if (list_topic_files(dir, &fl) != 0) {
        send_err(fd, "cannot read topic directory");
        goto out;
    }

    if (!strcmp(req, "LIST")) {
        int bad = send_counted(fd, "TOPC", (uint32_t)fl.n, fl.total);
        for (size_t i = 0; !bad && i < fl.n; i++) bad = send_entry(fd, &fl.v[i]);
        if (!bad) bad = send_counted(fd, "ENDT", (uint32_t)fl.n, fl.total);
        r = bad ? XFER_IO_ERR : XFER_OK;
        cnt = fl.n;
    } else if (batch_n >= 0) {
        /* read the n "<offset> <file>" lines of this connection's work */
        idx = malloc(((size_t)batch_n + 1) * sizeof *idx);
        off = malloc(((size_t)batch_n + 1) * sizeof *off);
        if (!idx || !off) goto out;
        long skipped = 0;
        for (long k = 0; k < batch_n; k++) {
            char item[MAX_LINE], *sp;
            if (recv_line(fd, item, sizeof item) < 0) { status = "bad_request"; goto out; }
            uint64_t o = strtoull(item, &sp, 10);
            long i = (*sp == ' ') ? find_file(&fl, sp + 1) : -1;
            if (i < 0) { skipped++; continue; }
            idx[cnt] = (size_t)i;
            off[cnt] = o > fl.v[i].size ? 0 : o;      /* invalid offset -> restart file */
            cnt++;
        }
        if (skipped) snprintf(note, sizeof note, "batch_unknown_files=%ld", skipped);
        r = serve_selection(fd, dir, &fl, idx, off, cnt, g_fail_p, &seed, &ft, buf, ENH_CHUNK);
    } else {
        size_t start = 0;
        if (file_req) {
            long i = find_file(&fl, file_req);
            if (i < 0) { resume_off = 0; snprintf(note, sizeof note, "checkpoint_file_unknown->restart_topic"); }
            else {
                start = (size_t)i;
                if (resume_off > fl.v[i].size) {
                    resume_off = 0;
                    snprintf(note, sizeof note, "checkpoint_offset_invalid->restart_file");
                } else {
                    snprintf(note, sizeof note, "resume:%s@%" PRIu64, fl.v[i].name, resume_off);
                }
            }
        }
        if (select_range(&fl, start, resume_off, &idx, &off, &cnt) != 0) goto out;
        r = serve_selection(fd, dir, &fl, idx, off, cnt, g_fail_p, &seed, &ft, buf, ENH_CHUNK);
    }
    status = r == XFER_OK ? "ok" : r == XFER_INJECTED ? "injected_failure" : "io_error";

out:
    if (r == XFER_INJECTED) abort_connection(fd);
    else close(fd);
    log_conn(id, peer, req, topic, cnt, ft.sent, now_sec() - t0, status, note);
    filelist_free(&fl);
    free(idx);
    free(off);
    free(buf);
}

static void *worker(void *arg)
{
    ConnArg *a = (ConnArg *)arg;
    handle_client(a->fd, a->peer, a->id);
    free(a);
    return NULL;
}

int main(int argc, char **argv)
{
    if (argc != 4) {
        fprintf(stderr, "Usage: %s <port> <topics_root_dir> <failure_probability>\n", argv[0]);
        return 1;
    }
    int port = parse_port(argv[1]);
    if (port < 0) { fprintf(stderr, "Invalid port: %s\n", argv[1]); return 1; }
    if (!is_directory(argv[2])) {
        fprintf(stderr, "Topics root is not a directory: %s\n", argv[2]);
        return 1;
    }
    g_fail_p = parse_probability(argv[3]);
    if (g_fail_p < 0) {
        fprintf(stderr, "failure_probability must be a number in [0, 1]\n");
        return 1;
    }
    snprintf(g_root, sizeof g_root, "%s", argv[2]);
    g_seed = initial_seed();

    signal(SIGPIPE, SIG_IGN);
    int lfd = make_listener(port);
    if (lfd < 0) return 1;
    printf("[server] Part-II Case 2 Enhanced on port %d, root %s, "
           "failure_probability=%.3f, seed=%u\n", port, g_root, g_fail_p, g_seed);
    fflush(stdout);

    for (;;) {
        struct sockaddr_in ca;
        socklen_t cl = sizeof ca;
        int cfd = accept(lfd, (struct sockaddr *)&ca, &cl);
        if (cfd < 0) {
            if (errno != EINTR) perror("accept");
            continue;
        }
        ConnArg *a = malloc(sizeof *a);
        if (!a) { close(cfd); continue; }
        pthread_mutex_lock(&g_id_mu);
        a->id = ++g_next_id;
        pthread_mutex_unlock(&g_id_mu);
        a->fd = cfd;
        peer_string(&ca, a->peer, sizeof a->peer);
        pthread_t th;
        if (pthread_create(&th, NULL, worker, a) != 0) {
            perror("pthread_create");
            close(cfd);
            free(a);
        } else {
            pthread_detach(th);
        }
    }
}
