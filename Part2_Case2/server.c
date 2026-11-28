/*
 * Part-II Case 2 server: multi-threaded, fault injection, WITH session
 * management (checkpoint-based resume).
 *
 *   ./server <port> <topics_root_dir> <failure_probability>
 *
 * Requests:
 *   GET <topic>                      new transfer, all files
 *   RESUME <offset> <topic>/<file>   continue from a client checkpoint
 *
 * Checkpoint validation on RESUME:
 *   topic unknown                 -> ERR
 *   file not in topic             -> restart the topic from the first file
 *   offset > file size            -> restart that file from byte 0
 *   otherwise                     -> send <file> from <offset>, then every
 *                                    file after it (files are in sorted order)
 */
#include "common.h"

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
    size_t *idx = NULL, cnt = 0, start = 0;
    uint64_t *off = NULL, start_off = 0;
    char *buf = malloc(PROTO_CHUNK);
    int r = XFER_IO_ERR;
    const char *topic_req, *file_req = NULL;

    if (!buf) goto out;
    if (recv_line(fd, line, sizeof line) < 0) { status = "bad_request"; goto out; }

    if (!strncmp(line, "GET ", 4)) {
        req = "GET";
        topic_req = line + 4;
    } else if (!strncmp(line, "RESUME ", 7)) {
        req = "RESUME";
        char *end, *slash;
        errno = 0;
        start_off = strtoull(line + 7, &end, 10);
        if (end == line + 7 || *end != ' ' || errno ||
            (slash = strchr(end + 1, '/')) == NULL) {
            send_err(fd, "expected: RESUME <offset> <topic>/<file>");
            status = "bad_request";
            goto out;
        }
        *slash = '\0';
        topic_req = end + 1;
        file_req = slash + 1;
    } else {
        send_err(fd, "expected: GET <topic> or RESUME <offset> <topic>/<file>");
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

    if (file_req) {                                   /* validate checkpoint */
        long i = find_file(&fl, file_req);
        if (i < 0) {
            start = 0; start_off = 0;
            snprintf(note, sizeof note, "checkpoint_file_unknown->restart_topic");
        } else if (start_off > fl.v[i].size) {
            start = (size_t)i; start_off = 0;
            snprintf(note, sizeof note, "checkpoint_offset_invalid->restart_file:%s", fl.v[i].name);
        } else {
            start = (size_t)i;
            snprintf(note, sizeof note, "resume:%s@%" PRIu64, fl.v[i].name, start_off);
        }
    }
    if (select_range(&fl, start, start_off, &idx, &off, &cnt) != 0) goto out;

    r = serve_selection(fd, dir, &fl, idx, off, cnt, g_fail_p, &seed, &ft, buf, PROTO_CHUNK);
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
    printf("[server] Part-II Case 2 (session management) on port %d, root %s, "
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
