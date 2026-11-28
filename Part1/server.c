/*
 * Part-I server: topic-based file distribution.
 *
 *   ./server <port> <topics_root_dir> [single|multi]
 *
 * single : clients are served one after another in the main thread.
 * multi  : (default) one detached POSIX worker thread per client.
 *
 * Protocol: client sends "GET <topic>\n"; server answers with
 * TOPC, one FILE frame per file of the topic, ENDT (see common.h).
 */
#include "common.h"

static char g_root[MAX_PATH_LEN];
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
    char line[MAX_LINE], dir[MAX_PATH_LEN], topic[MAX_FNAME + 1] = "-";
    const char *status = "error";
    Fault ft = { -1, 0 };
    FileList fl = { 0 };
    size_t *idx = NULL, cnt = 0;
    uint64_t *off = NULL;
    char *buf = malloc(PROTO_CHUNK);

    if (!buf) goto out;
    if (recv_line(fd, line, sizeof line) < 0) { status = "bad_request"; goto out; }
    if (strncmp(line, "GET ", 4) != 0) {
        send_err(fd, "expected: GET <topic>");
        status = "bad_request";
        goto out;
    }
    if (resolve_topic(g_root, line + 4, dir, sizeof dir, topic, sizeof topic) != 0) {
        send_err(fd, "unknown topic");
        snprintf(topic, sizeof topic, "%.200s", line + 4);
        status = "unknown_topic";
        goto out;
    }
    if (list_topic_files(dir, &fl) != 0 || select_range(&fl, 0, 0, &idx, &off, &cnt) != 0) {
        send_err(fd, "cannot read topic directory");
        goto out;
    }
    /* p = 0: Part-I never injects faults */
    int r = serve_selection(fd, dir, &fl, idx, off, cnt, 0.0, NULL, &ft, buf, PROTO_CHUNK);
    status = (r == XFER_OK) ? "ok" : "io_error";

out:
    close(fd);
    log_conn(id, peer, "GET", topic, fl.n, ft.sent, now_sec() - t0, status, NULL);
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
    if (argc < 3 || argc > 4) {
        fprintf(stderr, "Usage: %s <port> <topics_root_dir> [single|multi]\n", argv[0]);
        return 1;
    }
    int port = parse_port(argv[1]);
    if (port < 0) { fprintf(stderr, "Invalid port: %s\n", argv[1]); return 1; }
    if (!is_directory(argv[2])) {
        fprintf(stderr, "Topics root is not a directory: %s\n", argv[2]);
        return 1;
    }
    snprintf(g_root, sizeof g_root, "%s", argv[2]);

    int multi = 1;
    if (argc == 4) {
        if (!strcmp(argv[3], "single")) multi = 0;
        else if (strcmp(argv[3], "multi") != 0) {
            fprintf(stderr, "Mode must be 'single' or 'multi'\n");
            return 1;
        }
    }

    signal(SIGPIPE, SIG_IGN);       /* a dead client must not kill us */
    int lfd = make_listener(port);
    if (lfd < 0) return 1;
    printf("[server] Part-I %s-threaded server listening on port %d, topics root %s\n",
           multi ? "multi" : "single", port, g_root);
    fflush(stdout);

    for (;;) {
        struct sockaddr_in ca;
        socklen_t cl = sizeof ca;
        int cfd = accept(lfd, (struct sockaddr *)&ca, &cl);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }
        pthread_mutex_lock(&g_id_mu);
        unsigned long id = ++g_next_id;
        pthread_mutex_unlock(&g_id_mu);
        char peer[64];
        peer_string(&ca, peer, sizeof peer);

        if (!multi) {                       /* sequential service */
            handle_client(cfd, peer, id);
            continue;
        }
        ConnArg *a = malloc(sizeof *a);
        if (!a) { close(cfd); continue; }
        a->fd = cfd;
        a->id = id;
        snprintf(a->peer, sizeof a->peer, "%s", peer);
        pthread_t th;
        if (pthread_create(&th, NULL, worker, a) != 0) {
            perror("pthread_create");
            handle_client(cfd, peer, id);   /* fall back to inline service */
            free(a);
        } else {
            pthread_detach(th);
        }
    }
}
