/*
 * Part-II Case 1 server: multi-threaded, fault injection, NO session
 * management.
 *
 *   ./server <port> <topics_root_dir> <failure_probability>
 *
 * Only "GET <topic>" is understood. The server keeps no state about a
 * transfer, so after an injected failure the client has to ask for the
 * whole topic again from the beginning.
 *
 * Fault injection (details in common.h): once per connection, with
 * probability <failure_probability>, the connection is reset at a
 * uniformly random byte of the data it was about to send.
 * Set FAULT_SEED=<n> in the environment for reproducible runs.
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
    unsigned seed = g_seed ^ (unsigned)(id * 2654435761u);   /* per-connection RNG */
    char line[MAX_LINE], dir[MAX_PATH_LEN], topic[MAX_FNAME + 1] = "-";
    const char *status = "error";
    Fault ft = { -1, 0 };
    FileList fl = { 0 };
    size_t *idx = NULL, cnt = 0;
    uint64_t *off = NULL;
    char *buf = malloc(PROTO_CHUNK);
    int r = XFER_IO_ERR;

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
    r = serve_selection(fd, dir, &fl, idx, off, cnt, g_fail_p, &seed, &ft, buf, PROTO_CHUNK);
    status = r == XFER_OK ? "ok" : r == XFER_INJECTED ? "injected_failure" : "io_error";

out:
    if (r == XFER_INJECTED) abort_connection(fd);   /* RST: simulated failure */
    else close(fd);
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
    printf("[server] Part-II Case 1 (no session management) on port %d, root %s, "
           "failure_probability=%.3f, seed=%u\n", port, g_root, g_fail_p, g_seed);
    if (g_fail_p >= 1.0)
        printf("[server] WARNING: p=1 interrupts every connection; Case 1 clients can never finish\n");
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
