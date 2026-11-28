/*
 * Part-II Case 2 client: session management with checkpoints.
 *
 *   ./client <server_ip> <server_port> <topic> <output_dir>
 *
 * Checkpoint = (topic, current file name, byte offset already on disk),
 * kept in memory and saved in <output_dir>/<topic>/.checkpoint.
 *   - In memory it is updated after every completed file and at the exact
 *     byte where a connection fails, so a reconnect resends nothing that
 *     already arrived.
 *   - On disk it is saved after every CHECKPOINT_BYTES of received data
 *     (default 1 MiB; checked inside large files and at file boundaries)
 *     and at every connection failure. Saving after every single small
 *     image cost ~0.4 ms per file in our tests, so the byte interval is
 *     the chosen strategy (design doc section 22.2).
 * File data is flushed to the file BEFORE the checkpoint is written, so
 * the checkpoint never points past data that is really on disk. The
 * checkpoint file is replaced atomically (write temp file + rename).
 *
 * After a failure the client reconnects and sends
 *     RESUME <offset> <topic>/<file>
 * and only the missing bytes are transferred again. Because the
 * checkpoint is a file, a client that is killed and started again with
 * the same arguments also resumes. It is deleted when the topic is done.
 *
 * Optional environment: CLIENT_MAX_ATTEMPTS (default 1000),
 *                       CHECKPOINT_BYTES   (default 1048576).
 */
#include "common.h"

typedef struct {
    char     topic[MAX_FNAME + 1];
    char     file[MAX_FNAME + 1];
    uint64_t off;
    int      valid;
    uint64_t saved_at;      /* rx_payload when last written to disk */
    uint64_t every;         /* CHECKPOINT_BYTES */
    char     path[MAX_PATH_LEN];
    char     tmp[MAX_PATH_LEN + 8];
} Checkpoint;

static void cp_save(Checkpoint *cp)
{
    FILE *f = fopen(cp->tmp, "w");
    if (!f) return;
    fprintf(f, "TOPIC %s\nFILE %s\nOFFSET %" PRIu64 "\n", cp->topic, cp->file, cp->off);
    if (fclose(f) == 0) rename(cp->tmp, cp->path);
}

static void cp_load(Checkpoint *cp, const char *topic)
{
    FILE *f = fopen(cp->path, "r");
    if (!f) return;
    char line[MAX_LINE], t[MAX_FNAME + 1] = "", fn[MAX_FNAME + 1] = "";
    uint64_t off = 0;
    int have_off = 0;
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\r\n")] = '\0';
        if (!strncmp(line, "TOPIC ", 6)) snprintf(t, sizeof t, "%.255s", line + 6);
        else if (!strncmp(line, "FILE ", 5)) snprintf(fn, sizeof fn, "%.255s", line + 5);
        else if (!strncmp(line, "OFFSET ", 7)) { off = strtoull(line + 7, NULL, 10); have_off = 1; }
    }
    fclose(f);
    if (!strcmp(t, topic) && is_safe_name(fn) && have_off) {
        snprintf(cp->file, sizeof cp->file, "%s", fn);
        cp->off = off;
        cp->valid = 1;
    }
}

/*
 * Receiver callback. complete == 0 means "periodic checkpoint inside a big
 * file" or "connection failed here": always persisted. complete == 1
 * (file finished) is persisted only once CHECKPOINT_BYTES have arrived
 * since the last save.
 */
static void on_progress(RecvCtx *c, const char *name, uint64_t off, uint64_t size, int complete)
{
    (void)size;
    Checkpoint *cp = (Checkpoint *)c->user;
    snprintf(cp->file, sizeof cp->file, "%s", name);
    cp->off = off;
    cp->valid = 1;
    if (!complete || c->rx_payload - cp->saved_at >= cp->every) {
        cp_save(cp);
        cp->saved_at = c->rx_payload;
    }
}

int main(int argc, char **argv)
{
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir>\n", argv[0]);
        return 1;
    }
    const char *host = argv[1], *port = argv[2], *topic = argv[3], *outdir = argv[4];
    if (parse_port(port) < 0) { fprintf(stderr, "Invalid port: %s\n", port); return 1; }
    if (!is_safe_name(topic)) { fprintf(stderr, "Invalid topic name: %s\n", topic); return 1; }
    signal(SIGPIPE, SIG_IGN);

    int max_attempts = 1000;
    if (getenv("CLIENT_MAX_ATTEMPTS")) max_attempts = atoi(getenv("CLIENT_MAX_ATTEMPTS"));
    if (max_attempts < 1) max_attempts = 1;
    uint64_t cp_every = 1024 * 1024;
    if (getenv("CHECKPOINT_BYTES")) cp_every = strtoull(getenv("CHECKPOINT_BYTES"), NULL, 10);

    RecvCtx c;
    if (recvctx_init(&c, outdir, topic, PROTO_CHUNK) != 0) return 1;
    Checkpoint cp;
    memset(&cp, 0, sizeof cp);
    snprintf(cp.topic, sizeof cp.topic, "%s", topic);
    snprintf(cp.path, sizeof cp.path, "%s/.checkpoint", c.dir);
    snprintf(cp.tmp, sizeof cp.tmp, "%s.tmp", cp.path);
    cp_load(&cp, topic);
    if (cp.valid)
        printf("[client] found checkpoint: file=%s offset=%" PRIu64 " -> resuming\n", cp.file, cp.off);

    c.progress = on_progress;
    c.user = &cp;
    c.checkpoint_every = cp_every;
    cp.every = cp_every ? cp_every : 1;

    double t0 = now_sec();
    int attempts = 0, done = 0, failures = 0;
    uint32_t files_total = 0;

    while (!done && attempts < max_attempts) {
        attempts++;
        char req[MAX_LINE];
        if (cp.valid) {
            /* never claim more than what is really on disk */
            char p[FULL_PATH_LEN];
            struct stat st;
            snprintf(p, sizeof p, "%s/%s", c.dir, cp.file);
            uint64_t disk = stat(p, &st) == 0 ? (uint64_t)st.st_size : 0;
            if (disk < cp.off) cp.off = disk;
            snprintf(req, sizeof req, "RESUME %" PRIu64 " %s/%s\n", cp.off, topic, cp.file);
        } else {
            snprintf(req, sizeof req, "GET %s\n", topic);
        }

        int fd = connect_to(host, port);
        if (fd < 0) {
            fprintf(stderr, "[client] connect failed (attempt %d): %s\n", attempts, strerror(errno));
            usleep(200 * 1000);
            continue;
        }
        uint32_t before = c.files_completed;
        int r = send_all(fd, req, strlen(req)) == 0 ? recv_frames(fd, &c) : RX_CONN_FAIL;
        close(fd);
        if (files_total == 0) files_total = c.expect_files;   /* first TOPC seen */

        if (r == RX_DONE) {
            done = 1;
        } else if (r == RX_FATAL) {
            fprintf(stderr, "[client] server error: %s\n", c.errmsg);
            return 1;
        } else {
            failures++;
            fprintf(stderr, "[client] connection failed (failure #%d, %u files this connection)"
                    " -> resume from %s @ %" PRIu64 "\n",
                    failures, c.files_completed - before,
                    cp.valid ? cp.file : "(start)", cp.off);
            usleep(50 * 1000);
        }
    }
    double secs = now_sec() - t0;
    if (!done) {
        fprintf(stderr, "[client] giving up after %d attempts (checkpoint kept)\n", attempts);
        return 1;
    }
    unlink(cp.path);                            /* transfer complete */
    print_result(topic, files_total, c.useful, c.rx_payload, attempts, secs);
    free(c.buf);
    return 0;
}
