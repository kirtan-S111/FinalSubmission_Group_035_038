/*
 * Part-II Case 1 client: no session management.
 *
 *   ./client <server_ip> <server_port> <topic> <output_dir>
 *
 * When the connection fails, nothing about the progress is kept: the
 * client reconnects and requests the whole topic again, overwriting any
 * partially written files. Every byte received before the failure is
 * therefore redundant.
 *
 * Optional environment: CLIENT_MAX_ATTEMPTS (default 1000).
 */
#include "common.h"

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

    RecvCtx c;
    if (recvctx_init(&c, outdir, topic, PROTO_CHUNK) != 0) return 1;

    char req[MAX_LINE];
    snprintf(req, sizeof req, "GET %s\n", topic);

    double t0 = now_sec();
    int attempts = 0, done = 0, failures = 0;
    uint32_t topic_files = 0;
    uint64_t topic_bytes = 0;

    while (!done && attempts < max_attempts) {
        attempts++;
        int fd = connect_to(host, port);
        if (fd < 0) {
            fprintf(stderr, "[client] connect failed (attempt %d): %s\n", attempts, strerror(errno));
            usleep(200 * 1000);
            continue;
        }
        /* progress is NOT retained: forget everything about the last attempt */
        c.cur[0] = '\0';
        c.cur_hw = 0;
        c.files_completed = 0;

        int r = send_all(fd, req, strlen(req)) == 0 ? recv_frames(fd, &c) : RX_CONN_FAIL;
        close(fd);
        if (c.expect_bytes > topic_bytes) { topic_bytes = c.expect_bytes; topic_files = c.expect_files; }

        if (r == RX_DONE) {
            done = 1;
        } else if (r == RX_FATAL) {
            fprintf(stderr, "[client] server error: %s\n", c.errmsg);
            return 1;
        } else {
            failures++;
            fprintf(stderr, "[client] connection failed after %u files "
                    "(failure #%d) -> restarting topic from the beginning\n",
                    c.files_completed, failures);
            usleep(50 * 1000);
        }
    }
    double secs = now_sec() - t0;
    if (!done) {
        fprintf(stderr, "[client] giving up after %d attempts\n", attempts);
        return 1;
    }
    /* useful = the topic itself; everything else that arrived was wasted */
    print_result(topic, topic_files, topic_bytes, c.rx_payload, attempts, secs);
    free(c.buf);
    return 0;
}
