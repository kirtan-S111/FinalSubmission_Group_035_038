/*
 * Part-I client.
 *
 *   ./client <server_ip> <server_port> <topic> <output_dir>
 *
 * Requests one topic and stores every received file in
 * <output_dir>/<topic>/.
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

    RecvCtx c;
    if (recvctx_init(&c, outdir, topic, PROTO_CHUNK) != 0) return 1;

    double t0 = now_sec();
    int fd = connect_to(host, port);
    if (fd < 0) {
        fprintf(stderr, "[client] cannot connect to %s:%s: %s\n", host, port, strerror(errno));
        return 1;
    }

    char req[MAX_LINE];
    snprintf(req, sizeof req, "GET %s\n", topic);
    int r = send_all(fd, req, strlen(req)) == 0 ? recv_frames(fd, &c) : RX_CONN_FAIL;
    close(fd);
    double secs = now_sec() - t0;

    if (r == RX_FATAL) {
        fprintf(stderr, "[client] server error: %s\n", c.errmsg);
        return 1;
    }
    if (r != RX_DONE || c.files_completed != c.expect_files) {
        fprintf(stderr, "[client] connection lost: received %u of %u files\n",
                c.files_completed, c.expect_files);
        return 1;
    }
    print_result(topic, c.files_completed, c.rx_payload, c.rx_payload, 1, secs);
    free(c.buf);
    return 0;
}
