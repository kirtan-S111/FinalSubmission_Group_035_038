# Fault Tolerant Topic-based File Distribution Service

IT305 Computer Networks – Socket Programming Project, Groups 035 & 038
(Gauswami Sumit, Gohel Himanshu, Madhav Bhatt, Kirtan S Chaudhari, Ayush L Donga, Harsh J Kodavala)

## 1. Project overview

A TCP file server written in C. The server is given a *topics root directory*; every
sub-directory is a topic and every regular file inside it belongs to that topic. A client
asks for one topic and receives all of its files into `<output_dir>/<topic>/`.

| Directory | What it implements |
|---|---|
| `Part1/` | Single-threaded **and** multi-threaded server (mode chosen on the command line), basic client |
| `Part2_Case1/` | Multi-threaded server with fault injection, **no session management** – client restarts the whole topic after a failure |
| `Part2_Case2/` | Fault injection + **session management**: checkpoint (topic, file, byte offset), resume from the offset |
| `Part2_Case2_Enhanced/` | Case 2 + **parallel TCP connections**, larger buffers; blocking sockets (decision explained in `server.c`) |
| `experiments/` | `run_experiments.py` – runs all measurements, writes CSVs and graphs to `Results/` |
| `Results/` | Measured CSV files and PNG graphs |

Each case directory contains its own `common.h` (identical copy: protocol, socket helpers,
fault injection, receiver), so every directory builds on its own.

The reference dataset (Animals-10, folder `raw-img/`) uses Italian folder names
(`cane`, `gatto`, …). Topic names are matched case-insensitively and the English names
from `translate.py` are accepted too, so `gatto`, `Gatto` and `cat` are the same topic.
Hidden files such as `.DS_Store` are ignored. No path, IP address or port is hard-coded.

## 2. Build instructions

Requirements: `gcc` (or clang), `make`, POSIX threads – Linux or macOS.

```sh
cd Part1 && make            # produces ./server and ./client
cd ../Part2_Case1 && make
cd ../Part2_Case2 && make
cd ../Part2_Case2_Enhanced && make
```
or `make` in the project root to build all four. `make clean` removes the executables.

In the examples below `TOPICS=/path/to/dataset/raw-img` (the folder that contains `cane/`,
`gatto/`, …). Quote the path if it contains spaces, e.g. `"$HOME/Downloads/dataset (1)/raw-img"`.

## 3. Run instructions – Part-I

```sh
./server <port> <topics_root_dir> [single|multi]     # default: multi
./client <server_ip> <server_port> <topic> <output_dir>
```
```sh
# terminal 1 (server node)
cd Part1 && ./server 9000 "$TOPICS" single      # or: multi
# terminal 2 (client node)
cd Part1 && ./client 127.0.0.1 9000 gatto ./downloads
# -> files in ./downloads/gatto/
```
The client prints a summary line and a machine-readable `RESULT,...` line. The server prints one
line per connection (`bytes_sent`, `time`, `rate_MBps`, `status`).

## 4. Run instructions – Part-II Case 1 (no session management)

```sh
cd Part2_Case1
./server 9001 "$TOPICS" 0.3
./client 127.0.0.1 9001 gatto ./downloads
```
On every failure the client reconnects and requests the whole topic again.

## 5. Run instructions – Part-II Case 2 (session management)

```sh
cd Part2_Case2
./server 9002 "$TOPICS" 0.3
./client 127.0.0.1 9002 gatto ./downloads
```
The client keeps a checkpoint and sends `RESUME <offset> <topic>/<file>` after a failure.
The checkpoint is also stored in `downloads/gatto/.checkpoint`, so if the *client* is killed
(Ctrl-C) and started again with the same arguments it resumes too. The file is deleted when the
topic is complete.

## 6. Run instructions – Part-II Case 2 Enhanced

```sh
cd Part2_Case2_Enhanced
./server 9003 "$TOPICS" 0.3
./client 127.0.0.1 9003 gatto ./downloads          # 4 parallel connections (default)
./client 127.0.0.1 9003 gatto ./downloads 8        # optional 5th argument: 1..32 connections
```
* One `LIST` connection gets every file name and size.
* Files already present with the right size are skipped (restart-safe).
* Remaining files are split over K connections, largest file first to the connection with the
  fewest bytes (balanced bytes per connection).
* Each connection sends `BATCH <n> <topic>` plus one `<offset> <file>` line per file it still needs.
  Data goes into `<file>.part` and is renamed to `<file>` when complete – every file travels over
  exactly one connection, so no reassembly of pieces is needed.
* Checkpoint of a file = length of its `.part` file. When one connection fails, only that
  connection reconnects and asks for its unfinished files from their checkpoints; the others keep
  running.
* 256 KiB application buffer and 2 MiB socket buffers (Case 2 uses 64 KiB).
* Socket mode: **blocking**. With one thread per connection a blocked `send()`/`recv()` only parks
  that thread; non-blocking sockets would need an event loop and partial-write bookkeeping but not
  move more bytes.

## 7. Fault-injection mechanism

* **When:** once per connection, just before the first byte of file data is sent.
* **How:** each connection has its own `rand_r()` seed (`server_seed XOR connection_id·2654435761`).
  `r = rand_r()/(RAND_MAX+1)` is uniform in [0,1).
* **Effect of the probability:** if `r < failure_probability`, a failure point is drawn uniformly
  among the file-data bytes this connection is going to send. When the sender reaches that byte it
  stops and closes the socket with `SO_LINGER {1,0}`, i.e. a TCP **RST** – the client sees
  `ECONNRESET`/EOF exactly like a real network failure, and data still in the server's socket buffer
  is lost (counted as transmitted but not delivered).
* So `failure_probability` = probability that a given connection is interrupted; every reconnect
  gets a new independent decision. `p = 0` never fails; with `p = 1` every connection fails –
  Case 1 can then never finish (the client stops after `CLIENT_MAX_ATTEMPTS`, default 1000) while
  Case 2 still finishes, because every connection makes some progress.
* **Client handling:** Case 1 restarts the topic; Case 2 resumes from the checkpoint; Enhanced
  resumes only the failed connection. Clients wait 50 ms before reconnecting.
* `FAULT_SEED=<n>` in the server's environment makes a run reproducible.

Checkpoint validation in the server (Case 2): unknown topic → error; file not in the topic →
restart the topic; offset larger than the file → restart that file; otherwise resume.
Case 2 checkpoint frequency: in memory after every file and at the exact failure byte; on disk
every 1 MiB of received data (`CHECKPOINT_BYTES` to change) and at every failure. File data is
flushed before the checkpoint is written and the checkpoint file is replaced atomically
(write `.checkpoint.tmp`, then `rename`).

## 8. Output directory structure

```
<output_dir>/
└── <topic>/            # topic name exactly as typed on the client command line
    ├── <file 1>        # byte-identical copies of the server's files
    ├── <file 2>
    ├── .checkpoint     # Case 2 only, only while a transfer is unfinished
    └── <file>.part     # Enhanced only, only while that file is unfinished
```

## 9. Wire protocol (summary)

Request: one text line ending in `\n` (`GET`, `RESUME`, `LIST`, `BATCH`). Reply: binary frames,
integers big-endian:

| Frame | Layout |
|---|---|
| `TOPC` | u32 file count, u64 data bytes about to be sent |
| `FILE` | u32 name length, name, u64 file size, u64 start offset, then `size − offset` data bytes |
| `ENTR` | u32 name length, name, u64 size (answer to `LIST`) |
| `ENDT` | u32 file count, u64 data bytes – transfer complete |
| `ERR ` | u32 length, message |

A transfer counts as successful only when `ENDT` arrives.

## 10. Performance experiment procedure

Build first (`make` in the project root), Python 3 + matplotlib for graphs (`pip3 install matplotlib`).

```sh
python3 experiments/run_experiments.py --root "$TOPICS"                      # everything
python3 experiments/run_experiments.py --root "$TOPICS" --part 1 --clients 1,2,4,8,16,32
python3 experiments/run_experiments.py --root "$TOPICS" --part 2 --probs 0,0.1,0.2,0.3,0.5,0.7 --runs 5
```
Options: `--topic` (default `gatto`), `--runs` (repetitions, averaged in graphs), `--conns`
(Enhanced connections, default 4), `--port` (first port).

**Part-I:** for each mode and each N, N clients are started at the same moment.
Aggregate transfer rate = total bytes received by all clients / wall time until the last one
finishes. → `Part1_SingleThread.csv`, `Part1_MultiThread.csv`, `Part1_Throughput.png`.

**Part-II:** for each case and failure probability, one client downloads the topic.
* total bytes transmitted = sum of `bytes_sent` in the server log (includes bytes lost by the RST)
* useful bytes = topic bytes delivered
* redundant bytes = total transmitted − useful
* overhead = redundant / useful × 100 %
* throughput = useful bytes / completion time

→ `Case1.csv`, `Case2.csv`, `Case2_Enhanced.csv`, `<case>_Throughput.png`, `<case>_Overhead.png`,
and `Comparison_Throughput.png`, `Comparison_Overhead.png`, `Comparison_Time.png`. The `p = 0`
rows are the Part-II-without-failures numbers to compare with Part-I.

**Three-node setup (as in the design):** start the server on node A
(`cd Part1 && ./server 9000 "$TOPICS" single`). On nodes B and C at the same time run
```sh
python3 experiments/run_experiments.py --root unused --part 1 \
        --remote-server <IP_of_A> --port 9000 --label single --clients 1,2,4,8
```
then restart the server with `multi` and repeat with `--label multi`. Add the aggregate rates of
B and C for the same N. The network (not the disk cache) is then the bottleneck, which is where the
multi-threaded server's advantage shows.

## 11. Error handling

All socket, file and thread calls are checked. Handled cases: wrong/missing arguments, invalid
port, missing topics root, bind/listen/accept/connect failures, unknown topic (`ERR` frame,
client exits with code 1), names containing `/` or `..` (rejected), file open/read/write
failures, client timeout (30 s without data), broken connections (`SIGPIPE` ignored, `send`
errors handled), interrupted transfers (Part-II recovery). Every socket and file descriptor is
closed on every path.
