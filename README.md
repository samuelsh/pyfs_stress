[![Tests](https://github.com/samuelsh/pyfs_stress/actions/workflows/tests.yml/badge.svg?branch=devel)](https://github.com/samuelsh/pyfs_stress/actions/workflows/tests.yml)

# pyfs_stress

Multi-client stress and data-integrity testing for NFS and SMB file servers.

A controller drives many client machines that mount the same export and hammer it with concurrent file and
directory operations. The controller keeps the expected state of every file and directory, so it catches
lost files, wrong names, wrong inodes or sizes, and corrupt or stale data, not just I/O errors. It works with
any NFS or SMB server: it needs nothing on the server beyond the export.

## Use cases

- **Load and stress**: dozens of clients, each running many worker processes, against one file server.
- **Race conditions**: client X opens a file that client Y is renaming while client Z writes to it.
- **Data corruption detection**: every read is checked against what was written, through any mount.
- **Failover and upgrade testing**: run a workload, fail over or upgrade the server, then re-read every file
  with `--verify`.

## Features

- NFS (v3, v4, v4.1) and SMB (1, 2, 3) mounts; each client can mount the export through a range of server
  addresses
- Operations: `mkdir`, `rmdir`, `list`, `touch`, `stat`, `read`, `write`, `truncate`, `delete`, `rename`,
  `rename` over an existing file, `rename_dir`, `symlink`, `readlink`, `link`, `chmod`,
  `setxattr`, `getxattr`, `listxattr`, `removexattr`
- Self-describing data: every 4 KB block is stamped with its run, write and offset, so misplaced, stale and
  torn blocks are detected and reported precisely
- Checks of names, listings, inodes, sizes, modes and link counts across mounts
- Hot files with deliberately overlapping operations, to provoke races
- Weighted workload profiles (JSON), random and sequential I/O, NFS advisory locking (`fcntl`)
- Journal of every request and result, live client errors on the controller, `--seed` for reproducible
  operation choices
- Clear pass/fail: exit code `1` on any critical error, `--strict` to stop at the first one

What exactly is checked, and when a check is skipped, is described in [docs/VERIFICATION.md](docs/VERIFICATION.md).

## How it works

```
┌──────────────────┐       ZMQ        ┌──────────────┐        NFS/SMB       ┌─────────────┐
│  fileops_server  │◄────────────────►│   client N   │◄────────────────────►│ file server │
│  (controller)    │  jobs, results,  │  (workers)   │                      │             │
│  expected state  │  logs            │  file ops    │                      │             │
└──────────────────┘                  └──────────────┘                      └─────────────┘
```

The controller copies the client code to every client over SSH, starts the workers, and sends them jobs.
Each client mounts the export, runs the operations and reports the results; the controller compares them with
the expected state.

## Requirements

- Python 3.9+ on the controller and the clients
- SSH from the controller to every client, as a user that can run `sudo mount`
- The clients can reach the file server's NFS or SMB export
- At least 2 machines (1 controller + 1 client); the controller can also be a client

## Setup

On the controller:

```bash
git clone https://github.com/samuelsh/pyfs_stress.git
cd pyfs_stress
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp server/config.json.example server/config.json
# For SMB only:
cp client/smb_params.json.example client/smb_params.json
```

Edit `server/config.json`:

```json
{
  "workload": "iops_rw",
  "access": {"client": {"user": "admin", "password": "CHANGE_ME"}}
}
```

- `workload`: a profile from `workloads/` (`iops_rw`, `metadata`, `workload1`, ...)
- `access.client`: the SSH user on the clients. The password is used once to install the controller's SSH
  key; with key access already set up it is not needed.

Both config files are gitignored; never commit them.

### Deploying the clients

Nothing has to be installed on the clients by hand. Each run copies the client code to `DYNAMO_PATH`
(`~/pyfs_stress_client`) on every client and creates a venv there; pip runs only when `requirements.txt`
changed. Clients without internet access install from a `wheels/` directory next to `fileops_server.py`,
built once for the clients' Python version and platform:

```bash
pip download -r requirements.txt -d wheels --only-binary=:all: \
    --python-version 3.9 --platform manylinux2014_x86_64
```

## Running

```bash
./fileops_server.py nfs-server.example.com \
    -c client1 client2 client3 \
    -e /export/test \
    -m nfs3 \
    --duration 3600 --seed 7
```

To mount through several server addresses (e.g. one per node of a scale-out cluster), add
`--start_vip 10.0.0.1 --end_vip 10.0.0.8`; each client mounts every address in the range.

| Option | Description |
|--------|-------------|
| first argument | File server name or IP |
| `-c`, `--clients` | Client hosts |
| `-e`, `--export` | Export path (default `/`) |
| `-m`, `--mtype` | `nfs3` (default), `nfs4`, `nfs4.1`, `nfs4.2`, `smb1`, `smb2`, `smb3` |
| `--start_vip`, `--end_vip` | Range of server addresses to mount |
| `--duration` | Stop after this many seconds (default: run until Ctrl+C) |
| `--seed` | Seed for the controller's choices; logged at startup |
| `--strict` | Stop at the first critical error |
| `-l`, `--locking` | `native` (default, `fcntl`) or `off` |
| `--lookupcache` | NFS lookup cache: `none` (default, strictest), `pos`, `all` |
| `--mount_options` | Extra comma-separated mount options |
| `--verify FILE` | Re-read the files listed in an earlier run's `expected_state_*.jsonl` |

### After a failover or upgrade

Every run ends by writing `logs/expected_state_<timestamp>.jsonl`. Re-read those files on the same export:

```bash
./fileops_server.py nfs-server.example.com -c client1 client2 client3 -e /export/test \
    --verify logs/expected_state_<timestamp>.jsonl
```

### Results

| Exit code | Meaning |
|-----------|---------|
| `0` | No critical errors |
| `1` | Critical errors (corruption, lost or unexpected files, unexpected errors, hung jobs) or too few reads verified |
| `2` | Controller crashed |
| `130` | Interrupted with Ctrl+C |

Logs are written to `logs/`: `controller_error.log` (critical errors), `controller_debug.log`,
`journal_<timestamp>.jsonl` (every request and result) and `clients/<client>/` (client logs, copied at the
end). The last log line is a run summary with operation counts and what was verified.

## Configuration

Optional keys in `server/config.json`:

| Key | Default | Description |
|-----|---------|-------------|
| `contended_op_ratio` | `0.2` | Share of file picks that go to hot files; `0` disables same-file overlap |
| `min_verified_read_ratio` | `0.1` | Minimum share of successful reads that must verify data |
| `job_deadline_s` | `300` | Seconds before an outstanding job counts as hung |
| `max_jobs_per_worker` | `4` | Jobs queued per client worker |

Environment variables (see `config/__init__.py` for all of them):

| Variable | Default | Description |
|----------|---------|-------------|
| `DYNAMO_PATH` | `~/pyfs_stress_client` | Client install directory; keep it apart from the controller's checkout |
| `MAX_WORKERS_PER_CLIENT` | `32` | Worker processes per client |
| `MAX_FILES_PER_DIR` | `10000` | Operations before a directory is retired |
| `CTRL_MSG_PORT`, `CLIENT_MSG_PORT`, `PUBSUB_LOGGER_PORT` | `5557`, `5558`, `5559` | ZMQ ports |

## Tests

```bash
pytest tests/
```

CI runs them on Python 3.9 through 3.14.

## License

Under active development. Issues and pull requests are welcome.
