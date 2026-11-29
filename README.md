[![Tests](https://github.com/samuelsh/pyfs_stress/actions/workflows/tests.yml/badge.svg?branch=devel)](https://github.com/samuelsh/pyfs_stress/actions/workflows/tests.yml)

# pyfs_stress

Multi-client filesystem load and stress testing tool built on ZeroMQ.

Useful for anyone developing a new filesystem or testing an existing one.

## Use Cases

1. **Load & Stress** -- Run dozens of clients, each with multiple I/O processes, against your file server simultaneously.
2. **Race Conditions** -- Client X tries to access a file that client Y is removing while client Z is reading it.
3. **Data Corruption Detection** -- The controller tracks the expected state of every file and directory, catching lost files or bad data.

## Features

- Multi-client load & stress (tested with 60+ clients)
- Data integrity and corruption monitoring via in-memory state tracking and xxHash checksums. Every 4 KB
  block written is stamped with the run, the write and its own file offset, so data written to the
  wrong file or offset, stale data and torn blocks are detected, and a failed read reports what the
  first bad block holds. Every read also scrubs 64 KB elsewhere in the file: only zeros and stamps of the
  run at their own offset, from writes already issued, may be there
- NFS (v3, v4, v4.1) and SMB (v1, v2, v3) mounts
- Filesystem operations: `mkdir`, `list`, `delete`, `touch`, `stat`, `read`, `write`, `rename`, `move`, `truncate`,
  `symlink`, `readlink`, `link`
- Random and sequential reads/writes
- NFS advisory file locking (native `fcntl`)
- Client warnings and errors forwarded live to the controller over PUB/SUB; per-client DEBUG logs are
  copied to `logs/clients/<client>/` at the end of the run
- Configurable workloads and weighted operation profiles (JSON)
- Operation journal (`logs/journal_<timestamp>.jsonl`): every request, result and re-queued job, with
  millisecond timestamps. `--seed` fixes the controller's names and operation choices, but a run is
  not replayable from it alone: the order results arrive in and the clients' own random choices
  (offsets, chunk sizes) still differ between runs
- Fail-fast mode via `--strict`

## Architecture

```
┌──────────────────┐       ZMQ        ┌──────────────┐
│  fileops_server   │◄────────────────►│   client N    │
│  (controller)     │  PUSH/PULL +     │  (dynamo)     │
│                   │  PUB/SUB logs    │               │
│  - DirTree state  │                  │  - fs ops     │
│  - job dispatch   │                  │  - locking    │
│  - result verify  │                  │  - checksums  │
└──────────────────┘                  └──────────────┘
```

| Directory          | Purpose                                             |
|--------------------|-----------------------------------------------------|
| `server/`          | Controller, async job dispatch, response validation |
| `client/`          | Client worker (dynamo), mounter, file operations    |
| `tree/`            | In-memory DirTree for expected state (controller thread only) |
| `config/`          | Ports and paths (all env-configurable)              |
| `logger/`          | ZMQ PUB/SUB and console loggers                    |
| `utils/`           | SSH, IP, shell, filesystem utilities                |
| `io_tools/`        | Standalone I/O micro-benchmarks and stress scripts  |
| `tools/`           | Standalone diagnostics (lost truncates, rename atomicity) |
| `workloads/`       | JSON workload profiles                              |
| `tests/`           | Pytest test suite                                   |

## Requirements

- Python 3.9+
- Passwordless SSH between controller and clients

## Quick Start

```bash
# Clone and install dependencies
git clone https://github.com/samuelsh/pyfs_stress.git
cd pyfs_stress
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Copy and edit the config template
cp server/config.json.example server/config.json
# Edit server/config.json with your credentials and workload
# For SMB mounts only:
cp client/smb_params.json.example client/smb_params.json
# Both files are gitignored -- never commit them

# Run the controller
./fileops_server.py my-file-server \
    -c client1 client2 client3 \
    -e /export \
    -m nfs3 \
    --start_vip 10.0.0.1 --end_vip 10.0.0.10
```

Each run copies the client code to `DYNAMO_PATH` on every client and sets up a venv there; pip runs only
when `requirements.txt` changed since the last install. Clients without internet access (isolated lab
networks) install from a `wheels/` directory next to `fileops_server.py` when it exists, built once with
the clients' Python version and platform:

```bash
pip download -r requirements.txt -d wheels --only-binary=:all: \
    --python-version 3.9 --platform manylinux2014_x86_64
```

## Usage

```
usage: fileops_server.py [-h] [-c CLIENTS [CLIENTS ...]] [-e EXPORT]
                         [--start_vip START_VIP] [--end_vip END_VIP]
                         [--tenants]
                         [-m {nfs3,nfs4,nfs4.1,smb1,smb2,smb3}]
                         [-l {native,off}]
                         [--seed SEED] [--strict] [--duration SECONDS]
                         [--lookupcache {none,pos,all}] [--mount_options OPTIONS]
                         [--verify EXPECTED_STATE]
                         cluster

positional arguments:
  cluster               File server name or IP

optional arguments:
  -h, --help            show this help message and exit
  -c, --clients         Space separated list of clients
  -e, --export          NFS export name (default: /)
  --start_vip           Start VIP address range
  --end_vip             End VIP address range
  --tenants             Enable multi-tenancy
  -m, --mtype           Mount type (default: nfs3)
  -l, --locking         Locking type (default: native)
  --seed                Random seed for the controller's choices (logged at startup)
  --strict              Fail fast on first unexpected filesystem error
  --duration            Stop the run after this many seconds
  --lookupcache         NFS lookup cache mode (default: none)
  --mount_options       Extra NFS mount options for clients
  --verify              Re-read the files of an earlier run instead of running a workload
```

With the NFS lookup cache enabled (`--lookupcache pos` or `all`, the kernel default), a mount can
resolve a name to a renamed or deleted file, or miss a new one, for up to `acdirmax` seconds (60 by
default; taken from `acdirmax=`/`actimeo=` in `--mount_options`). Names changed within that window
are then not checked (existence, listings, inode, size), and a write or truncate sent on such a
name leaves both it and the file its old inode was renamed to unverified. The default `none` checks
everything and is stricter than what customers usually run.

A rename over a file that is open on the renaming client is not atomic on Linux NFS clients: the client
first renames the target to `.nfsXXXX`, so other mounts can briefly get `ENOENT` for the name, and a rename
onto a target it is still silly-renaming fails with `ETXTBSY`. Such errors are not counted when a rename over
the name was in flight, or when the target is a hot file. `tools/rename_atomicity.py MOUNT_A MOUNT_B
--hold` shows the window on any two mounts.

### Exit codes

| Code | Meaning |
|------|---------|
| `0` | Run finished with no critical errors |
| `1` | Critical errors detected (data corruption, unexpected `ENOENT`, unexpected error codes, hung jobs, a client deployed from another protocol version), or too few reads verified |
| `2` | Controller crashed or exited abnormally |
| `130` | Interrupted with Ctrl+C |

A critical error is logged to `logs/controller_error.log`. Without `--strict` the run continues and
exits with `1` at the end; with `--strict` it stops at the first critical error.

Directories are nested up to 3 levels below the export; about 10 of them take file operations at a time,
and a directory is retired (left on disk, no longer used) after 10,000 touches. `rename_dir` and `rmdir`
lock a directory, wait until nothing beneath it is in flight, then run: after a rename every file below it
must be found at its new path with its data; `rmdir` must succeed on a directory nothing was created in and
fail on one known to hold a file or subdirectory. `list` compares the file names in a directory
(NFS `.nfs*` files aside) with the expected ones, skipping names that had an operation in flight while the
listing could have run and names of hot files. Subdirectory names are compared unless a subdirectory was
created, renamed or removed meanwhile. The inode seen by `stat`, `read`, `write` and `truncate`, and the size
seen by the last three (they open the file, so NFS close-to-open gives fresh attributes), must match what
earlier operations on any mount established.

`symlink` creates a link with a new name to a tracked file (70%) or directory, relative or absolute (absolute
links are written through the creating client's mount; every client mounts the same VIPs at the same paths).
`readlink` must return the text as written, then stats through the link. When the target is tracked and nothing
is in flight on it, the link must reach it: the directory, the file with its known inode, or nothing (`ENOENT`)
once the file was deleted or renamed away. Relative links follow renames of directories they sit in. Listings
expect created links, and a directory holding one is not empty for `rmdir`. Links are never removed.

`link` adds a hard link, a new name for a tracked file, possibly in another directory. An operation on one name
holds every name of the inode, and its result updates what all of them expect, so data written through one
name is verified through the others. `read`, `write` and `truncate` also check the link count. Deletes,
renames and rename-overs of either name keep the others. Disabled with `name_cache_s`.

Files of retired directories never change again, so their expected data, inode and size are kept, and 10%
of reads re-check one of them ("reads of old data" in the summary). At the end of a run, every file whose
content is known is written to `logs/expected_state_<timestamp>.jsonl`. After a failover, upgrade or
remount, run with `--verify` on that file (same export, no `--duration`): each file is read once through
the clients, and missing files, bad data, a changed inode or size are critical errors.

The controller sends at most one operation at a time per file (a rename over an existing file holds
both), so it knows exactly what each read should return. Same-file races come from a few hot files per
directory (4) that do take overlapping operations; `contended_op_ratio` of file picks go to them. On hot
files, reads that overlapped a data mutation are not verified, and errors are critical only when no
racing operation explains them.

The run summary reports successful reads as verified (non-empty data compared), verified empty, and not
verified. Once a run has at least 100 successful reads, fewer than `min_verified_read_ratio` verified
non-empty reads count as a critical error: a run that checked almost nothing does not pass.

A worker whose job has been outstanding longer than `job_deadline_s` (a hung operation, e.g. on a hard
NFS mount, or a dead client) is reported once as a critical error and gets no new work until its overdue
jobs finish. At shutdown, jobs still without a result are counted in the summary and the 10 oldest are
logged with their age; most were sent in the last seconds, older ones point at hung operations.

Optional keys in `server/config.json`:

| Key | Default | Description |
|-----|---------|-------------|
| `contended_op_ratio` | `0.2` | Share of file picks that go to hot files. `0` disables same-file overlap |
| `min_verified_read_ratio` | `0.1` | Minimum share of successful reads that verify non-empty data |
| `job_deadline_s` | `300` | Seconds before an outstanding job counts as hung |
| `max_jobs_per_worker` | `4` | Jobs queued per client worker |

## Configuration

All infrastructure paths and ports are configurable via environment variables.
Default values match the original QA lab setup; override them for your environment.

| Variable | Default | Description |
|----------|---------|-------------|
| `CTRL_MSG_PORT` | `5557` | ZMQ controller message port |
| `CLIENT_MSG_PORT` | `5558` | ZMQ client message port |
| `PUBSUB_LOGGER_PORT` | `5559` | ZMQ PUB/SUB logger port |
| `MAX_FILES_PER_DIR` | `10000` | Max files per directory |
| `MAX_WORKERS_PER_CLIENT` | `32` | Worker processes per client |
| `DYNAMO_PATH` | `~/pyfs_stress_client` | Remote deployment path |
| `DYNAMO_BIN_PATH` | `~/pyfs_stress_client/client/dynamo_starter.py` | Remote client binary |
| `CLIENT_MOUNT_POINT` | `/mnt/test_workdir` | Client mount point |
| `SSH_PATH` | `ssh` | SSH binary path |

See `config/__init__.py` for the full list. `CTRL_MSG_PORT`, `PUBSUB_LOGGER_PORT` and
`MAX_WORKERS_PER_CLIENT` are passed to the clients on their command line; set them on the controller only.

## Running Tests

```bash
source .venv/bin/activate
pytest tests/ -v
```

Tests run automatically on push/PR via GitHub Actions (Python 3.9 through 3.14).

## System Requirements

- **Controller**: 8 GB+ RAM recommended
- **Clients**: 4 GB+ RAM each
- File server must support NFS or SMB
- At least 2 machines (1 controller + 1 client)

## License

This project is under active development. Feel free to test it, open issues, or submit pull requests.
