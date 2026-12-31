# What pyfs_stress checks

Details behind the run summary and critical errors. For setup and usage see the [README](../README.md).

## Data

Every 4 KB block written is stamped with the run, the write and its own file offset, so data written to the
wrong file or offset, stale data and torn blocks are detected, and a failed read reports what the first bad
block holds. Every read also scrubs 64 KB elsewhere in the file: only zeros and stamps of this run at their
own offset, from writes already issued, may be there.

The controller sends at most one operation at a time per file (a rename over an existing file holds both), so
it knows exactly what each read should return. Same-file races come from a few hot files per directory (4)
that do take overlapping operations; `contended_op_ratio` of file picks go to them. On hot files, reads that
overlapped a data mutation are not verified, and errors are critical only when no racing operation explains
them.

The run summary reports successful reads as verified (non-empty data compared), verified empty, and not
verified. Once a run has at least 100 successful reads, fewer than `min_verified_read_ratio` verified
non-empty reads count as a critical error: a run that checked almost nothing does not pass.

## Names, directories, inodes and sizes

Directories are nested up to 3 levels below the export; about 10 of them take file operations at a time, and
a directory is retired (left on disk, no longer used) after `MAX_FILES_PER_DIR` (10,000) touches.
`rename_dir` and `rmdir` lock a directory, wait until nothing beneath it is in flight, then run: after a
rename every file below it must be found at its new path with its data; `rmdir` must succeed on a directory
nothing was created in and fail on one known to hold a file or subdirectory.

`list` compares the file names in a directory (NFS `.nfs*` files aside) with the expected ones, skipping
names that had an operation in flight while the listing could have run and names of hot files. Subdirectory
names are compared unless a subdirectory was created, renamed or removed meanwhile.

The inode seen by `stat`, `read`, `write` and `truncate`, and the size seen by the last three (they open the
file, so NFS close-to-open gives fresh attributes), must match what earlier operations on any mount
established.

An inode renamed away from a name must not be reached through that name by an operation sent after the rename
finished ("renamed-away inodes" in the summary). This is checked on hot files too, and on names expected to be
gone. It catches a client that reuses the old file handle: a write then goes to the renamed file. Skipped when
another operation raced the rename, once the inode is deleted, replaced or renamed back, and with the lookup
cache on.

## Links

`symlink` creates a link with a new name to a tracked file (70%) or directory, relative or absolute (absolute
links are written through the creating client's mount; every client mounts the same server addresses at the
same paths). `readlink` must return the text as written, then stats through the link. When the target is
tracked and nothing is in flight on it, the link must reach it: the directory, the file with its known
inode, or nothing (`ENOENT`) once the file was deleted or renamed away. Relative links follow renames of
directories they sit in. Listings expect created links, and a directory holding one is not empty for
`rmdir`. `delete` and `rename` also operate on symlinks: each symlink is held exclusive while an operation is
in flight, so `ENOENT` on `readlink`, `delete`, or `rename` of a tracked symlink is critical, and listings
verify both removed and renamed symlink names.

A share of `read`, `write` and `truncate` operations opens its file through a symlink, when the picked directory
has one that resolves to an idle tracked file that exists. The link and the file are both held, and the result is
judged as if the file had been opened by name: data, size, inode and link count must match, and `ENOENT` is
critical. Data written through a link is thus verified by name and the reverse. An absolute link leads through
the mount of the client that created it, which may differ from the mount the operation started on. The summary
counts these operations ("through symlinks").

`chmod` sets a tracked file's permission bits (the owner keeps read+write, so later operations still open it).
The mode it set must be the mode the client then sees, and `read`, `write` and `truncate` on an exclusive file
must see the mode earlier operations established, on any mount; the mode follows renames and is shared by hard
links, and a recreated name's mode is learned again. A bare `stat` is not judged on mode or size: it may see
attributes cached for up to `acregmax`. On SMB the mode bits are not compared, because the CIFS client
synthesizes them from the mount options; `chmod` still runs.

`link` adds a hard link, a new name for a tracked file, possibly in another directory. An operation on one
name holds every name of the inode, and its result updates what all of them expect, so data written through
one name is verified through the others. `read`, `write` and `truncate` also check the link count. Deletes,
renames and rename-overs of either name keep the others. Disabled when the lookup cache is on.

## Old data and `--verify`

Files of retired directories never change again, so their expected data, inode and size are kept, and 10% of
reads re-check one of them ("reads of old data" in the summary). At the end of a run, every file whose
content is known is written to `logs/expected_state_<timestamp>.jsonl`. After a failover, upgrade or
remount, run with `--verify` on that file (same export, no `--duration`): each file is read once through the
clients, and missing files, bad data, a changed inode or size are critical errors.

## NFS client behavior

With the NFS lookup cache enabled (`--lookupcache pos` or `all`, the kernel default), a mount can resolve a
name to a renamed or deleted file, or miss a new one, for up to `acdirmax` seconds (60 by default; taken
from `acdirmax=`/`actimeo=` in `--mount_options`). Names changed within that window are then not checked
(existence, listings, inode, size), and a write or truncate sent on such a name leaves both it and the file
its old inode was renamed to unverified. The default `none` checks everything and is stricter than the
kernel default.

A rename over a file that is open on the renaming client is not atomic on Linux NFS clients: the client
first renames the target to `.nfsXXXX`, so other mounts can briefly get `ENOENT` for the name, and a rename
onto a target it is still silly-renaming fails with `ETXTBSY`. Such errors are not counted when a rename
over the name was in flight, or when the target is a hot file. `tools/rename_atomicity.py MOUNT_A MOUNT_B
--hold` shows the window on any two mounts.

## Hung jobs

A worker whose job has been outstanding longer than `job_deadline_s` (a hung operation, e.g. on a hard NFS
mount, or a dead client) is reported once as a critical error and gets no new work until its overdue jobs
finish. At shutdown, jobs still without a result are counted in the summary and the 10 oldest are logged
with their age; most were sent in the last seconds, older ones point at hung operations.
