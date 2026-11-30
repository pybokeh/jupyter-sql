# PostgreSQL Backup Cheat Sheet (Linux and Windows 11 Command Prompt)

Backing up a single database or an entire cluster, with every flag explained and commands for both **Linux** (bash) and **Windows 11** (**Command Prompt**, `cmd.exe`).

> **Terminology:** A **cluster** is one running PostgreSQL server (one data directory) and *all* the databases, roles, and tablespaces it contains. It does not mean multiple servers.
>
> The PostgreSQL tools take the same flags on every OS. Only paths, quoting, permissions, services, and scheduling differ. For PostgreSQL 19, skim the release notes and the `pg_dump` / `pg_basebackup` docs for any new options.

---

## Table of Contents

1. [Logical vs. Physical Backups](#1-logical-vs-physical-backups)
2. [Which Method Should I Use?](#2-which-method-should-i-use)
3. [Platform Setup: Linux vs. Windows 11](#3-platform-setup-linux-vs-windows-11)
4. [Authentication](#4-authentication)
5. [Backing Up One Database (`pg_dump`)](#5-backing-up-one-database-pg_dump)
6. [Restoring a Logical Backup](#6-restoring-a-logical-backup)
7. [Backing Up the Whole Cluster, Logical (`pg_dumpall`)](#7-backing-up-the-whole-cluster-logical-pg_dumpall)
8. [Backing Up the Whole Cluster, Physical (`pg_basebackup`)](#8-backing-up-the-whole-cluster-physical-pg_basebackup)
9. [Incremental Backups](#9-incremental-backups)
10. [WAL Archiving and Point-in-Time Recovery (PITR)](#10-wal-archiving-and-point-in-time-recovery-pitr)
11. [Automating and Verifying](#11-automating-and-verifying)
12. [One-Page Summary](#12-one-page-summary)

---

## 1. Logical vs. Physical Backups

| | **Logical** | **Physical** |
|---|---|---|
| **Tools** | `pg_dump`, `pg_dumpall` | `pg_basebackup` |
| **What is saved** | SQL statements / archive that *recreate* the data | The actual data files on disk |
| **Restore** | Replay into a running server (rebuilds tables and indexes) | Put files back and start the server |
| **Granularity** | One table, one database, or everything | Whole cluster only |
| **Cross-version restore** | Yes (good for upgrades) | No, same major version only |
| **Restore speed** | Slower | Fast |
| **Backup size** | Often smaller | Larger (includes bloat and indexes) |
| **Point-in-time recovery** | No | Yes, with WAL archiving |

A physical backup also needs a matching **operating system family and CPU architecture**. Don't restore a Windows physical backup onto Linux or the reverse. Logical backups are portable across operating systems.

---

## 2. Which Method Should I Use?

| Need | Method |
|---|---|
| One database, small to medium size | `pg_dump -Fc` |
| Roles and tablespaces (global objects) | `pg_dumpall --globals-only` |
| Everything on the server, simple | `pg_dumpall` |
| Large cluster, fast full restore | `pg_basebackup` |
| Restore to any moment in time | `pg_basebackup` + WAL archiving (or pgBackRest / Barman) |
| Upgrading to a new major version | `pg_dump` / `pg_dumpall` (or `pg_upgrade`) |
| Moving between Linux and Windows | `pg_dump` / `pg_dumpall` (logical only) |

---

## 3. Platform Setup: Linux vs. Windows 11

### Where things live

| | **Linux** | **Windows 11** |
|---|---|---|
| Tool location | Usually already on `PATH` (e.g. `/usr/lib/postgresql/19/bin` on Debian/Ubuntu, `/usr/pgsql-19/bin` on RHEL/Fedora) | `C:\Program Files\PostgreSQL\19\bin` (**not** on `PATH` by default) |
| Data directory | Debian/Ubuntu: `/var/lib/postgresql/19/main`<br>RHEL/Fedora: `/var/lib/pgsql/19/data` | `C:\Program Files\PostgreSQL\19\data` |
| Config files | Debian/Ubuntu: `/etc/postgresql/19/main/`<br>RHEL/Fedora: inside the data directory | Inside the data directory |
| Service name | Debian/Ubuntu: `postgresql@19-main` (or `postgresql`)<br>RHEL/Fedora: `postgresql-19` | `postgresql-x64-19` |
| Service account | `postgres` OS user | `NT AUTHORITY\NetworkService` (default for the installer) |
| Shell | `bash` | **Command Prompt** (`cmd.exe`) |

Your paths may differ depending on how you installed PostgreSQL. Check with `SHOW data_directory;` in `psql`.

### Linux: run tools as the `postgres` user

By default PostgreSQL uses **peer authentication** over the local socket, so the OS user must match the database user. The simplest approach:

```bash
sudo -u postgres pg_dump -Fc -f /var/backups/postgres/mydb.dump mydb
```

| Part | Meaning |
|---|---|
| `sudo -u postgres` | Run the command as the `postgres` OS user |
| `/var/backups/postgres/` | A directory the `postgres` user can write to. Create it first: |

```bash
sudo mkdir -p /var/backups/postgres
sudo chown postgres:postgres /var/backups/postgres
sudo chmod 700 /var/backups/postgres
```

Alternatively, connect over TCP (`-h localhost -U postgres`) from your own account, supplying a password (see [Authentication](#4-authentication)).

### Windows 11: open Command Prompt

- **Normal:** press **Start**, type `cmd`, press Enter.
- **As Administrator** (needed to stop/start the service or edit files under `C:\Program Files`): press **Start**, type `cmd`, right-click **Command Prompt**, choose **Run as administrator**.

### Windows 11: add the tools to `PATH` (one-time)

Either call tools by full path every time:

```bat
"C:\Program Files\PostgreSQL\19\bin\pg_dump.exe" --version
```

or add the folder to your `PATH` for the current Command Prompt window:

```bat
set PATH=%PATH%;C:\Program Files\PostgreSQL\19\bin
```

To make it permanent, use the GUI: **Start → search "Edit the system environment variables" → Environment Variables → Path → Edit → New**, and paste `C:\Program Files\PostgreSQL\19\bin`. Open a new Command Prompt afterward. (Avoid the `setx PATH` command; it can silently truncate a long `PATH`.)

Create a backup folder you have write access to:

```bat
mkdir C:\backups
```

The Windows examples below assume the tools are on `PATH` and `C:\backups` exists.

### Windows 11 gotchas (Command Prompt)

- **Always use `-f` for output files** rather than `>` redirection. Redirecting can be affected by the console's code page, and `-f` avoids the issue entirely.
- **Quote paths with spaces** using double quotes: `"C:\My Backups\mydb.dump"`.
- **In `.bat` files, a literal percent sign must be doubled** (`%%`). Loop variables are `%%d` in a `.bat` file but `%d` when typed directly at the prompt.
- **Special characters** (`&`, `^`, `%`, `<`, `>`, `|`) in values need care. Wrap `set` assignments in quotes: `set "PGPASSWORD=My&Pass"`.
- **Line continuation** uses `^` at the end of a line (Linux uses `\`). The examples here are single-line to avoid mistakes.
- **Checking for failure:** after a command, `if errorlevel 1 (...)` runs the block when the command failed.

---

## 4. Authentication

Every command connects to the server. Avoid typing passwords on the command line. Pick one:

### Linux

```bash
# Option A: ~/.pgpass file (recommended). Format: host:port:database:user:password
echo "localhost:5432:*:postgres:YourPassword" >> ~/.pgpass
chmod 600 ~/.pgpass        # required, or PostgreSQL ignores the file

# Option B: environment variable (fine for one-off use)
export PGPASSWORD='YourPassword'
```

### Windows 11 (Command Prompt)

The password file is `pgpass.conf` in `%APPDATA%\postgresql\`:

```bat
mkdir "%APPDATA%\postgresql"
(echo localhost:5432:*:postgres:YourPassword)>> "%APPDATA%\postgresql\pgpass.conf"
```

The parentheses around `echo` keep the line free of stray trailing spaces, which would otherwise end up in the password. The format is the same as on Linux. No `chmod` is needed, but keep the file inside your own user profile.

Or use an environment variable for the current window only:

```bat
set "PGPASSWORD=YourPassword"
```

### Common connection flags (all platforms)

| Flag | Meaning |
|---|---|
| `-h <host>` | Server hostname or IP (Linux default: local socket; Windows default: `localhost`) |
| `-p <port>` | Server port (default: `5432`) |
| `-U <user>` | Database user to connect as |
| `-W` | Force a password prompt |
| `-w` | Never prompt for a password (fail if one is needed; useful in scripts) |

---

## 5. Backing Up One Database (`pg_dump`)

`pg_dump` takes a **consistent snapshot** of one database without blocking normal reads and writes.

### Custom format (recommended default)

**Linux**
```bash
sudo -u postgres pg_dump -Fc -f /var/backups/postgres/mydb.dump mydb
```

**Windows 11 (Command Prompt)**
```bat
pg_dump -h localhost -U postgres -Fc -f C:\backups\mydb.dump mydb
```

| Part | Meaning |
|---|---|
| `-h localhost` | Server host to connect to (omit on Linux when using `sudo -u postgres` and the local socket) |
| `-U postgres` | User to connect as |
| `-Fc` | **F**ormat = **c**ustom: compressed, and lets `pg_restore` selectively restore parts |
| `-f <path>` | Output **f**ile |
| `mydb` | Name of the database to dump (the last argument) |

### Plain SQL format

**Linux**
```bash
sudo -u postgres pg_dump -f /var/backups/postgres/mydb.sql mydb
```

**Windows 11 (Command Prompt)**
```bat
pg_dump -U postgres -f C:\backups\mydb.sql mydb
```

| Part | Meaning |
|---|---|
| *(no `-F`)* | Defaults to plain SQL text, readable and editable, restored with `psql` |
| `-f <path>` | Output file |

### Directory format, parallel (fastest for big databases)

**Linux**
```bash
sudo -u postgres pg_dump -Fd -j 4 -f /var/backups/postgres/mydb_dir mydb
```

**Windows 11 (Command Prompt)**
```bat
pg_dump -U postgres -Fd -j 4 -f C:\backups\mydb_dir mydb
```

| Part | Meaning |
|---|---|
| `-Fd` | **F**ormat = **d**irectory: one file per table, which allows parallelism |
| `-j 4` | Use 4 parallel **j**obs. Only works with directory format |
| `-f <dir>` | Output *directory* (created for you; must not already exist) |

### All `-F` format options

| Value | Format | Restore with |
|---|---|---|
| `p` | Plain SQL (default) | `psql` |
| `c` | Custom (compressed) | `pg_restore` |
| `d` | Directory (parallel-capable) | `pg_restore` |
| `t` | Tar | `pg_restore` |

### Useful extra `pg_dump` flags

| Flag | Meaning |
|---|---|
| `-v` | **V**erbose: print progress messages |
| `-Z <0-9>` | Compression level (`0` = none, `9` = max). Applies to custom and directory formats |
| `-s` / `--schema-only` | Dump only structure (tables, indexes, etc.), no data |
| `-a` / `--data-only` | Dump only data, no structure |
| `-t <table>` | Dump only the named **t**able (repeatable) |
| `-n <schema>` | Dump only the named schema (repeatable) |
| `-T <table>` | Exclude the named table |
| `-C` / `--create` | Include a `CREATE DATABASE` statement (mainly for plain format) |
| `-c` / `--clean` | Include `DROP` statements before each `CREATE` (to overwrite existing objects on restore) |
| `--if-exists` | With `--clean`, add `IF EXISTS` so drops don't error on missing objects |
| `--no-owner` | Don't record object ownership (handy when restoring as a different user) |
| `--no-privileges` | Don't record `GRANT` / `REVOKE` permissions |

---

## 6. Restoring a Logical Backup

### Custom or directory format → `pg_restore`

**Linux**
```bash
sudo -u postgres createdb mydb_restored
sudo -u postgres pg_restore -d mydb_restored -j 4 /var/backups/postgres/mydb.dump
```

**Windows 11 (Command Prompt)**
```bat
createdb -U postgres mydb_restored
pg_restore -U postgres -d mydb_restored -j 4 C:\backups\mydb.dump
```

| Part | Meaning |
|---|---|
| `createdb ...` | Creates an empty target database first |
| `-d mydb_restored` | The target **d**atabase to restore into |
| `-j 4` | Restore with 4 parallel jobs |
| last argument | The backup file (or directory) to read |

Alternatively, let `pg_restore` create the database for you:

**Linux**
```bash
sudo -u postgres pg_restore -C -d postgres /var/backups/postgres/mydb.dump
```

**Windows 11 (Command Prompt)**
```bat
pg_restore -U postgres -C -d postgres C:\backups\mydb.dump
```

| Part | Meaning |
|---|---|
| `-C` | **C**reate the database named in the dump, then restore into it |
| `-d postgres` | Connect to this existing database first (needed to issue `CREATE DATABASE`) |

Useful extra `pg_restore` flags:

| Flag | Meaning |
|---|---|
| `-v` | Verbose output |
| `-c` | **C**lean: drop objects before recreating them |
| `--if-exists` | With `-c`, don't error if objects are missing |
| `-t <table>` | Restore only the named table |
| `-n <schema>` | Restore only the named schema |
| `-l` | **L**ist the contents of the archive without restoring |
| `--no-owner` | Don't try to set object ownership |
| `-e` | Exit immediately on the first error |

### Plain SQL format → `psql`

`pg_restore` cannot read plain SQL files. Replay them with `psql`:

**Linux**
```bash
sudo -u postgres createdb mydb_restored
sudo -u postgres psql -d mydb_restored -f /var/backups/postgres/mydb.sql
```

**Windows 11 (Command Prompt)**
```bat
createdb -U postgres mydb_restored
psql -U postgres -d mydb_restored -f C:\backups\mydb.sql
```

| Part | Meaning |
|---|---|
| `-d mydb_restored` | Target database |
| `-f <path>` | SQL **f**ile to execute |
| `-1` *(optional)* | Run everything in a single transaction (all-or-nothing) |
| `-v ON_ERROR_STOP=1` *(optional)* | Stop at the first error instead of continuing |

---

## 7. Backing Up the Whole Cluster, Logical (`pg_dumpall`)

`pg_dump` does **not** capture roles (users) or tablespaces. `pg_dumpall` does.

### Globals only (roles + tablespaces)

**Linux**
```bash
sudo -u postgres pg_dumpall --globals-only -f /var/backups/postgres/globals.sql
```

**Windows 11 (Command Prompt)**
```bat
pg_dumpall -U postgres --globals-only -f C:\backups\globals.sql
```

| Part | Meaning |
|---|---|
| `--globals-only` | Dump only cluster-wide objects (roles, tablespaces), no database contents |
| `-f <path>` | Output file (plain SQL) |

### Everything (all databases + globals)

**Linux**
```bash
sudo -u postgres pg_dumpall -f /var/backups/postgres/cluster.sql
```

**Windows 11 (Command Prompt)**
```bat
pg_dumpall -U postgres -f C:\backups\cluster.sql
```

Without `--globals-only`, it dumps every database too. Output is **always plain SQL** (no custom format, no `-j`).

Restore with:

**Linux**
```bash
sudo -u postgres psql -f /var/backups/postgres/cluster.sql postgres
```

**Windows 11 (Command Prompt)**
```bat
psql -U postgres -f C:\backups\cluster.sql postgres
```

### Recommended pattern for flexibility

Use `pg_dumpall` for globals and `pg_dump -Fc` for each database. This gives you compressed, selectively restorable, parallelizable backups.

**Linux (bash)**
```bash
sudo -u postgres pg_dumpall --globals-only -f /var/backups/postgres/globals.sql

for db in $(sudo -u postgres psql -At -c "SELECT datname FROM pg_database WHERE NOT datistemplate AND datname <> 'postgres'"); do
  sudo -u postgres pg_dump -Fc -f "/var/backups/postgres/${db}.dump" "$db"
done
```

**Windows 11 (Command Prompt)**
```bat
pg_dumpall -U postgres --globals-only -f C:\backups\globals.sql

for /f "usebackq delims=" %d in (`psql -U postgres -At -c "SELECT datname FROM pg_database WHERE NOT datistemplate AND datname <> 'postgres'"`) do pg_dump -U postgres -Fc -f "C:\backups\%d.dump" %d
```

(Typed directly at the prompt, the loop variable is `%d`. Inside a `.bat` file, write `%%d` in both places.)

| Part | Meaning |
|---|---|
| `psql -At` | `-A` = unaligned output, `-t` = tuples only (no headers), so you get a clean list of names |
| `-c "SELECT ..."` | Run this **c**ommand and exit |
| `NOT datistemplate` | Skip the built-in template databases |
| `for /f "usebackq delims=" %d in (`...`)` | (Windows) Run the backtick-quoted command and loop over each output line; `delims=` keeps whole lines intact |

Useful extra `pg_dumpall` flags:

| Flag | Meaning |
|---|---|
| `-r` / `--roles-only` | Dump only roles |
| `-t` / `--tablespaces-only` | Dump only tablespaces |
| `-g` | Short form of `--globals-only` |
| `--no-role-passwords` | Don't dump role password hashes |
| `-c` / `--clean` | Include `DROP` statements before recreating objects |

---

## 8. Backing Up the Whole Cluster, Physical (`pg_basebackup`)

Copies the actual data directory, covering **every database** in the cluster. Restores faster than logical dumps for large installs, but it's all-or-nothing and restores only onto the **same major version and OS**.

### Server prerequisites (both platforms)

- A role with the `REPLICATION` privilege:
  ```sql
  CREATE ROLE replication_user WITH REPLICATION LOGIN PASSWORD 'secret';
  ```
- `pg_hba.conf` must allow a `replication` connection for that user, for example:
  ```
  host    replication    replication_user    127.0.0.1/32    scram-sha-256
  ```
  (On Windows, `pg_hba.conf` is in `C:\Program Files\PostgreSQL\19\data\`. On Linux see the table in section 3.) Reload the config after editing.
- `wal_level = replica` (the default) and enough `max_wal_senders`.

### Command

**Linux**
```bash
sudo -u postgres pg_basebackup -h localhost -U replication_user -D /var/backups/postgres/base_$(date +%F) -Ft -z -P -X stream
```

**Windows 11 (Command Prompt)**

Command Prompt has no simple, locale-independent date command, so this sets a stamp from `%date%`. It assumes a US-style date such as `Sun 11/29/2026`. Run `echo %date%` first to confirm; if yours looks different, adjust the slice numbers or use a fixed folder name.

```bat
set stamp=%date:~10,4%-%date:~4,2%-%date:~7,2%
pg_basebackup -h localhost -U replication_user -D C:\backups\base_%stamp% -Ft -z -P -X stream
```

| Part | Meaning |
|---|---|
| `-h localhost` | Server host |
| `-U replication_user` | A user with the `REPLICATION` privilege (required) |
| `-D <dir>` | Destination **d**irectory. The date expression inserts today's date (e.g. `2026-11-29`). The directory must be empty or nonexistent |
| `-Ft` | **F**ormat = **t**ar: bundled archive files. The alternative `-Fp` is **p**lain, an exact copy of the directory layout (the default) |
| `-z` | Compress the output with gzip (tar format) |
| `-P` | Show **p**rogress |
| `-X stream` | Include the WAL generated *during* the backup, streamed over a second connection. Makes the backup self-contained and restorable |
| `%date:~10,4%` etc. | (Windows) Substring of the `%date%` variable: `~start,length`, counting from 0 |

Useful extra `pg_basebackup` flags:

| Flag | Meaning |
|---|---|
| `-X fetch` | Collect WAL at the end of the backup instead of streaming (needs enough WAL retained) |
| `-X none` | Don't include WAL (you must have WAL archiving set up) |
| `-R` | Write replication config (`standby.signal` + connection info), used when building a standby server |
| `-c fast` | Request an immediate checkpoint so the backup starts right away (default is a spread-out checkpoint) |
| `-l "label"` | Set a **l**abel for the backup |
| `-v` | Verbose output |
| `-r <rate>` | Limit transfer **r**ate (e.g. `-r 50M`) to reduce load |
| `-T OLD=NEW` | Remap a tablespace directory (plain format only) |

### Restoring a physical backup

**Linux**

```bash
# 1. Stop PostgreSQL
sudo systemctl stop postgresql            # Debian/Ubuntu (or postgresql@19-main)
# sudo systemctl stop postgresql-19       # RHEL/Fedora

# 2. Move the old data directory aside and create a fresh one
sudo mv /var/lib/postgresql/19/main /var/lib/postgresql/19/main.old
sudo mkdir /var/lib/postgresql/19/main

# 3. Extract the backup (tar format)
sudo tar -xzf /var/backups/postgres/base_2026-11-29/base.tar.gz -C /var/lib/postgresql/19/main
sudo tar -xzf /var/backups/postgres/base_2026-11-29/pg_wal.tar.gz -C /var/lib/postgresql/19/main/pg_wal

# 4. Fix ownership and permissions (PostgreSQL refuses to start otherwise)
sudo chown -R postgres:postgres /var/lib/postgresql/19/main
sudo chmod 700 /var/lib/postgresql/19/main

# 5. Start PostgreSQL
sudo systemctl start postgresql
```

| Command | Meaning |
|---|---|
| `tar -xzf` | E**x**tract a g**z**ipped **f**ile |
| `-C <dir>` | **C**hange into this directory before extracting |
| `chown -R postgres:postgres` | Make the `postgres` user own everything, recursively |
| `chmod 700` | Only the owner may access the data directory (required) |

**Windows 11 (Command Prompt, run as Administrator)**

```bat
:: 1. Stop PostgreSQL
net stop postgresql-x64-19

:: 2. Move the old data directory aside and create a fresh one
ren "C:\Program Files\PostgreSQL\19\data" data.old
mkdir "C:\Program Files\PostgreSQL\19\data"
mkdir "C:\Program Files\PostgreSQL\19\data\pg_wal"

:: 3. Extract the backup (tar.exe ships with Windows 11)
tar -xzf C:\backups\base_2026-11-29\base.tar.gz -C "C:\Program Files\PostgreSQL\19\data"
tar -xzf C:\backups\base_2026-11-29\pg_wal.tar.gz -C "C:\Program Files\PostgreSQL\19\data\pg_wal"

:: 4. Give the service account access to the new data directory
icacls "C:\Program Files\PostgreSQL\19\data" /grant "NT AUTHORITY\NetworkService:(OI)(CI)F" /T

:: 5. Start PostgreSQL
net start postgresql-x64-19
```

| Command | Meaning |
|---|---|
| `net stop` / `net start` | Stop and start a Windows service by name |
| `ren <old> <new>` | Rename a folder. The second argument is just the new *name*, not a full path |
| `mkdir` | Create a directory |
| `tar -xzf` | Same as Linux. Built into Windows 11 |
| `icacls ... /grant` | Grant file permissions. `(OI)(CI)F` = Full control, inherited by files and subfolders; `/T` applies to existing items |
| `::` | Comment line (you can paste these lines safely) |

If your service runs under a different account (check in `services.msc` → PostgreSQL → Properties → Log On), use that account name in the `icacls` command.

---

## 9. Incremental Backups

Supported since PostgreSQL 17. Saves space and time by copying only blocks that changed since a previous backup.

**Prerequisite:** set `summarize_wal = on` in `postgresql.conf` and reload the config.

**Linux**
```bash
# 1. Full backup first (plain format; this produces a backup_manifest file)
sudo -u postgres pg_basebackup -D /var/backups/postgres/base -Fp -X stream

# 2. Later: incremental backup relative to the first
sudo -u postgres pg_basebackup -D /var/backups/postgres/incr1 --incremental=/var/backups/postgres/base/backup_manifest

# 3. To restore: combine the full + incremental(s) into one data directory
sudo -u postgres pg_combinebackup /var/backups/postgres/base /var/backups/postgres/incr1 -o /var/backups/postgres/restored
```

**Windows 11 (Command Prompt)**
```bat
:: 1. Full backup first (plain format; this produces a backup_manifest file)
pg_basebackup -U replication_user -D C:\backups\base -Fp -X stream

:: 2. Later: incremental backup relative to the first
pg_basebackup -U replication_user -D C:\backups\incr1 --incremental=C:\backups\base\backup_manifest

:: 3. To restore: combine the full + incremental(s) into one data directory
pg_combinebackup C:\backups\base C:\backups\incr1 -o C:\backups\restored
```

| Part | Meaning |
|---|---|
| `--incremental=<manifest>` | Back up only what changed since the backup described by that `backup_manifest` file |
| `backup_manifest` | A file written during each backup listing its contents and checksums |
| `pg_combinebackup` | Merges a full backup and its incrementals into a single restorable directory |
| `-o <dir>` | **O**utput directory for the combined result (must be empty or nonexistent) |

After combining, copy the result into your (stopped, emptied) data directory as in section 8, fix permissions, and start the service.

Notes:
- `pg_combinebackup` works with **plain-format** backups. If you used `-Ft`, extract the tar files first.
- List backups in order: oldest (full) first, newest incremental last.
- You can chain incrementals (each one relative to the previous backup's manifest).

---

## 10. WAL Archiving and Point-in-Time Recovery (PITR)

The **WAL** (write-ahead log) is PostgreSQL's journal of every change. A base backup plus continuous WAL archiving lets you restore to **any moment**, such as "5 minutes before someone ran `DROP TABLE`".

### Server configuration (`postgresql.conf`)

**Linux**
```
wal_level = replica
archive_mode = on
archive_command = 'test ! -f /var/backups/postgres/archive/%f && cp %p /var/backups/postgres/archive/%f'
```

**Windows 11**
```
wal_level = replica
archive_mode = on
archive_command = 'if not exist "C:\\backups\\archive\\%f" copy "%p" "C:\\backups\\archive\\%f"'
```

(Windows runs `archive_command` through `cmd.exe`, so it uses the same `if not exist` and `copy` commands you'd type at a Command Prompt.)

| Setting | Meaning |
|---|---|
| `wal_level = replica` | Log enough detail in the WAL to support backups and replication |
| `archive_mode = on` | Turn on WAL archiving (requires a server **restart**) |
| `archive_command` | Command run for each completed WAL segment |
| `%p` | Placeholder: full path of the WAL file to archive |
| `%f` | Placeholder: just the filename of the WAL file |
| `test ! -f ...` (Linux) / `if not exist ...` (Windows) | Refuse to overwrite an already-archived file |
| `\\` (Windows) | Backslashes must be doubled inside `postgresql.conf` strings (or use forward slashes) |

Create the archive directory and make sure the PostgreSQL service account can write to it:

**Linux**
```bash
sudo mkdir -p /var/backups/postgres/archive
sudo chown postgres:postgres /var/backups/postgres/archive
```

**Windows 11 (Command Prompt, run as Administrator)**
```bat
mkdir C:\backups\archive
icacls C:\backups\archive /grant "NT AUTHORITY\NetworkService:(OI)(CI)M"
```

(`M` = Modify. Adjust the account name if your service runs as someone else.) In production, archive to a different disk or machine.

### Recovery procedure

1. Stop PostgreSQL (see section 8 for the commands per OS).
2. Restore the base backup into an empty data directory (section 8).
3. Add recovery settings to `postgresql.conf`:

   **Linux**
   ```
   restore_command = 'cp /var/backups/postgres/archive/%f %p'
   recovery_target_time = '2026-11-29 14:30:00-05'
   recovery_target_action = 'promote'
   ```

   **Windows 11**
   ```
   restore_command = 'copy "C:\\backups\\archive\\%f" "%p"'
   recovery_target_time = '2026-11-29 14:30:00-05'
   recovery_target_action = 'promote'
   ```

4. Create the empty signal file in the data directory:

   **Linux**
   ```bash
   sudo -u postgres touch /var/lib/postgresql/19/main/recovery.signal
   ```

   **Windows 11 (Command Prompt)**
   ```bat
   type nul > "C:\Program Files\PostgreSQL\19\data\recovery.signal"
   ```

5. Start PostgreSQL. It replays WAL up to the target, then opens for normal use.

| Setting / file | Meaning |
|---|---|
| `restore_command` | How PostgreSQL fetches archived WAL files during recovery (reverse of `archive_command`) |
| `recovery_target_time` | Optional: stop replaying at this timestamp (omit to replay all available WAL) |
| `recovery_target_action` | What to do upon reaching the target: `pause` (default), `promote`, or `shutdown` |
| `recovery.signal` | Empty file in the data directory that tells PostgreSQL to start in recovery mode |
| `type nul > file` | (Windows) Create an empty file |

### Don't want to hand-roll this?

**pgBackRest** and **Barman** automate scheduling, retention, compression, encryption, parallelism, and verification. They are the usual choice for serious production setups on Linux. Both are primarily Linux tools. On Windows, native support is limited, so many Windows users rely on the built-in tools above (or run them via WSL 2 or a Linux host). Check each project's current documentation.

---

## 11. Automating and Verifying

### Linux: cron

Edit the postgres user's crontab with `sudo -u postgres crontab -e`:

```cron
# Every night at 2:00 AM: compressed dump of mydb, dated filename
0 2 * * * pg_dump -Fc -f /var/backups/postgres/mydb_$(date +\%F).dump mydb

# Delete dumps older than 14 days
30 2 * * * find /var/backups/postgres -name 'mydb_*.dump' -mtime +14 -delete
```

In a crontab, `%` must be escaped as `\%`. Systemd timers work too and give you better logging.

### Windows 11: batch file + Task Scheduler

**1. Save a backup script** as `C:\backups\backup.bat`:

```bat
@echo off
set PATH=%PATH%;C:\Program Files\PostgreSQL\19\bin

:: Date stamp (assumes US-style date like "Sun 11/29/2026"; check with: echo %date%)
set stamp=%date:~10,4%-%date:~4,2%-%date:~7,2%

:: Globals (roles and tablespaces)
pg_dumpall -U postgres -w --globals-only -f "C:\backups\globals_%stamp%.sql"
if errorlevel 1 echo %date% %time% globals backup FAILED>> C:\backups\backup.log

:: One database
pg_dump -U postgres -w -Fc -f "C:\backups\mydb_%stamp%.dump" mydb
if errorlevel 1 echo %date% %time% mydb backup FAILED>> C:\backups\backup.log

:: Delete backups older than 14 days
forfiles /p C:\backups /m mydb_*.dump /d -14 /c "cmd /c del @path"
forfiles /p C:\backups /m globals_*.sql /d -14 /c "cmd /c del @path"
```

| Part | Meaning |
|---|---|
| `@echo off` | Don't print each command as it runs |
| `-w` | Never prompt for a password, so the job relies on `pgpass.conf` (see section 4) |
| `if errorlevel 1 ...` | Runs only if the previous command failed; here it appends a line to a log file |
| `>> file` | Append output to a file |
| `forfiles /p <dir> /m <mask> /d -14 /c "..."` | For files in `<dir>` matching `<mask>` and older than 14 days, run the command. `@path` is the file's full path |
| `%%` | Not needed here, since there are no loop variables. In a `.bat` file, any literal `%` must be doubled |

The scheduled task must run as the **same Windows user** whose `%APPDATA%` holds `pgpass.conf`.

**2. Schedule it nightly at 2:00 AM** (Command Prompt, run as Administrator):

```bat
schtasks /create /tn "PostgresBackup" /tr "C:\backups\backup.bat" /sc daily /st 02:00
```

| Part | Meaning |
|---|---|
| `/create` | Create a new scheduled task |
| `/tn "PostgresBackup"` | **T**ask **n**ame |
| `/tr "C:\backups\backup.bat"` | **T**ask to **r**un |
| `/sc daily` | **Sc**hedule: every day |
| `/st 02:00` | **S**tart **t**ime (24-hour clock) |
| `/ru <user> /rp *` *(optional)* | Run as a specific user (prompts for the password), so the task can run even when nobody is logged in |

Useful follow-up commands:

```bat
schtasks /run /tn "PostgresBackup"       :: run it now to test
schtasks /query /tn "PostgresBackup"     :: check its status
schtasks /delete /tn "PostgresBackup"    :: remove it
```

You can also create the task through the GUI: **Start → Task Scheduler → Create Basic Task**.

### Best practices checklist

- [ ] Store copies **off the machine** (another server, NAS, cloud storage)
- [ ] Back up **globals** (`pg_dumpall --globals-only`) alongside per-database dumps
- [ ] Use `~/.pgpass` (Linux) or `pgpass.conf` (Windows), not passwords in scripts or shell history
- [ ] **Test restores regularly.** An untested backup isn't really a backup
- [ ] Monitor backup jobs for failures (check exit codes and log output)
- [ ] Define retention (how long to keep backups) and enforce it
- [ ] Encrypt backups that contain sensitive data
- [ ] Document the restore procedure *before* you need it
- [ ] On Windows, make sure your antivirus isn't locking the backup or data folders during backups

### Quick sanity checks

**Linux**
```bash
# List what's inside a custom-format dump without restoring
pg_restore -l /var/backups/postgres/mydb.dump

# Verify a physical backup's integrity against its manifest
pg_verifybackup /var/backups/postgres/base

# Restore into a scratch database to prove it works
sudo -u postgres createdb scratch_test
sudo -u postgres pg_restore -d scratch_test /var/backups/postgres/mydb.dump
```

**Windows 11 (Command Prompt)**
```bat
:: List what's inside a custom-format dump without restoring
pg_restore -l C:\backups\mydb.dump

:: Verify a physical backup's integrity against its manifest
pg_verifybackup C:\backups\base

:: Restore into a scratch database to prove it works
createdb -U postgres scratch_test
pg_restore -U postgres -d scratch_test C:\backups\mydb.dump
```

(`pg_verifybackup` works on plain-format backups. Extract tar backups first.)

---

## 12. One-Page Summary

| Goal | Linux | Windows 11 (Command Prompt) |
|---|---|---|
| Dump one DB (compressed) | `sudo -u postgres pg_dump -Fc -f mydb.dump mydb` | `pg_dump -U postgres -Fc -f C:\backups\mydb.dump mydb` |
| Dump one DB (parallel) | `sudo -u postgres pg_dump -Fd -j 4 -f mydb_dir mydb` | `pg_dump -U postgres -Fd -j 4 -f C:\backups\mydb_dir mydb` |
| Restore custom/directory dump | `sudo -u postgres pg_restore -d newdb -j 4 mydb.dump` | `pg_restore -U postgres -d newdb -j 4 C:\backups\mydb.dump` |
| Restore plain SQL dump | `sudo -u postgres psql -d newdb -f mydb.sql` | `psql -U postgres -d newdb -f C:\backups\mydb.sql` |
| Dump roles + tablespaces | `sudo -u postgres pg_dumpall --globals-only -f globals.sql` | `pg_dumpall -U postgres --globals-only -f C:\backups\globals.sql` |
| Dump entire cluster (SQL) | `sudo -u postgres pg_dumpall -f cluster.sql` | `pg_dumpall -U postgres -f C:\backups\cluster.sql` |
| Physical cluster backup | `sudo -u postgres pg_basebackup -U replication_user -D base -Ft -z -P -X stream` | `pg_basebackup -U replication_user -D C:\backups\base -Ft -z -P -X stream` |
| Incremental backup | `... pg_basebackup -D incr1 --incremental=base/backup_manifest` | `pg_basebackup -D C:\backups\incr1 --incremental=C:\backups\base\backup_manifest` |
| Combine incrementals | `pg_combinebackup base incr1 -o restored` | `pg_combinebackup C:\backups\base C:\backups\incr1 -o C:\backups\restored` |
| Verify physical backup | `pg_verifybackup base` | `pg_verifybackup C:\backups\base` |
| Stop / start server | `sudo systemctl stop\|start postgresql` | `net stop postgresql-x64-19` / `net start postgresql-x64-19` |
| Schedule nightly | `cron` or systemd timer | `schtasks /create /tn "PostgresBackup" /tr "C:\backups\backup.bat" /sc daily /st 02:00` |
