# tribuchet — remote build execution for Nix

RBE-style remote builder service driven by Nix's experimental
`external-builders` feature. A shim on the client machine receives the
build environment from Nix as JSON, forwards it to a local hub, which
schedules the build on a remote worker that executes the builder inside
its own sandbox.

## Why not the build-hook / `--builders` protocol?

The classic remote build protocol requires SSH reachability, nix on every
worker, and copies the full closure each time without a scheduler. The
external-builders interface gives us the complete, already-rewritten build
environment (builder, args, env, input closure, scratch output paths) and
lets us own transfer, scheduling, and execution.

## Key insight: scratch paths are identical on both sides

Nix hands the external builder *scratch* output paths, which the builder
is told as its outputs, and expects each output where it says on exit. The
worker sandbox writes to the very same scratch paths; the shim unpacks the
returned outputs where Nix reads them. Under build.json version 1 that is
the scratch path itself. Under version 2 it is the place `hostOutputs`
names for the output: Nix then tells every floating content-addressed
derivation of one name the same scratch paths, made from the name alone,
and reads each build's outputs under a root of that build's own, so a
worker runs such a build only where each build writes under a root of its
own (it advertises `tribuchet-root`). Nix
then performs self-reference rewriting, hashing, and registration itself.
No store-path rewriting in tribuchet and no drvPath needed: build.json's
drvPath, where Nix writes it, goes to the `queueing build` log line and
the build record's `drv_path` table, and to nothing the hub decides
(R1). Workers run a
nix-daemon of their own: inputs are imported through it (AddToStoreNar),
so they are registered in the worker's Nix database and protected from
GC by per-build temp roots. The worker must be a trusted daemon user
(imports skip signature checks; transport authenticity comes from mTLS).

## Components (single binary, subcommands)

![Architecture](docs/architecture.svg)

## Build flow

1. Nix invokes `tribuchet attach <build.json>`. The shim parses build.json
   (version 1 or 2: builder, args, env, inputPaths, outputs, system,
   topTmpDir, tmpDirInSandbox, and under version 2 hostOutputs) and
   submits a build request to the hub over a unix socket, followed, where
   an output lands elsewhere than its scratch path, by the places the
   outputs land (DD6: never for a producer, which returns no outputs and
   claims no place, whatever its build.json's version), and by a zstd
   tar of its own `topTmpDir`: structured attrs / `passAsFile` place
   files there that env refers to via
   `tmpDirInSandbox` (`/build/.attrs.json` etc.). The hub only buffers
   and forwards that archive. It never reads client directories off
   disk.
2. Hub validates the request (store dir pinned to `/nix/store`, store-path
   basenames restricted to Nix's name charset, absolute builder,
   `tmpDirInSandbox` pinned to `/build`, no duplicate or input-aliasing
   outputs, tmp dir archive size capped; the places the outputs land, if
   sent, named for exactly the request's outputs, and refused on a
   producer's request) and dedupes by a hash of the request but its client's
   limits, the tmp dir and those places. Nix derives the scratch outputs
   and the places deterministically from the derivation, so submissions
   of the same derivation hash identically: a matching submission
   attaches to the in-flight build's log and result, while a *different*
   one that would leave an output where an in-flight build leaves one
   waits for that build to end. That place is the scratch path under
   build.json version 1 and the one `hostOutputs` names under version 2,
   so two floating derivations of one name, told one scratch path, do not
   wait for each other.
   Otherwise it queues the request for a worker matching `system` and
   its required features. A build for a system that no connected
   worker serves is declined, so Nix can build it locally, once no
   worker is expected for it: `worker-grace-secs` after the hub's
   start or after the last worker serving it left. Otherwise
   submitters block and Nix's max-jobs
   bounds parallelism.
   The queue is kept in an order. A build is due when it entered the
   queue less the running time learned to follow a build of its name,
   and the build due earliest is first. The hub learns that time from
   the builds that succeed: an input that an earlier build here made
   was waited for, so the maker's name is followed by the running time
   of the build that listed it and by what follows that build's name,
   over a chain of distinct names. A build's own running time is not
   counted. Where a run consumed content-addressed inputs (sources,
   fixed outputs), which the hub asks its nix-daemon for as a build
   that will run is queued (none past the daemon's ANSWER), its time is the median of the name's runs that consumed
   the same ones (the run alone the first time); else of the name's
   runs. With nothing learned (a name never seen, a restarted hub,
   an input the hub did not build) builds are taken in the order they
   entered the queue. A later build goes before an earlier one only if
   it enters within the difference of their learned times. A running
   time here is the build's on a worker of speed factor 1. Each
   dispatch logs the build's `path` and `waited` beside `expect_below`
   (the same learned time). The hub exports by system the time learned
   to follow each name something follows, a minute to a day
   (`tribuchet_hub_below_seconds`), so that this bound can be watched,
   and counts the succeeded runs with and without an input a run here
   made (`tribuchet_hub_dependants_matched_total`, `_unmatched_total`):
   one without teaches nothing, as behind a floating content-addressed
   producer, whose scratch path is not its final one, or one this hub
   did not run.
   A request names its client: build.json's `client` where the Nix
   writing it says, else the nix-daemon connection that runs attach
   (Nix starts an external builder from the process serving the
   connection that asked for the build), by boot, pid and start time.
   The hub logs it as `owner` on the queueing line. It is not part of
   the build: a client of another name joins a build in flight, and an
   assignment does not carry it. Each dispatch logs the build's
   `share`: the least, over the clients still waiting for it, of the
   client's dominant share (Dominant Resource Fairness, Ghodsi et al.,
   NSDI 2011): the larger of the cores and the memory the builds routed
   to workers hold for it, the build itself not counted, over the
   connected workers' cores and memory; a worker that registered no
   memory counts none, in the total or in a share. A
   routed build holds for the clients waiting for it when it was
   taken, each once; the clients no request names are one client.
   Share is not in the order: behind nix-grpc-store, which opens a
   nix-daemon connection per build, each build is its own client and
   holds nothing while it waits, so a client the hub can name would
   wait behind every one of them. It can enter the order once
   nix-grpc-store forwards each build's originating client.
   A worker may take one build beyond its free slots, to stage it
   ahead. Which connected worker takes a queued build, and when the
   asker leaves it to another, is Placement's (`hub/placement.rs`). A
   worker that does not tell its free slots counts as having none. A
   build is passed over for at most 2 s from the first time, then the
   next worker that asks takes it, so none waits on another worker's
   ask; only that first pass wakes a worker, and a requeued build
   starts afresh.
3. Staging: the assignment carries the input closure, with a manifest
   (Nix db metadata plus chunk list) inline for paths the hub has
   chunked before and does not know the worker to have. The worker asks
   its nix-daemon (taking temp roots so GC cannot race the build) and
   answers with one Need: the paths it lacks and the chunks its store
   lacks. The hub streams manifests for those paths as it computes them
   and the chunks of every Need (see Chunked staging).
4. Worker imports missing inputs through its nix-daemon (which verifies
   the NAR hash and registers the path), constructs the sandbox, and
   executes `builder args…` with the env from build.json, cwd
   `/build`. Logs stream back live through hub to the shim's stdout/stderr
   (Nix shows them as ordinary build output).
5. On success the worker chunks every scratch output's NAR (bounded in
   size and by the build deadline, where the build has one) and
   announces the chunk manifests.
   The hub requests the chunks its cache lacks and assembles each NAR,
   checking every chunk's BLAKE3 against the manifest as it relays. The
   shim unpacks each output in place, where Nix reads it (the scratch
   path, or the place build.json version 2 names for it), replacing what
   an earlier attempt left there, and exits 0 after the verified
   end-of-stream events. Builder failure ⇒ shim
   exits with the builder's status; Nix reports a normal build failure.

## Sandbox

We re-implement the sandbox rather than driving builds through the
worker's Nix (its daemon serves only as the input store).
Reference implementations: `nix/src/libstore/unix/build/` and
`nix/src/libstore/darwin/build/sandbox-defaults.sb`.

* Linux: `unshare(CLONE_NEWUSER|NEWNS|NEWPID|NEWIPC|NEWUTS|NEWNET)`,
  then a fork so the builder execs as PID 1 of the
  new PID namespace — its death kills every descendant, so daemonized
  builder children cannot outlive the build. Input paths are bind-mounted
  read-only (`MS_NOSUID|MS_NODEV`) at their store paths inside a private
  root, scratch outputs are created in a writable store dir, the shipped
  tmp dir is bind-mounted at `tmpDirInSandbox`, minimal `/dev` (nodes,
  `/dev/shm` tmpfs, devpts), fresh `/proc`, loopback brought up, stub
  `/etc/passwd`, then `pivot_root` + detach of the old root. The uid is
  remapped via the user namespace (no separate build uid yet). Last,
  before the builder execs, Nix's seccomp filter is loaded (`setupSeccomp`
  in Nix 2.35: EPERM for setuid/setgid mode changes, ENOTSUP for extended
  attributes; needs libseccomp 2.5.5 or newer). When the
  worker's cgroup is delegated (systemd `Delegate=yes`), each build runs
  in its own cgroup with an optional `memory.max`, torn
  down via `cgroup.kill`. The memory a worker registers for its builds
  is MemTotal, or less where the agents' slice (where every agent and
  its builds run; a host may cap it) or a cgroup at or above the
  worker's own caps it. At the slice's cap nothing holds a build to its
  share: `memory.oom.group` is set only with `build-memory-max-bytes`,
  so the kernel kills single processes of any build in the slice.
  `--sandbox-bin-sh` binds a static shell at
  `/bin/sh` like Nix's busybox sandbox path. Builds requiring the
  `uid-range` system feature get a disjoint 65536-uid block (Nix's
  auto-allocate-uids scheme, root worker required), run as in-namespace
  root, and see their own delegated cgroup subtree at `/sys/fs/cgroup`
  — enough for systemd-nspawn inside the sandbox. `--emulate
  system=/path/to/static-qemu` advertises foreign systems; such builds
  get the emulator bound into the sandbox and registered in a per-userns
  binfmt_misc instance (kernel 6.7+); a nested user namespace drops the
  registration-time root back to uid 1000 for the build. On root
  workers with `/dev/net/tun`, builds with network get a private
  network namespace with user-mode NAT (the embedded
  [presto-pasta](https://github.com/Mic92/presto-pasta) datapath, run
  by a helper process that drops to an unprivileged uid) instead of
  the host namespace: host abstract sockets and loopback services are
  unreachable. The worker's `[fod-network]` setting adds an ordered
  allow/deny rule list (a destination, required: an address, a CIDR,
  `private` or `any`; protocol, ports/port ranges; first match wins)
  evaluated for every outbound connection of such builds. Without a matching rule only a
  public destination off the worker's own networks is reachable; the
  worker's own addresses never are.
* macOS: no mount namespace, but inputs already live at their real
  /nix/store paths thanks to the daemon import. The worker leases each
  build to a per-uid agent (`tribuchet agent`, a socket-activated
  launchd daemon running as one of the `_tribuchetbldN` build users):
  the agent unpacks the shipped tmp dir into its own scratch dir,
  which becomes the cwd, and env values referencing the hub's
  `tmpDirInSandbox` (e.g. `/build` from a Linux hub) are rewritten to
  it, so no symlink is created at a hub-chosen path. The agent applies
  a deny-default Seatbelt profile via `sandbox_init_with_parameters`
  before exec'ing the builder, modeled on Nix's `sandbox-defaults.sb`
  (reads stay permissive; writes are scoped to the scratch dir,
  outputs, and specific device nodes; signals are limited to the
  sandbox). The agent and its builder share a uid, so the profile is
  the only wall between them: an escaped builder could tamper with its
  agent, but not with the worker or other builds. Since the agent, not
  the worker, owns the builder process, running builds survive worker
  restarts and are re-adopted.
* A gap, fixable: from a Nix that does not say `sandboxed`, a
  fixed-output derivation that passes `outputHash` as a file
  (`passAsFile`) is not told fixed-output by the rule below.
  Its builder gets `outputHashPath`, a file in the build's tmp dir,
  which attach does not read yet, so it sees no declared hash: the
  build gets no network and no log line, and may be declined like any
  other. attach could read the hash from that file under
  `top_tmp_dir/build`.
* A build has network iff Nix says in build.json that it is not
  `sandboxed` (fixed-output or impure;
  `nix/patches/external-builders-sandboxed.patch`). From a Nix that does
  not say, iff it is fixed-output, told from the path Nix
  chose for its one output, `out`, never from the environment it sets
  for itself (`build_json.rs`): fixed-output where that path is the
  store path of the content hash the derivation declares. An `__impure`
  one then gets none. Such a build gets network access (user-mode NAT into
  its own namespace, never the host's network); a worker tells it
  again from the assignment, not by the hub's word. A worker gives it
  a network of its own only on Linux with `/dev/net/tun`; any other
  worker (Linux without it, every macOS one) refuses such a build, its
  outputs reused or not, rather than run it in the host's network. Only a worker with it advertises the
  `tribuchet-network` feature, which the hub requires of a worker for
  such a build; no macOS worker does, so the hub answers a darwin one
  as step 2 says for a system no worker serves. Workers older than the
  hub never advertise it, so workers are upgraded before or with the
  hub.
  A hub also sends a build whose outputs land elsewhere than its scratch
  paths (a floating content-addressed derivation under build.json version
  2) only to a worker advertising `tribuchet-root`: one each of whose
  builds writes under a root of its own, as a Linux worker's do. Older
  workers never advertise it, nor any macOS worker, and a worker without
  such a root refuses a build that requires it, whoever handed it out.
  The hub's Nix moves to one that writes version 2 last, once every worker
  is upgraded and `/workers` lists the feature on every worker for each
  system it serves that is not a Darwin one: until a worker lists it, such
  a build is declined to the client's Nix, which builds it on the hub's
  host without a word, up to its `max-jobs` at once, or refused where that
  Nix cannot build it.

Accepted tradeoffs: no recursive-nix, sandbox parity is ours to maintain,
trusted worker pool assumed (output authenticity rests on the
authenticated transport).

## Security

* Transport: mTLS by default; `tribuchet ca` issues the CA and
  per-worker certs (finite validity: 10y CA, 2y leaves; no revocation
  yet — rotate the CA if a worker key leaks). With `auth =
  "tailscale"` the listener runs plaintext and the hub asks
  tailscaled's LocalAPI `whois` for the peer's node name and ACL tags
  on each session, so WireGuard provides confidentiality/integrity
  and the tailnet provides identity (optionally gated to
  `tailscale-allowed-tags`).
* Output authenticity comes from the authenticated worker session
  (mTLS or tailnet identity). The hub checks every output chunk against
  the worker's manifest, the client's Nix computes narHash on import.
* The attach socket is group-restricted to `nixbld` (the hub refuses to
  start without that group). Request validation pins every client-chosen
  path.
* The worker validates everything the hub sends (build ids, store paths,
  builder, sandbox dir) before using it in filesystem operations — a
  compromised hub does not get filesystem primitives on workers.

## Placement

The worker that asks takes the first queued build it can, in the
queue's order, unless another connected worker that serves it has an
idle slot (a free slot, not the one build a worker stages ahead while
every slot is busy) and ranks before it for the build, or the asker
has only that lookahead. That worker is woken, and takes it when it
asks; the asker goes on to the next build (`hub/placement.rs`). A tie
stays with the asker, and among the others goes to the one connected
first.

The workers compared for a build, each with an idle slot that serves
it, rank by where it would finish first: its seconds on a worker of
factor 1 from its key's runs, over the worker's factor (Worker speed),
times one plus the worker's fullness with it. Where those seconds, or
the factor of any worker compared, are unknown, they rank by fullness
alone, the least full first: a worker never compared for speed has no
measured factor, not 1. A short build, under 10 s on a worker of
factor 1 (`SHORT`), ranks instead first where it fits, its worker's
builds with it expected to use no more cores than the worker has; then
on the slowest workers compared, those within 1.1x of the slowest
factor among them (`TIER`); then by fullness. This keeps the faster
ones' slots for longer builds.

A worker's fullness is the larger of the cores its builds are expected
to use, this one counted, over its cores, and their expected memory
over the memory its builds may use, both as the worker reported them
when it registered. Fullness, seconds and factors count only where
every worker compared reported cores above 0; otherwise none ranks
before another. Memory counts in a comparison only where every worker
compared reported it above 0. A build counts against its worker, at
what it was expected to use then, from its dispatch, just after the
worker takes it from the queue, until it settles: a worker that asks
in between ranks without it. After a hub restart the builds still
running count against no worker until each is submitted again by its
client and resumed by its worker; a worker registering again does not
count them.

What a build is expected to use comes from what builds of its key used
(`hub/placement/used.rs`): its system and stem, the name less its
versions and hashes (`ghc-9.14.1-with-packages` is `ghc-with-packages`,
not the compiler's `ghc`). Its cores are the median of the cores, CPU
time over wall time, of the key's last 8 runs that succeeded with a
wall time, or one core where the key has none; its memory is the
largest peak of the key's last 8 runs that succeeded with a peak, or
1 GiB where the key has none.

On a worker that declared a build timeout, a lost key's build
(`HubState::take_job`, `hub/lost.rs`) is not tested for memory: it runs
alone, on a worker holding nothing, which `Residence::drain_for` drains
for it without weighing memory; made to wait there for memory, a build
larger than that worker would keep it empty and never run. Alone, it
goes over that worker's memory only if it needs more than the worker
has.

### Worker speed

Workers differ in how fast they run the same build, and a worker can
change. The hub models them as uniformly related machines
(`hub/placement/speed.rs`): build b takes p_b / s_w on worker w, a
time of its own over a speed factor of the worker's, the same for
every build. A speed per build and worker would need runs of one key
on every pair of workers.

The factors are learned from runs whose dispatch was quiet. A run
teaches speed if it succeeded with a wall time and its dispatch was
quiet and not resumed. Quiet is tested once, when the build is
dispatched, on what the hub knows then: the expected cores of the other
builds dispatched to the worker and not yet settled at most a quarter
of the cores it reported, not what they used; a worker that reported
no figure for its cores is never quiet. Builds dispatched to the worker
later, while the run goes on, are not seen: a busy worker's runs teach
under load the test missed, and it reads slower than it is. A dispatch
is resumed when the hub hands a worker a build it still holds, or when
the worker answers an assignment that it already holds the build
(`Resumed`): its run may have ended before the dispatch, under a load
it did not see. A run that is not quiet still counts toward its key's
seconds (below).

Two runs are compared only if their mean length, in ln, reaches 1 s
(`SHORTEST`). A build that short takes a worker's fixed cost per build
more than its own work, and the workers' ratio there is not theirs on
longer builds. The cut is on the pair's mean, a length both runs
share, so that which run was noisily short selects neither.

Each run that teaches is compared with each other worker's latest such
run of its key that came since this worker's previous run of it
(ln t_a - ln t_b = ln s_b - ln s_a, the build's own time cancelling):
each pair of runs is compared once, so one run counts in at most two
comparisons per other worker, with its latest run before and its next
after. A run's key is the one its expected cores use (Placement), so
the runs a factor compares are those counted as one build's. The
factors fit the comparisons by least squares, with two departures:

- A comparison is clamped to within 0.5 in ln of the fit when it is
  made (`BOUND`). The clamp is not a Huber M-estimate: a comparison is
  not revisited as the fit moves, so the factors depend on the order
  runs arrive in.
- Each pair of workers' comparisons decay with a window of 1,000
  (`WINDOW`), counted in comparisons of either of its workers: each
  comparison either takes part in weighs the pair's earlier ones by
  (1 - 1/1000)^(1/2), so a pair compared only with itself decays by
  1 - 1/1000 a comparison. A pair no longer compared, as of a worker
  retired, fades as its other worker is compared with others. A worker
  that is not compared, as when it is offline, or online with runs
  never quiet, ages none of its pairs itself, but the others'
  comparisons age them: its factor fades toward 1, and is relearned
  when it is compared again. A pair ages by its own workers'
  comparisons, not by every comparison the hub makes. The square root
  is the window's unit, a pair's own comparison counting twice: without
  it a pair compared only with itself decays as at a window of 500.

A prior pulls each ln s toward 0 with the weight of 1.17 comparisons
(`PRIOR`). A worker never compared has factor 1, and one compared a few
times lies between 1 and what its comparisons say. Factor 1 is the
mean, in ln, of each group of workers connected by comparisons,
directly or through others, those no longer serving included: their
factors stay in the fit. Factors are relative within a group only; a
worker never compared is a group of one.

The fit is renewed once per as many taught runs as there are workers
with a timed run: between, comparisons are clamped around, and factors
read from, the last fit. Solving costs O(workers^3), so renewing it so
costs O(workers^2) a taught run.

A build's seconds on a worker of factor 1 are the median, over its
key's last 8 runs that succeeded with a wall time, of each one's wall
time times its worker's factor, and on worker w it is expected to run
them over w's factor. These are read from the factors when asked, not
kept with the job, as a refit changes the factors. The take reads them
(Placement): a build's seconds at factor 1 over each worker's measured
factor, times one plus that worker's fullness.

## Scale & state

What a build is expected to use comes from the runs of its key
(`hub/placement/used.rs`): its system and stem, the name less its
versions and hashes. A key with no run takes the longest dash-prefix of
its stem that has one, then its class (its system and whether it
declares `big-parallel`), then a fixed prior. A `big-parallel`
declaration picks the class (its runs, and the cores a key without a
succeeded run takes) and the prior; nothing else in what a build is
expected to use.

MVP targets 2–10 workers and a few clients: all scheduler state is in
memory. The one thing the hub keeps on disk is the build record, a
SQLite file (`[placement] record`, by default
`$XDG_STATE_HOME/tribuchet/record.sqlite`) with a row for every build
result that carries usage: the time, the system, the derivation's
name ('' where none could be read), the exit code and the usage, the
build's id, dedupe key and output, the worker that ran it and whether its dispatch was quiet; a
`source` row beside a result whose build's sources the hub's daemon gave
(a record from before that table gains it as a hub takes it, and the
fold reads it, so a restarted hub expects builds by their sources
again); and a `dispatch` row for every dispatch, with the worker, the session's
admission, what the build is taken to use and from which runs (its
sources', its name's, a prefix's, its class's or a prior) and the worker's cores.
It is appended to and never changed, and what the hub learned of
builds' cores and memory and of workers' speeds is its fold, taken at
start. Where the worker's CPU arbiter sampled a build, the result's
profile (`BuildProfile`) is a row of the table `profile`, by the
result row's `id`, committed with it: the hub stores it and reads it
for nothing. A build's sources, the content-addressed inputs it
consumes (Build flow, step 2), have runs of their own within its name:
each run of a build with sources teaches them, as it teaches its name.
Where one of their runs succeeded with running time, the build is
taken to use their cores, running time and largest peak; else as
without them, with no less memory than their largest peak, since a run
that failed or was killed bounds what its build needs from below. The
record is not a source of truth for scheduling: a hub whose record
is unreadable or of another schema starts from nothing learned, as a
hub without one, and does not write that file; one whose record
another hub writes folds what it reads and records nothing. One
thread commits the rows (WAL, every commit synced); a batch whose
commit fails is kept and committed with the next rows, so the record
stays the fold of what the hub learned. Alert on
`tribuchet_hub_record_uncommitted_rows`: rows wait in memory while
commits fail.

A worker that declared a running-time limit (`build-timeout-secs`,
sent at registration) admits a build for its memory only
(`Seat::admits`): the bytes its builds are taken to use and this one's
fit the memory it reported, or it holds nothing and is the largest of
the limited workers serving the build, so a build larger than every
worker waits for that one and is not failed for its size. A build that
neither a session with an idle slot nor the asking one admits stays
queued; every run on a limited worker ends by its limit, so the wait
ends with them. A worker that reported no memory admits any; one that
declared no limit takes as before. Once a build has waited `AGE` (3000 s, not measured here), the
limited worker serving it with room for it soonest, by its builds'
expected ends (dispatch plus expected seconds), is kept for it as in
EASY (Mu'alem and Feitelson, 2001): it takes a later build only as a
backfill, one expected to end by then or to fit beside the kept build.
A worker is kept as a scan of the queue reaches the build, so only the
builds behind it in the queue's order are held to backfill there.
A build whose key (its system and name less versions, `Used::key`) has
no run that succeeded with its usage measured (`Used::succeeded`)
waits while a limited worker takes or routes another build of its
key: the key's
builds go one at a time until one succeeds, each taken with what the
run before it taught, and each wait ends with that run, by its limit.
The hold begins at the take, under the queue's lock, not at the
dispatch after it.

The fold runs before the hub tells systemd it is ready. While it opens
the record, the hub asks systemd, at once and then every 10 s, to
extend its start timeout by 30 s (EXTEND_TIMEOUT_USEC), the later asks
only if the fold has progressed since the last: a count its reading
advances (SQLite's progress handler, every 1,000 VM steps). A long
fold is not killed; one that hangs (a stuck filesystem, a syscall that
never returns) stops being extended and is killed at the start
timeout, or 30 to 40 s after its last progress if later. "build record
folded" lists every worker's speed factor and the weight of its
comparisons, and the dispatch line adds the worker's `speed` and
`expect_secs_on`, the build's expected seconds there.

Each dispatch is logged with what the build is taken to use, where
that expectation came from (its sources' runs, its name's, a prefix's,
its class's or the prior) and the count of OOM kills among those runs; nothing
ranks by the last two. A dispatch whose worker's expected memory, this
build counted, is more than the worker's memory, as for a build larger
than every worker, is logged as such ("placed over predicted memory"),
and its dispatch line carries the worker's expected load and size.

The hub's replay buffer is capped at 256 MiB per
build; slow dedupe subscribers are left behind rather than buffered. A
client that joins a build past that cap, or that the cap overtakes,
misses the log lines the buffer no longer holds, told so, and gets the
outputs in full: what the buffer let go of is read from the chunk cache,
which keeps them until ten minutes after the build ends.

Each worker reports, when it registers (`worker/caps.rs`), the CPUs its
own affinity and CPU quota allow, and the memory its builds may use:
MemTotal, or the `memory.max` in `/sys/fs/cgroup` where that is lower
(a container's limit). A worker that cannot tell leaves either unset,
as one older than these fields does. The hub logs both; hub.toml holds
no table of workers.

The build record's replay tool `hub/record/replay.rs` is an ignored
test that predicts each scored run of a copied record by the fold
before it is learned, with worker speed and without (its command in its
header). It refuses a record in which a run does not name its worker.

In what builds are expected to use (`hub/placement/used.rs`), a run
that did not succeed, failed or OOM-killed, teaches memory only, and no
timing: its peak, cut short by the kill or the failure, is
right-censored, a lower bound of what its build needed. It teaches its
key, its stem's prefixes and its class like any run. A key's memory is
its largest peak, censored or not: a bound of its own builds. A
prefix's is the largest peak that succeeded, or with none, the largest:
a stem's peak censored above its siblings' successes, a runaway's,
bounds that stem, not another's guess, while a sibling of a killed
build with nothing else to go on guesses no less than its peak. A
class's is the 90th percentile of its peaks by the Kaplan-Meier
estimator (Kaplan and Meier, 1958): a censored peak moves its weight to
the peaks above it (a success first at a tie), and where censored peaks
leave the quantile undefined, short of the 90th percentile at the last
success, the 90th percentile of all its peaks, censored or not, and no
lower than its largest peak that succeeded, which bounds it from below
as each build needs at least its peak. At a key or a prefix, a censored
peak no higher than one that succeeded in its window is not added (its
kill still counted), which would push measured runs, and their timing,
out of the window; the smallest such success moves to the newest place
instead, so a peak no lower than the censored one stays as long as that
run would have (`Runs::learn`). The class takes every run. A run that
did not succeed is learned at its own peak, not at a guess of its
build: being cut short bounds its own need, nothing else, and a run
that reports no usage teaches nothing at all (a setup failure reports
none, `fail_build` in `worker/session.rs`; an execution error or a lost
agent connection reports it zeroed, `worker/resume/delivery.rs` and
`worker/build/agent_exec.rs`). Learning reads nothing but the results,
so the build record's fold is the live history. A key none of whose
runs succeeded takes the guess of the first of its prefixes and class
with a run that succeeded, else the prior, no lower than its own
largest peak: its failures bound its need from below and say nothing of
how far above, so neither they nor its kin's failures stand in for a
measured need. A first run that fails early, at 200 MiB, of a key whose
prior is 38.5 GiB, leaves its next build at 38.5 GiB, not at 200 MiB. A
run with no running time (a worker can report none) teaches no timing.
Keys are never dropped. A build's expectation is taken each time a
worker would take it, so what a run of its key taught meanwhile counts.

### Chunked staging

A manifest is a path's FastCDC chunk boundaries and BLAKE3 hashes; the
worker answers with the chunks it lacks and only those are transferred.
Warm workers skip most bytes this way and re-staging a cached closure
costs one round trip. The hub remembers per session which paths a
worker has, so repeat builds carry bare path names only.

The path info for a manifest comes from the hub's own nix-daemon.
Once a failure of class c has repeated θ(c) times in a row on the same
request, as that build counts them, each client whose Nix builds it is
declined and the others fail, naming the cause; otherwise the build
waits, backing off from 1 s to 30 s without holding a connection, and
its clients are told once; once they have all been gone 10 s it fails,
as a dispatched build is cancelled (`hub/relay/daemon.rs`):

| class | θ |
|---|---|
| a refusal of the request, a handshake the hub cannot speak, a new connection closed before the handshake as the daemon's journal says it refuses the hub's user | 1 |
| a message the hub cannot read | 2 |
| a request the daemon drops as its journal says a worker crashed | 3 |
| anything else: a drop or close with no such word in the journal, no answer within a minute, a silent daemon's included | ∞ |

Both sides back this with an on-disk chunk store (hub:
`chunk-cache-bytes`, worker: `chunk-store-bytes`, 10 GiB default): append-only packs with S3-FIFO eviction, chosen over LRU
because cold stagings are one-hit-wonder scans. The store is never a
source of truth — a lost or corrupt chunk costs a re-transfer and the
daemon's NAR-hash check backstops correctness, so the whole directory
can be deleted at rest. A chunk evicted before use is requested again.

Hub restarts cancel nothing, without any state handoff: on SIGTERM the
hub exits once the build record's writer has committed the rows queued
to it (at most three commits, each waiting at most 5 s for SQLite's
lock, its sync unbounded; the service manager's stop timeout bounds the
rest, and the activated socket listens meanwhile), and the replacement
reconstructs its state from the edges and what it learned from the
record. Workers re-register and announce the dedupe keys of builds
they still hold (running, or finished but undelivered); attach clients
reconnect and resubmit the identical request, whose deterministic
dedupe key routes it back to the worker holding the build, which
resumes (or just re-delivers the finished result) instead of building
again.
A run of a build this hub itself dispatched and has since ended is
cancelled once its worker, known by name, has announced it as held
for longer than the cancellation grace period with no build asking
for it.

A dispatched build lost with its worker's session is requeued. A loss
the worker resumes costs the build nothing; the fourth genuine loss (a
run that started, its worker back without it) or the
thirteenth loss in transport (every other loss) gives the build up:
it is handed back to its clients' Nix, or, if it has network
(fixed-output or impure), it fails (`hub/losses.rs`, `give_up` in `hub.rs`).

Worker redeploys are plain unit restarts: builds run under the
per-uid agent services, which hold the log and exit status until a
worker collects them, and resume state is persisted in the build
dir of each run (`builds/<id>.<n>`, a new one for each run of a build
id). The replacement worker re-adopts running builds from their
agents, supervises them to completion and redelivers finished
results. A build leases a slot and its agent together, only while
fewer than min(`max-jobs`, reachable agents) leases are held. The
builds it adopts all lease their own agent, also past that bound: it
starts no new build until fewer run. The cleanup of an orphaned agent
build counts in the same way while it runs. A build whose agent does
not answer its start keeps its lease without an agent (that agent set
down) until another is free or the build is cancelled; a lease given
back, an agent back from down and a cancel each wake it. An agent that
takes the Adopt call and does not answer it within 7 s does not hold
up the worker's start. A build with a deadline keeps its key and its
lease until the agent answers or the deadline passes, its agent then
set down; one without is dropped like a build its agent no longer has.
A hub cancel of a held build fails it at once; it is killed once its
agent answers, unless its key was assigned again meanwhile. An agent
answers Adopt and Status at once whatever Kill or Finish it runs (each
on a thread of its own; Kill, Finish and Cleanup take turns, so no
kill sweep kills another's helper), and once a Start has registered
its build. It does not while a Start stages its build, while it runs a
Cleanup, or for up to 10 s behind a client that connects and sends
nothing.
The hub covers the
session gap by requeueing instead of failing jobs whose worker
session died; the attached client sees a pause, not an error. For
`worker-grace-secs`, or until that worker registers again, such a
job, once its assignment was sent, is kept for its worker (by name):
a quick reconnect resumes it instead of another worker running it a
second time. A full
stop behaves the same way: builds keep running, and their results
wait on disk until a worker starts again (or expire undelivered).
The hub knows a reconnecting worker by name: the hostname it reports
(not anything in its certificate), or with `auth = "tailscale"` its
tailscale node's short name. No two workers may share a name, nor two
workers one tailscale node. The hub does not check, so a shared name
goes unnoticed, and a build kept for its worker through the reconnect
grace can be released while that worker still runs it, and run twice.
Give each worker its own hostname, and a container `--hostname`:
podman otherwise uses its ID, new on every recreate, or with
`--network=host` the host's own hostname.

## CPU arbitration

The worker's CPU arbiter (`worker/arbiter.rs`) has no setting: it is
on wherever it can run (below), and no option turns it off. While the
oldest parallel build (by its start, persisted with it, so the same
after a worker restart; ties by key) keeps every CPU busy, the other
parallel builds are frozen (`cgroup.freeze`). A thread samples every
build that has a cgroup each 200 ms (`SAMPLE_EVERY`): its threads in
state R, from /proc.

When a follower is frozen is the arbiter's rule, not a bound
(`Policy::step` in `worker/arbiter/policy.rs`). A build is parallel
once the mean of its runnable threads over its last `WINDOW` samples
(5, one second) reaches `PARALLEL_AT` (4, whatever the CPU count),
serial once it falls to `SERIAL_AT` (2), and keeps its phase in
between; the leader keeps every CPU busy at a sample at which it is not
frozen and its runnable threads are at least the worker's CPUs. Nothing
is frozen until the same leader has kept every CPU busy at every sample
for `SATURATED_FOR` (5 s), nor within `REFREEZE_AFTER` (5 s) of a thaw,
nor at a sample that thaws a build. Then each other build that may be
frozen is, if its mean has stayed at least `PARALLEL_AT` at every
sample at which it ran for `SATURATED_FOR`: one burst freezes nothing,
and a follower whose mean dips below `PARALLEL_AT` starts that count
again. So a follower is frozen no sooner than `SATURATED_FOR` after
both the leader's saturation and its own sustained parallel demand
began, and the rule sets no time by which it must be: how late depends
on when the two began, on the samples (`SAMPLE_EVERY` apart) and on the
host's load. The worker can still refuse
a freeze the rule asks for: when what the frozen builds would pin
together does not fit the memory rule below, or when its cgroup.freeze
cannot be written or the freeze is not reached within `FREEZE_TIMEOUT`
(5 s), after either of which that build is never frozen again.

A frozen build is thawed at the first sample at which the leader leaves
a CPU spare or has ended, when the memory rule needs the room, when its
lease ends, or when the freeze is not reached; nothing bounds how long
it may stay frozen otherwise. Builds stay frozen only while what they
pin together (each its memory.current less its page cache; swap is no
room) fits each capped cgroup's headroom and the host's MemAvailable
(`worker/arbiter/memory.rs`).

The worker freezes and thaws a build only through the write-only handle
on its cgroup.freeze that the build's agent sends with the lease; the
file stays the agent's, so neither the worker nor any build can open it
to write. No freeze outlives the worker that made it: the agent thaws
its build when the lease's connection ends, however the worker ended;
the worker unit's ExecStopPost thaws every frozen build cgroup of its
agents as root once the worker has exited; and a worker thaws, through
its handle, a build it adopts and finds frozen. Should the sampling
thread end, it thaws every build that has a handle and the arbiter is
off for the rest of that worker's life. None of these thaws asks who
froze the build: they also undo an operator's own freeze of a build's
cgroup. A freeze of the agent's unit is left alone by all of them.

Nothing is frozen on a kernel that does not count a cgroup's frozen
time (`frozen_usec`, before Linux 6.18; the worker says so at start),
where builds have no cgroup of their own or the agent sends no handle,
on macOS, or with `max-jobs = 1`.

The seven constants named above are constants in the source, not
settings, and none comes from a measurement. Measured on synthetic
workloads, an earlier form without a bound on frozen time finished
builds 7.1-8.2% earlier on average and the oldest 33-34% earlier; a
form with a bound (since dropped), re-measured on other workloads,
showed no mean gain and the oldest 18-21% earlier, and a later run of
it on a 4-vCPU mix of small builds found no measurable benefit, a
harness that could not test oversubscription. The form here was not
measured as it stands.

On Linux a worker also reads `/proc/net/unix` every 10 s and sets
aside each free agent whose socket nothing listens on, as a build
started on it would; the agent is back once it answers a probe. The
table lists the sockets of the worker's own network namespace, each
under the path it was bound by. A live agent bound in another
namespace, or whose socket file was renamed or is mounted at another
path, is therefore set aside and returned at every rescan. One whose
path holds whitespace, which the table prints raw, is left to the
build started on it.

A build with no attach client is kept while no waiting build wants its
slot, however long. Under demand, one whose clients have
all been gone 14 s is given up, the one with the least work sunk (its
run time) first, and no more than the waiting builds can use, counted
hub-wide (`hub/state/clientless.rs`); and one of a worker's, for each
build with a client that placement left away from that worker's idle
slot, or kept from it, only for its builds with no client (gone 14 s;
`hub/placement.rs`); and one that, as its worker's CPU arbiter's
leader, keeps a build with a client frozen (gone 14 s). None that a
worker holds from
before a hub restart and no dispatch claims is given up: it runs to
completion. One whose result has come holds no slot and is weighed no
more; a result that comes after its build was given up gets no
verdict and no acknowledgement: its worker is told to cancel, and
keeps a finished result only for a later dispatch of its key, a while.

## Known limitations (MVP)

* Workers run up to `max-jobs` concurrent builds over one session; a
  build the arbiter has frozen holds its slot without running.
* The hub's tmp-dir tar and the worker's unpack walk their trees
  through directory fds with O_NOFOLLOW, but output packing (our NAR
  serializer) and unpacking (harmonia-file-nar) resolve paths. Output
  packing therefore trusts that nothing rewrites the finished build's output tree while
  it is being packed (builds run under disjoint uids, so only root or
  the same build could).
* Stopping the worker does not stop its running builds (KillMode=
  process); an operator who wants them gone must kill the build
  cgroups too.
* Results are kept until the hub acknowledges them, but log replay
  offsets advance when a chunk is handed to the session, so a few log
  lines in flight when a session dies are skipped on resume.
* The attach socket sets no HTTP/2 keepalive: an attach client that
  stays connected but reads nothing keeps its stream while its build
  runs.
* An output delivery fails its build when the hub's chunk cache cannot
  store or read back a chunk of it.
* A producer's run killed because no attach fetched its listener in
  time (its handoff expired, DD10) is recorded as its worker reports it: a
  `result` row with exit code 1 and its usage, like a builder's failure.
  Placement history takes it as it takes any failed run
  (`hub/placement/used.rs`): it teaches no running time, and a peak it
  reports bounds its key's memory from below. The loss is charged to
  transport and marks no key lost; but the record alone cannot tell it
  from a failure. The hub's journal can: an expired run's `build usage`
  line is followed by `build lost in transport` for the same id, a
  builder's failure by none. To be marked in the record if a
  failure-rate count over producers needs it, once they are deployed.
* An abandoned queued job is dropped when a worker would have picked
  it up, not immediately.
* A build's timeout and max-silent-time count the time it runs: the
  time its cgroup was frozen (`frozen_usec` in `cgroup.stat.local`,
  Linux 6.18 or later; zero where there is no such count) is left
  out. The arbiter freezes builds (CPU arbitration, above); one
  frozen from outside and never thawed is ended by neither limit
  while its worker runs.
* With no bound on frozen time, a follower waits on the parallel
  builds older than it. A leader that hangs while spinning on every
  CPU holds every younger parallel build on its worker frozen until
  a limit of its own ends it: its running-time timeout
  (`build-timeout-secs`, none by default, or its client's lesser one)
  or, where one is set, its max-silent-time if it writes no log or the
  worker's max-log-size if it writes too much (both off by default).
  The next oldest then leads. A build started later never leads over
  an older parallel one, so the wait can reach that timeout once for
  each older parallel build, and nothing but these limits bounds it.
* A producer's attach reads no hub event while it fetches a run's
  listener. A fetch that comes before the agent started the builder
  waits on the worker until the listener arrives or the run ends, a wait
  bounded by the worker's progress, not by a deadline of its own.
* A freeze still counts against wall-clock timers the worker does not
  own. A build's own (test drivers, watchdogs): one whose tests time
  out by the wall clock fails if it is frozen longer than their slack.
  A frozen build's connections: the remote side's send or
  idle timeout. A Nix client's `timeout` and `max-silent-time` where
  Nix is not patched to leave them to the external builder: such a
  client counts both by the wall clock, and a frozen build writes no
  log, so its max-silent-time can end the attach during a freeze, and
  the build is then one whose clients are gone.
* The frozen builds' memory rule is a margin, not a bound: a frozen
  build keeps what it has, and a leader that grows faster than one
  200 ms sample can still fill a capped slice.
* Dedupe attaches duplicates to the first attempt, so a transient
  failure propagates to all attached submitters (same as Buck2's RE
  dedupe behaviour).
* The Linux builder keeps the worker's kernel uid (remapped in the user
  namespace); there is no dedicated unprivileged build user yet.
* Attach declines every build in a diverted store (`realStoreDir`
  other than `storeDir`) before submitting it to the hub, ones with
  network included: a client Nix that can build locally then builds it in
  its host's network.
* Input chunks are verified against the hub's manifest and the daemon
  checks the NAR hash the hub declared, but both come from the hub: the
  worker trusts the mTLS-authenticated hub for input content.
* Speed's quiet test reads the load at dispatch only: builds dispatched
  to the worker later, while the run goes on, are not seen (Worker
  speed). An open question for a later change: test the load over the
  run's whole lifetime, as the result arrives.
* While any worker compared for a build (one with an idle slot that
  serves it) has never been compared for speed, finish and the short
  rule are off for that build: fullness alone ranks the workers
  (Placement). A new worker gets a factor once one of its quiet runs
  and another worker's of the same key reach 1 s in their mean, in ln;
  until then each build it could take is placed by fullness alone.
* From a Nix that does not say `sandboxed`, a build's network is told
  from its output path: a fixed-output build Nix runs at another
  path (`--check`, `--rebuild` or `--repair` of a valid output) or
  under git hashing is not told fixed-output, and gets none; attach
  says so in its log, where Nix reports the fetch or hash mismatch.
* With `externalBuilders.dynamic`, the hub's nix.conf fragment lists
  only the systems a known worker serves, and nix.conf lists none of
  its own: for a system no known worker serves, Nix never asks the
  hub, and the hub host's own nix-daemon builds a build with network
  for it, in the host's network. A known system stays listed while its
  workers are away, so its builds go to the hub, which declines them
  once no worker is expected back within `worker-grace-secs`. No VM
  test runs a hub in dynamic mode: only unit tests cover the fragment
  and the known workers.

## Deployment

Hub and worker read their settings from TOML config files
(`--config`, default `/etc/tribuchet/{hub,worker}.toml`); only the
one-shot `attach` and `ca` commands take their parameters on the
command line. `nixosModules.default` ships hub and worker services
(`services.tribuchet-hub`, `services.tribuchet-worker`): the hub is
socket-activated, the worker unit delegates its cgroup subtree for
per-build limits and restarts on package bumps and settings changes
while running builds keep going (KillMode=process plus re-adoption).
The agent units run at OOMScoreAdjust=-1000, which the kernel's OOM
killer never picks; each build starts at score 0 and cannot lower
it.
The e2e test consumes the same module. Only a worker serving the
handoff socket (`services.tribuchet-worker.handoffSocket`) advertises
`builder-rpc-v0`, for its native system, and so builds
dynamic-derivation producers. Set that socket only on the hub's host,
where attach runs; the module then passes attach its path. macOS
hosts use the
`darwinModules.default` nix-darwin module, which ships both services:
the hub adopts its listeners from launchd (`launch_activate_socket`,
the analogue of the socket-activated NixOS unit), the worker's
launchd daemon execs a stable symlink that activation flips before
restarting the daemon, and one socket-activated agent daemon per
build user runs the builds. Both hub and worker run as the
unprivileged `_tribuchet` user. Under systemd, hub and worker ping its
watchdog only while the runtime's own timer fires (`sd.rs`), and
tokio's eager driver hand-off keeps a task that blocks one runtime
thread from stopping that timer (`rt.rs`).

## Dynamic-derivation producers

A producer is a derivation requiring `builder-rpc-v0`: its builder gets
a socket to the client's store (`NIX_REMOTE`), through which it adds
objects and submits its outputs while it runs. Under Tribuchet its
builder runs on a worker, and attach carries each connection on that
socket to the client's.

* Detection: a build is a producer iff its requiredSystemFeatures has
  `builder-rpc-v0` (`proto::producer`, which attach and the hub ask).
  `NIX_REMOTE` never decides: a recursive-nix build has one too.
* Late join: the hub replays to a client that joins a producer's
  build in flight the latest fresh RelayReady and each resume's after
  it, none of a run a fresh start replaced; every other event goes as
  published.
* A client joining a producer in flight skips a replaced run's
  RelayReady only if it was published before the client joined: one
  published after it joined goes to it as published, even one a fresh
  start replaced before the client's reader got to it.
* A loss of the run of a producer with network once the run reached
  the client fails the build, told why (DD1b): the hub declines no
  client of a build with network at a loss, since its Nix would build it
  in its host's network, and attach tells the hub that its client's Nix
  cannot build any build with network (OQ1). At such a loss another
  producer's client whose Nix said it can build it is declined, and
  that Nix rebuilds it (DD8a).
* RelayStarted: each dispatch of a producer gets a handoff token, 16
  random bytes, which the hub sends the worker in the assignment and
  the build's attach in RelayReady once the run starts (`fresh`) or
  resumes. RelayStarted, which attach sends before the run's first byte
  reaches the client, names such a token. The hub acknowledges it only
  with a token of the run current now (its fresh start's or a
  resume's), so one naming a run gone is not acknowledged: a run whose
  build is requeued is current no more.
* No fresh run once relayed: once the hub acknowledged a run's
  RelayStarted, a loss of the run is
  never followed by a fresh run; a resume, the same run, goes on. A
  client whose build.json says `canBuildLocally` is declined (222),
  and its Nix rebuilds the
  producer in a fresh builder; every other client, one whose Nix does
  not say included, fails, told why, as does every client of a
  producer with network. This is Tribuchet's rule, not Nix's. The
  acknowledgement and every loss take one lock (the relay's): an
  acknowledgement first, and the loss settles the build so; a loss
  first (or a requeue), and the lost run's tokens are acknowledged no
  more. The loss is decided at three points: a loss of a started run
  its worker says is gone, a fresh take of the build, and a worker
  staging afresh a build handed it by key. A loss before the first
  byte follows the loss policy. A resubmission after a hub restart may
  carry `relay_started` (attach sets it once acknowledged), which only a
  producer's request may carry and which is not in the dedupe key; the
  hub applies it before any take can see the build. Whether a fresh
  run before the first byte is worth RelayStarted (its
  acknowledgements and token lists), rather than
  declining every producer whose started run is lost, is unmeasured.
  Measure it once producers run, on the hub's record (producers
  dispatched afresh after a loss, of all producers):
  `SELECT count(*), sum(n > 1) FROM (SELECT build, count(*) AS n FROM
  dispatch WHERE resumed = 0 AND ',' || features || ',' LIKE
  '%,builder-rpc-v0,%' GROUP BY build);`
* Sandbox socket: a producer's `NIX_REMOTE` must be
  `unix://<tmpDirInSandbox>/<name>`, as Nix sets it; anything else is
  refused. Only a producer gets a listening socket there, bound by the
  agent as the builder's uid, mode 0600, on Linux workers only.
* Listener custody: the listener goes from the agent to the worker to
  the request that presents the run's token, every holder but the last
  closing its copy; it is close-on-exec, so neither the setup stage nor
  the builder holds it. The worker records `handed_off` in the run's
  dir only once the send succeeded; a failed send leaves the listener
  for the next request. It expects the run before it says Started, so a
  request waits for the listener however long the agent takes to start
  the builder. Unfetched `HANDOFF_DEADLINE` (60 s) after the
  StartReply, or found by a restarted worker without `handed_off`, the
  run is killed and reported `handoff_expired`; a producer on a worker
  serving no handoff socket is reported so without starting. A resume
  retoken gives a listener not yet handed off its deadline again.
* Handoff authority: the worker hands a run's listener, once, only to a
  request with that run's handoff token: 16 random bytes per dispatch,
  which the hub sends the worker in the assignment and the build's
  attach in RelayReady, and never logs. A resume retokens the run. An
  empty token names no run.
* Handoff expiry: a worker reports `handoff_expired` for a producer's
  run whose listener no attach fetched in time. The hub acknowledges
  that result and settles it as a loss before the first byte, in
  transport (how the farm moved it, never counted against the build's
  attempts), and requeues the build, or gives it up past the transport
  cap.
* **Sole judge.** The client's Nix judges every operation a producer
  makes; Tribuchet carries each connection's bytes unchanged, in order,
  both ways, and parses none.
* **A connection each.** attach splices each accepted connection to
  one of its own to the client's socket, by a task of its own, both
  ways, half-close as half-close: a stalled connection delays no other.
* **Client socket.** build.json's tmpDir (topTmpDir/build) joined
  with `NIX_REMOTE`'s basename; never a constant.
* **No outputs.** A producer's run returns no scratch outputs: what it
  builds it submits to the client's Nix.
* **Gate.** Before a run's first byte reaches the client, attach sends
  RelayStarted naming a handoff token of the run it holds and waits for
  the hub's acknowledgement naming it, or for the run's end (a worker's
  exit code), after which no fresh run follows.
* **Attach exits last.** At a worker's exit code, attach splices each
  connection still queued on the listener and exits once every splice
  ended, since Nix checks the submissions once attach exits. At the
  hub's decline (222) the run was lost and may still run: attach aborts
  its splices instead, so nothing of it reaches the client after.
* **Identity includes the client.** A producer's request carries
  `attach_id`, 16 random bytes per attach process kept across its
  reconnects, which is in the dedupe key (`relay_started` and canLocal
  are not): an attach reconnecting rejoins its own run, another goal
  never joins it. A producer's request without one is refused.
* **Fetching the listener.** A listener attach fails to fetch is a loss
  of the run, not a failure: attach goes on. RelayReady{fresh} of
  another run makes attach close the listener it holds, abort its
  splices and close its gate (none carried a byte: a fresh run follows
  only a loss before any acknowledgement); one naming a token of the
  run held changes nothing.
* **Routing (DD12).** Where attach has no handoff socket (`--handoff-socket`),
  it declines a producer (222) whose Nix can build it or does not say.
  A producer placed on another worker is never fetched: attach is
  refused, "no such run on the local worker", and the run's handoff
  expires. A worker advertising `builder-rpc-v0` is not gated on its
  hub's version: on the hub's host both come from one configuration,
  so one predating producers meets an advertising worker only within a
  switch.
* **A client that cannot build it.** attach refuses, before submitting
  anything, a producer whose build.json says `canBuildLocally: false`:
  once its run reached that Nix, a lost run could only fail the build.
* A client whose Nix does not say whether it can build a producer
  (build.json without `canBuildLocally`) is taken, once the producer's
  run reached it, for one that cannot (`producer::can_local`). Each
  client's answer is stored as it joins and is changed where the run
  reaches it: as the hub acknowledges RelayStarted, each client then
  waiting, and each that joins after, is taken as its Nix builds the
  key once reached (`Replay::reached_when`), and the semantic core is
  told (`Bound`, the client's canLocal now false). This is decided
  under the clients' lock: the acknowledgement records the run reached
  and switches each client's answer under it (the relay's lock inside,
  as a join takes them), and every close or decline reads the answers
  under it, so none reads the run reached with an answer not yet
  switched. Every answer the hub then decides reads that and declines
  no such client: a relayed loss and the hub's own verdict (an input
  missing, the hub's daemon failing) fail it, told why, and at the loss
  caps it is held as any client whose Nix cannot build the key. Before
  the first byte (a fresh admission, a loss before it) unsaid is taken
  as can, as for any build without network.
