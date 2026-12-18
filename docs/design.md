# Design

## Goals

- Single download from WAN per model, fanned out to every box on the LAN.
- Minimal RAM footprint on every node; near-zero idle RSS on peers that are
  only serving files they already hold.
- Deployable the same way on Kubernetes, docker compose, and
  [kindling-spark-os](https://github.com/kindlingai/kindling-spark-os)
  (plain systemd).
- Two roles, root and peer, and a single box can run both at once.

## Non-goals (for now)

- Cross-revision block-level dedup.
- Replacing LAN `/blob` transfers with peer-to-peer piece trading on the local
  network. Segments of one file do come from several LAN nodes at once (see
  "Source selection"), because with partial selections no single peer may hold
  a whole file; LAN sources are chosen from each node's reported segments over
  `/blob`, while public WAN peer-to-peer distribution runs as a WAN fetcher on
  root-eligible nodes.
- A consensus protocol for which root fetches a new catalog entry. Two roots
  racing to WAN-fetch the same new entry is handled with a soft check-LAN
  before pulling, not solved.

## Roles

A node's role is a run-time flag on `model-loader serve`, not a different
binary: `--mode=root`, `--mode=peer`, or `--mode=both`. "Both" means: behave
as a peer (serve what you have, pull what you don't from the LAN first) and
additionally be eligible to WAN-fetch catalog entries nobody on the LAN has
yet. This is what lets a single box be a complete, self-contained deployment.

## Catalog

`catalog.toml` is the fleet-wide desired-state file: every model the fleet
might want, pinned to a source and revision. It is supplied to each node by
whatever deploys it (a k8s ConfigMap, a bind-mounted file in compose, a file
dropped by kindling-spark-os's site layer). model-loader does not sync the
catalog itself, only the model data the catalog describes.

Each node additionally has a small local selection file (`selection.toml`) of
which catalog entries it actually wants to materialize (`wanted = ["*"]` or an
explicit list), so a node with a smaller disk does not have to hold the whole
fleet's catalog. The selection file is re-read on every reconcile, and a missing
one selects nothing: a node no one has picked models for yet still serves
`/status`.

### Partial selection

A node can also hold only part of a revision. `[[partial]]` entries in
`selection.toml` name a model, an optional revision (empty means every catalog
revision of that name), and the pieces to hold:

```toml
wanted = ["small-model"]

[[partial]]
model = "glm-5.3"
revision = "abc1234"
include = ["*.json", "dense/**"] # whole files, by glob
exclude = ["dense/vision-*"]

[[partial.ranges]] # byte ranges of single files
path = "experts/exlr8-layer-003.k4.safetensors"
ranges = [
  { offset = 0, length = 4096 },
  { offset = 1048576, length = 65536 },
]
```

- Globs match manifest paths. `*` matches inside one path segment and `**`
  matches any number of segments.
- The files an entry names are those `include` matches and `exclude` does
  not, plus every file in `ranges`. With no `include` and no `ranges`, the
  entry names every file but its excludes. A file in `ranges` is never
  excluded.
- A model that `wanted` matches is held whole, whatever `partial` says.
- A byte range rounds out to whole segments, so a segment hash verifies
  every byte the node holds. Segments are 64 MiB unless the catalog
  gives a file smaller ones (see "Small segments").
- A file the node holds only in part is a sparse file at its full size.
  Every held segment is at its original offset, so a reader can use the
  absolute offsets from the file's own index. Bytes outside held segments
  are holes and read as zeros; only the ranges asked for are meaningful.
- A file is checked against its whole-file sha256, and marked complete,
  once every one of its segments is held. The sha256 is taken in file
  order as segments stream in; a root keeps a run that lands ahead of it
  in memory (one 64 MiB run per pull worker, node-wide) until it gets
  there. Only what it could not reach, a run that landed with no room or
  was held before a restart and everything after it, is read back from
  the store, so a store across the network is not read a second time.
- `--verify-on-start` re-hashes every held segment of each model once when
  the process starts, and fetches again any segment that no longer matches.

### Small segments

A range rounds out to whole segments, and 64 MiB is far more than gr8's
expert halves (0.2-0.8 MB). The half rule interleaves the ranks, so
every 64 MiB of a width file holds halves of every rank, and a rank's
halves would hold every width file in full. A catalog entry can give
some files smaller segments:

```toml
[[models]]
name = "glm-5.3-exlr8"
revision = "main"

[models.source]
type = "huggingface"
repo = "kindlingai/glm-5.3-exlr8-k2-k3-k4"

[[models.segment_sizes]]
path = "experts/*.k?.safetensors"
size = 65536
```

- The first rule whose glob (as in `partial`) matches a file's path sets
  its segment size: a multiple of 4 KiB from 4 KiB to 64 MiB. Other
  files have 64 MiB segments.
- Only a root reads the rules, when it makes the manifest; every other
  node takes `segment_size` from the manifest. So every catalog in the
  fleet need not agree, but a root's rules must not change for a revision
  once its manifest is published: pin a new revision instead.
- A file of small segments has no `segment_sha256` in the manifest (the
  release's 821 GB of width files in 64 KiB segments would be 12 million
  of them). Its segments are verified as pull-through ones are: a root
  records the sha256 of each it fetched over TLS from the origin, and a
  peer checks each it copies against the sha256 its source sends with it.
  The whole file is checked against the origin's sha256 once every
  segment is held, as before. A root that wants such a file whole fetches
  it the same way, segment by segment. A node vouches for a segment only with a sha256 recorded when its bytes
  were verified, never by hashing them as they are when asked.
- With 64 KiB segments a request for one rank's halves holds about 1.3x
  their bytes (a half is not aligned to segments, so each holds part of
  a segment at each end).

What is per segment and what is not, so a state file stays small at that
scale:

- In memory a node keeps one byte per segment for held, and one for trust
  once any segment of the file is not `manifest`: 25 MB for 12 million
  segments.
- On disk the state lists held segments as runs (`held`, see "Store
  contract for consumers") and trust as runs (`trust_runs`). One rank's
  halves of the whole release are about 30 MB of state, which loads in
  under a second.
- The sha256 of each small segment is in a side file,
  `<store>/hashes/<model>/<revision>.d/<path>.sha256`: 32 bytes per
  segment at its index, written and synced before the segment is marked
  held. It is model-loader's own, not part of the store contract.
- Use times, eviction, disk reservations and in-use marks are per chunk
  of 64 MiB, not per segment. Eviction removes the held segments of a
  chunk that nothing pins together; a pinned segment in it stays. The
  victims of one pass are dropped together, with one state save per
  revision.
- Consecutive segments of one chunk, from the same sources, are fetched
  as one range of at most 256 segments. The holders a fetch tries first
  rotate per chunk, not per segment, so a chunk's segments go to one
  holder in one range, and different chunks to different holders. A source vouches for each with
  one sha256 per segment (see `X-Segment-SHA256` in
  `docs/protocol.md`). A source that vouches for none (an older node)
  is asked for the run again segment by segment.
- A file of small segments saves its state at most once a second while
  its segments land, and once at the end. A root filling a pull-through
  saves it at most once a second (a timer writes what is left), as the
  peer it fills is served from memory. The state on disk holds fewer
  segments than the node does in between, never more; a drop or an
  eviction is saved at once.
- A root pulling through claims each segment it fetches: a request for
  segments another request is fetching waits for them, and fetches the
  rest itself, so requests for disjoint segments of one chunk run in
  parallel and no segment is fetched twice.
- `/segments` from a node holding one rank's halves of the release is
  about a million runs (14 MB), or about 2 MB as bitmaps, which nodes
  ask for (`?bits=1`); an answer may be up to 256 MiB. Eviction keeps
  its victims as runs, one per chunk, and a disk pass asks each peer
  once: counting what could be evicted after eviction reuses the
  answers eviction got.
- A blob request reads what is held from the state the node keeps in
  memory, not the state file.

### Pull-through

A root publishes a manifest for a catalog model at once, from the origin's
file list, the first time a peer or its own selection asks for it. That
manifest has no segment hashes. When a peer asks the root for a range it
does not hold, the root fetches the segments that range touches from the
origin, stores them, and serves them.

A root fetches what its own selection wants the same way, a model it wants
whole included (kindlingai/model-loader#44). So peers get the manifest when
the download starts, not when it ends, and each segment as soon as the root
holds it. The root fetches several files of a model at once, all within its
`--pull-workers` slots: a model of at least that many files is fetched one
chunk of each file at a time, so each file's segments arrive in order and
its whole-file hash is taken as they stream in; a model of fewer files
shares the slots out among them, several chunks of each. The origin must serve
HTTP Range requests: one that answers a range with the whole file fails the
fetch.

- Two requests for the same segment at once cause one fetch from the
  origin. The fetch finishes even if the request that started it goes away.
- At most `--pull-workers` segments (default 4) are fetched from origins at
  once, for peers and for the root's own selection together. The source HTTP client keeps connections alive, so range GETs reuse
  them instead of each opening a connection (kindlingai/gr8#147).
- Origin fetches speak HTTP/1.1, so each range in flight has a TCP
  connection of its own: at most `--pull-workers` to a host. Over HTTP/2
  every range to a host (the Hugging Face CDN) shares one connection.
  `--origin-http2` turns HTTP/2 back on (kindlingai/model-loader#49).
- Segments that land ahead of their file's in-order hash wait in memory, at
  most 256 MiB in all however many `--pull-workers` there are. One that
  finds no room is not hashed as it streams, and the whole-file check
  reads it back from the store.
- A segment fetch holds its slot only while it reads from the origin and
  writes to the store. Each segment is hashed as it streams in, through a
  write-only descriptor (on NFS, one open for reading makes the client
  read pages back). The sync, page-cache drop and state save run after the
  slot is free, at most `--pull-workers` at once, so a store slower than
  the origin still holds the origin back. A pull's state is saved at most
  once a second while it runs. Once a minute a root logs how many
  transfers it made, the rate, and how long each stage (slot wait, origin
  read, store write, hash, sync, save) took per transfer.
- A root that holds a file (a NAS with the full release) serves it with no
  WAN traffic. A root takes a segment it does not hold from a LAN node that
  holds it before it goes to the origin.

Each held segment records how it was verified (its trust mode):

- `manifest`: its sha256 matched the manifest. Always so when the manifest
  has segment hashes for the file.
- `origin`: a root fetched it from the origin over TLS, for a file with no
  segment hashes, and recorded its sha256. A peer that copies it from the
  root checks it against that sha256 (`X-Segment-SHA256`) and keeps the
  root's trust mode, but for `manifest`: that is only the root's word, so
  the peer holds it as `origin` until it checks the whole file itself.
- `p2p`: a root fetched and verified the segment over peer-to-peer against the
  pinned info-hash and file Merkle root, and recorded its sha256. A peer that
  copies it from the root checks it against that sha256 (`X-Segment-SHA256`)
  and keeps the `p2p` trust mode until it checks the whole file itself.
- `requester`: as `origin`, and a consumer's XXH64 (seed 0) for every
  range inside it matched. gr8 has one for every expert half in its index
  slices. Give it as `xxh64` on a selection range; a peer passes it on to
  the root in `X-Range-XXH64`, and the root checks it before it serves the
  range. A range that does not match is dropped and fetched once more, from
  the origin only (the first copy may have come from a LAN node with a bad
  copy); failing again, the request fails.

Once every segment of a file is held it is checked against the origin's
sha256. If it fails, every segment not verified against the manifest is
dropped and fetched again. If segments the manifest verified are left,
the manifest disagrees with itself: nothing of the file is served, and the
model is in error until the manifest changes. If it matches, every segment becomes
`manifest`: the bytes are the origin's, and a consumer checksum that does
not match them is not applied. A node that copies part of the file checks
consumer checksums all the same, as it has not checked the whole file. A
file with no origin digest and no segment hashes is complete once every
segment is held, as nothing more is known to check it against.

A consumer checksum given after its range was fetched is checked against
the held bytes on the next pass, once; one that fails drops what it covers.

### Relay

A node can copy a segment only from a node it reaches. When the box that
holds a model (S, a store with room for several releases) reaches the
serving boxes only over the slow LAN, but another box (R) links it to
their fast fabric, R can relay: `--relay=s.lan:7762` names the nodes R
relays for (kindlingai/model-loader#48).

- A blob request for a range R does not hold goes to each node it relays
  for that holds some of the file, in turn, with `X-No-Pull` and
  `X-Relayed`. R streams the first answer to the asker as it arrives,
  through a buffer of 256 KiB, and stores none of it: R's disk is not
  used, and R needs no manifest of the model.
- R passes on the holder's `X-Segment-SHA256` and `X-Segment-Trust`. The
  asker checks the bytes as it would a direct copy, so the relay adds no
  trust.
- R's `/segments` lists, apart from what it holds, what each node it relays
  for holds (`relayed`, with that node's ID). R asks each at most once per
  5 s.
- A relayed transfer holds one of R's `--max-concurrent-transfers` slots,
  at the asker's priority, as well as the asker's own slot.
- A request with `X-Relayed` is answered only from what the node holds,
  and its `/segments` has no `relayed`: relays do not chain or loop.

Source selection ranks a relay of a segment after the holders the asker
reaches at a preferred address (`--mentat-prefer-tags`) and before the
other holders: those mentat discovery reaches at an address with no
preferred tag, and those the relay names as relayed (a box in `--peers`,
say, whose link discovery does not know). A relay that fails drops out
for the rest of the file, as a failed peer does.

### Requests

The selection file is static. A local consumer says what it needs at run
time with a named request (`PUT /requests/{name}`, see `docs/protocol.md`):
gr8 works out a rank's pieces with `g6load fetch-plan`, puts them as a
request at boot, puts a new one when the rank or the TP width changes, and
waits until it is ready. Requests and the selection file both apply on one
node: every reconcile adds the pieces of every request to the selection's.

- A replaced request fetches only what the node does not hold yet. A
  change from TP=4 to TP=3 keeps the pieces both widths need.
- A request pins its pieces: while it exists they are wanted, and eviction
  removes only pieces nothing wants.
- Requests are saved under the store, so they hold across restarts.
- A request whose ranges do not fit the manifest is `invalid`; it does not
  stop the node fetching the rest of the model. (The same holds for a bad
  partial entry in the selection file.)
- Putting or releasing a request starts a reconcile at once, not at the
  next tick.
- A file that fails (a consumer checksum that does not match, say) does not
  stop the other files of the model; the model reports the error.
- A request's checksums apply even when the selection file wants the whole
  model.

## Store

The materialized file tree is the canonical store; there is no separate
permanent chunk-blob layer sitting alongside it. For each `(model, revision)`
a manifest records every file's size, whole-file sha256, and (optionally)
per-64MiB-segment sha256 so a partially downloaded file can be verified and
safely re-served in segments before it's complete.

Transfer and resume happen at HTTP Range granularity against the real file.
This is simpler than a content-addressed blob store and avoids doubling disk
usage, while still giving resumability, integrity checking, and the ability
to serve a file to a peer before it's 100% downloaded.

On-disk layout:

```
<store>/manifests/<model>/<revision>.json
<store>/models/<model>/<revision>/<relative-path>
<store>/state/<model>/<revision>.json   # per-file progress: what is held
<store>/hashes/<model>/<revision>.d/    # sha256 of small segments, per file
<store>/requests/<name>.json            # saved local requests
```

### Store contract for consumers

A consumer such as gr8 reads weights in place from the store, with no
model-loader code and no network: only the files below. What this section
names is stable; any other file or field is model-loader's own and may
change.

Paths:

- `<model>` is the catalog entry's `name`, and `<revision>` its `revision`
  as the catalog writes it: a branch, tag or commit. It may contain a
  slash (`refs/pr/1`).
- `<store>/models/<model>/<revision>/<path>` is the file at manifest path
  `<path>`.
- `<store>/manifests/<model>/<revision>.json` is the manifest (as `GET
  /manifest`, see `docs/protocol.md`). Its `files` list every file of the
  revision, held or not, with `path`, `size` and `segment_size`.
- `<store>/state/<model>/<revision>.json` says what is held. Its `files`
  have, per file `path`: `complete`, `held` and `whole_failed`. `held`
  lists the held segments as half-open index ranges, sorted:
  `[[0, 4], [9, 10]]` holds segments 0-3 and 9. A manifest file the
  state does not list is not held. A file of 64 MiB segments also has
  `segments_done`, one bool per segment, as before this field existed;
  it says the same as `held`. A file of smaller segments does not have
  it: read `held`.

Manifest and state are replaced by a rename once written, so a reader
never sees half of one.

Revision to commit: the manifest's `commit` is the commit the origin
resolved the revision to when the manifest was made, and every file is of
that commit (a root fetches by the commit, not by the branch). A consumer
reads it from the manifest. It is resolved once: a branch that moves later
does not change the store's copy; pin a new revision in the catalog to
follow it. Peers copy the root's manifest, `commit` included. Two roots
that each make the manifest of a branch may resolve it to different
commits, so pin commits in the catalog of a fleet with several roots.
`commit` is empty for an origin with no commits (plain HTTP), and in a
manifest an older model-loader made.

Complete:

- A file is complete when its state has `complete: true` and not
  `whole_failed`: it is held whole and matched its whole-file sha256 (or
  every segment hash, with no sha256 to check).
- A revision is complete when every file of its manifest is: `/status`
  then reports it `ready`.
- A range `[offset, offset+length)` of a file is verified on disk when the
  file is complete, or when it is not `whole_failed`, every segment from
  `offset / segment_size` to `(offset+length-1) / segment_size` is in
  `held`, and not every segment of the file is (a file with every segment
  held is not used until its whole-file check passes). A
  partial request (or `partial` entry) is ready when every one of its
  ranges and whole files is; `GET /requests/{name}` reports the same, and
  also checks the request's `xxh64`s, which a consumer reading offline
  checks itself.

Bytes a segment the state marks held covers are on disk: a segment is
marked held only once written and verified, and an evicted one is marked
not held before its bytes are freed. If saving the state fails, the old
state file is removed, as it may mark held a segment since found bad;
until a save succeeds the revision reads as holding nothing. Eviction removes only pieces nothing
on the node wants, so a consumer keeps what it reads pinned with a request
or a selection entry while model-loader runs.

Sparse files: a file held only in part is a sparse file at its full size,
every held segment at its original offset, so a reader uses the absolute
offsets from the file's own index (a safetensors header, gr8's index
slices). Bytes outside held segments read as zeros.

Permissions: model-loader is the only writer. Under `models/`,
`manifests/` and `state/` it creates every file 0644 and every directory
0755 (it sets its umask to 022), owned by the user it runs as, so a
consumer reads them as any user, from a read-only mount. The local API
socket, `model-loader.sock`, is 0660 in model-loader's group (see
"Deployment targets").

### Content dedup

Two catalog entries often publish the same weights: a re-release that adds
an adapter, a steering vector or a config to a base model. Hugging Face's
cache shares blobs only within one repo, and by default model-loader keeps
each revision as its own tree, so it downloads and stores such a file once
per revision. `--dedup=copy` makes a node copy it instead, from the store.

Before a root downloads a file from the origin, and before a plain peer
fetches a file it wants whole over the LAN, the node looks through its
store's manifests for a file with the same size and whole-file sha256
(the origin's, known before a byte is fetched) whose state marks it
complete. If there is one, it copies that file into place, and the file is
complete. A file with no sha256 from its origin is fetched as before; so is
one whose twin is no longer held whole, or whose segment hashes disagree
with the twin's at the same segment size.

- The copy is `copy_file_range` on Linux, a segment at a time: on a
  filesystem that can clone blocks (btrfs, XFS, ZFS with block cloning) the
  two files share their blocks copy-on-write, and on NFS 4.2 the server
  makes the copy. Elsewhere the bytes are copied on the node, which saves
  the transfer but not the space.
- It is a file of its own, never a hard link: eviction punches holes in a
  file and a repair writes into it in place, and through a hard link both
  would change the other revision too. For the same reason removing either
  revision leaves the other whole.
- The copy is not hashed again. The twin was checked against the same
  sha256 when it landed, and is marked in use while it is copied so
  eviction cannot free it meanwhile. If a re-verify finds part of it bad
  during the copy, the copy is not used, even once that part is fetched
  again. The segment hashes a file needs are
  carried over from the twin's manifest, state or side file where it has
  them at the same segment size; otherwise the copy is hashed once.
  `--verify-on-start` checks a copy as it checks any other file.
- A root does not copy for a model whose manifest it holds already, nor a
  peer for a file it wants only part of, nor either for a file it holds
  part of already: those fetch as before.
- `/status` reports per model the bytes copied this way since the process
  started (`bytes_reused`).
- The disk budget counts each file's blocks, so a cloned file is charged
  in full to both revisions, though the filesystem holds its blocks once.

The default, `--dedup=off`, fetches every file.

### Bandwidth caps

Two optional, node-wide caps, in bytes per second, each off by default
(empty or `0`):

- `--origin-rate` caps what the node reads from origins (Hugging Face, an
  HTTP source): a root's pull-through and its own selection, together.
- `--peer-rate` caps what the node reads from other nodes when it copies
  from them, a root's reads from LAN holders included. It does not cap what
  a node serves, or what a relaying node passes on (`--relay`).

The value is a byte count with an optional `K`, `M` or `G` suffix, powers
of 1024: `--origin-rate=50M` is 50 MiB/s. A cap is shared by every transfer
on the node, not given to each: it is a token bucket that holds at most one
copy buffer (1 MiB) of unused allowance, so an idle node can start with a
1 MiB burst and no more. A transfer reads, then waits until what it read is
paid for; transfers overdraw the bucket in turn, so they wait for the bytes
ahead of theirs and share the rate about equally. The wait is on the read
path, before the data is hashed or written, so the hash and the in-order
whole-file hash see the same bytes in the same order; and because the
transfer stops reading, TCP slows the sender instead of the node buffering.
A transfer waiting for the pace ends when its context does: a peer's
pull-through, once started, runs on after that peer goes away, as before.

- Wait counts as read time in the once-a-minute pull-through log line, and
  the line says `origin cap N MiB/s` while `--origin-rate` is set. At start
  the node logs both caps.
- A segment fetch has a 10-minute pull timeout from when it acquires a slot.
  A cap so low that a 64 MiB segment cannot arrive in that time, shared by
  every transfer in flight (`--pull-workers` of them), fails them: keep
  `--origin-rate` above about `--pull-workers` x 64 MiB / 600 s, 1.7 MiB/s
  for 16 workers.
- The caps are on bytes as the node reads them; a transfer may have one
  read (up to 1 MiB) in hand ahead of the pace.

### Disk budget and eviction

GLM-5.3 and GLM-5.3-Flash together are close to the SSD size of a box.
Spread over the boxes, with each deleting what it does not need, both fit.
`--disk-budget` (bytes such as `3T`, or a share of the store's filesystem
such as `85%`) sets the most the store may hold. Without one nothing is
evicted or removed.

The store's use is the disk space its model files take: the blocks the
filesystem allocated to them. So it counts what is really on disk, bytes a
failed transfer wrote included, and holds across restarts.

Before a fetch, the node reserves room for every segment it still has to
fetch, counted in the filesystem blocks it touches. Fetches of the same
segment share one reservation, and one that joins a fetch already let in
is not checked again.
If the store's use plus every reservation would go over the budget, it
frees space until it fits: first bytes no held segment covers, in files
nothing is writing or serving (what a failed transfer left; a segment
counts as not held only if the saved state agrees), then held segments,
least recently used first (a segment is used when it is fetched or served
to a peer; a file of small segments counts use per 64 MiB chunk). Freed space is measured again, not assumed. If the fetch cannot
fit after freeing everything it may, the model is in error with the
reason, and is tried again at the next tick. A root pulling through for a
peer makes room the same way, and the segments the pull needs (its range
and what its checksums span) cannot be evicted to make it. At every tick
the node also frees down to the budget (it may have been lowered) and
counts what it could evict, for `/status`.

`--min-free` (bytes such as `50G`, or a share of the store's filesystem
such as `5%`) keeps that much of the filesystem free, whatever else
writes to it. It is off by default, and works with or without
`--disk-budget`. A fetch is let in only when the filesystem's available
bytes, less every reservation's bytes still to write, stay at or above the
floor; otherwise it frees space the same way as for the budget, and fails
with a `min free` error if it cannot. Available bytes are read after the
reservations, so a segment landing meanwhile is counted twice, not missed,
and reservations are made one at a time, so fetches in flight cannot each
pass on the same free space. Only held segments the rules below allow are
freed: the floor never overrides a pin, a segment in use, or the last copy
in the fleet. If other processes fill the disk below the floor, every tick
frees what it may toward it. `/status` reports `min_free_bytes` and
`evicted_bytes`, the held bytes evicted since the process started.

A segment may be evicted only when all of these hold:

- Nothing on this node wants it: no request and no selection entry names
  it. Those pieces are pinned. The pins are read again just before
  eviction acts, and a request change waits for that, so a request
  acknowledged before eviction is never overtaken by it. If the wants
  cannot be worked out, nothing is evicted.
- Nothing is serving it to a peer, nor writing its file, at that moment.
- The fleet keeps a copy. A node that can fetch the model from its origin
  (a root) may always evict, since the origin has it. A peer may evict only
  a segment that a root whose catalog names the revision holds (`cataloged`
  in `/segments`), or that a node with a lower ID holds.
  So of the peers holding a segment no root holds, the one with the lowest
  ID never evicts it, and two peers evicting at once cannot both drop the
  last copy. Each peer's `/segments` says what it holds; a peer that does
  not answer is taken to hold nothing.

An evicted segment's blocks go back to the filesystem (a hole punched in
the file, on Linux and macOS; elsewhere the space stays charged); a file
with nothing left held is removed. Eviction forgets only the consumer
checksums over the evicted segment, so a request for another range of the
file stays ready.

A revision the catalog no longer names, and that no saved request or
selection entry on this node names, is retired. At every tick, with a
budget, its segments are evicted by the same fleet rule, except that no
node can fetch it again, roots included: a node drops a retired segment
only if a node with a lower ID holds it. Once nothing of it is held its
files, state and manifest are removed (only its own files: a revision
named `refs/pr/1` lives under the directory of one named `refs`). So the
lowest-ID holder keeps one copy of a retired revision, until removed by
hand: another node's catalog may still name it, and as discovery can miss
nodes no node can tell that every catalog in the fleet dropped it. Without
a budget nothing is evicted or removed.

## Network protocol

### Explicit removal

`[[remove]]` entries ask a node to delete one revision from its store:

```toml
[[remove]]
id = "k3m9x2a7b1cz" # 12 lowercase letters or digits; /status echoes it
model = "glm-5.3"
revision = "0123456789abcdef0123456789abcdef01234567" # 40-digit commit hash
```

The node deletes the revision's files, side hashes, state, and manifest by
exact `model@revision`, including orphans no catalog entry names. It never
follows symlinks, and it refuses a model directory that is one. It waits
(`blocked` in `/status.removals`) while the selection or a saved request still
names the revision, a fetch or reconcile pass runs for it, or a reader holds
it, and it fences out new fetches while it deletes. An entry for a revision
that is already absent reports `removed`. Entries stay in force until the
selection drops them; a revision the selection names again later is fetched
again. A malformed entry fails the whole selection file, so the last good
selection stays in force.

Every node, root or peer, runs the same small HTTP server (see
[protocol.md](protocol.md)):

- `GET /status`: this node's per-model state and progress. Replaces a
  shared-filesystem status file (home-ops's `catalog-status.json`) with
  something that works without NFS, so compose and systemd deployments get
  the same "wait until ready" contract k8s consumers already use.
- `GET /manifest/{model}/{revision}`: the manifest, once this node has it.
- `GET /blob/{model}/{revision}/{path}`: Range-aware file serving, limited
  to byte ranges the node has already verified.

## Peer-to-peer WAN distribution

Catalog entries may set `magnet` (`magnet:?xt=urn:btmh:1220...&xt=urn:btih:...`)
alone or alongside a Hugging Face `repo`. `source.type` is optional; when
`repo`, `magnet`, or `url` is set, `type` is ignored.

- **Fetcher order**: LAN peers holding the segment, then peer-to-peer (when
  `magnet` is set and enabled), then Hugging Face Hub (when `repo` is set).
- **Index**: when `magnet` is set and peer-to-peer is enabled, the root builds
  the manifest from peer-to-peer metadata (sidecar `.p2p` file beside
  `catalog.toml` or fetched from peers) without calling the Hugging Face tree
  API. Hybrid `.pad/` alignment entries are omitted, and each file's SHA-256
  Merkle root is recorded as `pieces_root` and verified before the file is
  marked complete.
- **Defaults and opt-out**: peer-to-peer downloads are enabled by default.
  `--no-p2p` disables peer-to-peer completely: dual-source entries fall back to
  Hugging Face `repo`, and peer-to-peer-only entries report an error without
  blocking other models.
- **Seeding**: `--p2p-seed` defaults off. When off, the peer-to-peer session
  stops once wanted files are verified. When on, the node rechecks verified
  holdings against the store (including bytes fetched from Hugging Face or LAN)
  and seeds them back to the public peer-to-peer network.
- **Rate limits and port mapping**: `--p2p-rate` and `--p2p-seed-rate` default
  to unlimited. `--p2p-port-map` enables NAT-PMP port forwarding for home
  networks (off by default, off in Kubernetes and Compose).

## Source selection

Before it fetches a model's files, a node asks every known peer which
segments it holds (`GET /segments/{model}/{revision}`), at most 8 at once
across all models. For each segment it
needs, it then tries, in order:

1. the plain peers that hold the segment (and plain peers too old for
   `/segments` whose `/status` reports the revision ready);
2. the roots that hold it;
3. peers that did not answer the question (an older root, or a timeout);
4. the other peers, in case they gained the segment since they were asked;
5. (root mode only) the file's WAN source.

A relay (see "Relay") of a segment goes after the holders this node
reaches at a preferred address, and before the holders it reaches only at
one with no preferred tag or that the relay relays for.

Within the first two groups each segment starts at a different node, so the
segments of one file come from several nodes at once. Every segment
transfer holds one of the node's `--max-concurrent-transfers` slots, so the
limit applies to segments across all files and models. A source that fails
outright (a peer that went away mid-copy, a bad hash) is dropped for the
rest of the file and the segment moves on to its next source; a source that
does not hold a range answers 416 and is skipped for that segment only.

This makes every node that holds a segment an additional source for
everyone else. Root bandwidth stays flat as the fleet grows, and a model
spread across the peers with no single copy of any file can still be built
on a new node without the root.

## Discovery

Pluggable per deployment target, because each one already has a natural
answer:

- **static**: a fixed list of peer addresses (env var or config). Works
  everywhere, zero dependencies. Default for docker compose.
- **k8s**: a headless Service's DNS answers list every pod. Default for
  Kubernetes.
- **mentat**: on kindling-spark-os, read the local `mentatd`'s peer table
  (`GET /status` on its HTTP side port, `--mentat-url`, default
  `http://127.0.0.1:6380`) instead of reinventing discovery; that daemon
  already solves LAN peer discovery there. Every box mentatd holds alive is
  a peer, at its port on the first of its addresses that takes a
  connection there: its `link_ip` (the address mentatd's working link to
  it uses), its `node_ip`, then its `addrs`. The choice is kept for 30 s,
  or until that list changes. `link_ip` is the LAN address. To copy over
  ConnectX, `--mentat-prefer-tags` (such as `connectx`, the spark-os
  default, and what `deploy/k8s/components/mentat` passes) puts first each
  of the box's `addrs` that meets two tests. The box's `addr_tags` gives
  the address one of those tags. A probe from this box holds `"ok": true`
  and `"direct": true` for it. Mentat sets `direct` only when the ARP
  neighbour on the probing interface is that address's own MAC, so a
  forward (`"direct": false`) or a probe with no `direct` bit does not
  count. A ConnectX address may be on a direct cable to another box only,
  so the tag alone is not enough. Several such addresses keep their
  `addrs` order. The dial does not bind a source address. That is enough
  when each fabric address is in its own subnet, as spark boxes number
  ConnectX; two fabric ports in one subnet are the routing table's choice,
  not this list's. A row from an older mentatd lacks `addr_tags` or
  `probes`, so the order stays as without the flag.
  Each box publishes a record through its own mentatd every 5 s
  (`PUT /records/model-loader`, kindlingai/mentat#4): its port, its roles,
  and its holdings, the revisions it holds `ready` or `partial`, sorted, so
  an unchanged record costs mentatd nothing. Other boxes read it on that
  box's row of their own mentatd's `/status`, and gr8 can too. A box with
  no record, such as one whose mentatd predates records, is taken to be at
  `--mentat-port`. A record mentatd has no room for (`413`) goes again with
  half its holdings, marked `truncated`, until it fits. The record is
  deleted on shutdown. `/segments` still says which segments a box holds;
  the holdings are a summary. `--peers` adds boxes that run
  no mentatd, such as a NAS root. Callers that overlap share one `/status`
  fetch, and its answer serves for a second after it arrives, so a box
  mentatd finds dead drops out within a second plus a fetch's time (at
  most 5 s).

## RAM minimization

- Rust async HTTP server (`hyper` on `tokio`) with a small in-memory state
  map keeps idle RSS in the low single-digit megabytes, with no runtime GC
  overhead or process-recycling tricks.
- Serving a `/blob` range streams the file in 1 MiB userspace reads
  (`FileExt::read_at` in `src/server/blob.rs`), keeping per-request heap
  bounded rather than buffering entire files or segments in memory.
- Downloads apply periodic `fsync` + `posix_fadvise(..., POSIX_FADV_DONTNEED)`
  on the destination file, so a multi-hundred-GB transfer does not balloon
  page-cache resident size. This matters even though page cache is
  reclaimable, because on unified-memory boxes (DGX Spark) it still competes
  with GPU-visible RAM.
- At most 2 concurrent transfers per node by default
  (`--max-concurrent-transfers=2`), preventing WAN and peer fan-out spikes
  from exhausting RAM.

## V1 scope

- Sources: plain HTTP(S) and Hugging Face Hub resolve. A root reads
  `HF_TOKEN` from its environment (falling back to `$HF_HOME/token`, then
  `~/.cache/huggingface/token`) for gated or private Hub repos, and honors
  `HF_ENDPOINT` for custom Hub endpoints. S3/OCI later.
- Discovery: static list, k8s DNS, and mentat. LAN broadcast is a
  fast-follow.
- Optional same-file dedup via `--dedup=copy`.

## Deployment targets

One repo, one binary, three deploy trees under `deploy/`:

- `deploy/k8s/`: Kustomize: a root Deployment and a peer DaemonSet, a
  headless Service for discovery, a ConfigMap for the catalog.
  `examples/gr8` adds gr8 on one node, with a NAS outside the cluster as
  the root. `components/mentat` switches the peers to mentat discovery on
  the host network, for nodes that run mentatd, and passes
  `--mentat-prefer-tags=connectx`; `examples/gr8-mentat` is gr8 with it.
- `deploy/compose/`: a `docker-compose.yml` with role and peer list set by
  environment variables, `gr8.yml` to add gr8 on the same box, and env
  files for a NAS root and for a Spark peer.
- `deploy/spark-os/`: a systemd unit and `/etc/spark/model-loader.env`
  template, following kindling-spark-os's existing convention (binary at
  `/usr/local/bin/model-loader`, unit conditional on its env file
  existing), with mentat discovery, and `gr8.override.yml` for gr8's own
  compose file.

Each target gives gr8 the same two things:

- The store, mounted read-only in gr8's container. Only model-loader
  writes it. Its files are 0644 and its directories 0755.
- The local request API: the unix socket `model-loader.sock` in the store,
  so the same read-only mount carries it (a read-only mount does not stop
  a process opening a socket). The socket is mode 0660, and model-loader
  runs in group 1000, gr8's, so gr8 can open it and other users cannot.
  The deploys keep it off TCP, where it needs `MODEL_LOADER_LOCAL_TOKEN`
  (docs/protocol.md, "Local request API").

gr8 starts once `model-loader check unix:PATH` passes, that is once the
socket answers a request. A TCP check of `--listen` would not show that: the
local API opens after it, and a socket left by a dead process is still a
file. Compose waits on a health check, k8s on an init container, and
spark-os's compose override on a one-shot container, as compose cannot wait
on a systemd unit.

## Relationship to home-ops

home-ops's existing `k8s/models/{catalog.yaml,sync.py,mirror.py}` is not
touched by this project. Its store layout is intentionally not replicated
here (see the architecture discussion that preceded this design); adopting
model-loader there later means a one-time re-materialization into the new
layout, which is pure cache and carries no data-loss risk, not a format
migration.
