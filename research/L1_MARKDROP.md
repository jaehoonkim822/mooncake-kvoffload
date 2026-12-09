# L1 mark-and-drop with offload-progress accounting (experimental)

Base: research diagnostic revision `e2d03d78` (Mooncake 0.3.14 `e1ea5d31` plus the
offload-admission key filter and read-triggered cancel). Experiment-only, not a
production policy. All changes are opt-in through environment variables.

## Observed behavior this addresses (0.3.14 and main 30ebcede)

With `offload_on_evict`, eviction pins an object's memory replica and queues an
offload, so the object releases 0 bytes in that round. `Evictor::Pass::Met`
counts only objects that released bytes (`Report::Add`), so once memory passes
the high watermark one round walks the whole index and queues an offload for
every lease-expired object. In practice objects reach SSD roughly one lease
(10 s) after `PutEnd` (write-through), and a later delete cannot avoid the
write. Measured on a 96-session agentic replay: SSD folder bytes equal
completed offloads x object size, and a delete-on-supersession lever reduced
SSD bytes by only 3%.

## Changes (enabled with `MOONCAKE_EXPERIMENTAL_COUNT_OFFLOAD_PROGRESS=1`)

1. `src/eviction/evictor.cpp`: queued offloads count toward a round's object
   and byte goals, so a round queues only its share.
2. `src/master_service.cpp`: bytes pinned by in-flight offloads are tracked
   (added per round from `Report::offload_bytes`, released wherever an offload
   task is cleared) and subtracted from the memory ratio that starts a round.
   Above the midpoint between the watermark and full, the raw ratio is used so
   allocation never waits on in-flight offloads.
3. `src/eviction/offloading_reclaimer.cpp` (always on when the key file is
   set): the mark file (`MOONCAKE_EXPERIMENTAL_SKIP_OFFLOAD_KEYS_FILE`) is
   append-only during a run; only appended complete lines are read.

Combined with the existing key filter, an object marked by the client (for
example a superseded state checkpoint) stays readable in DRAM until normal
eviction; if it is read first the mark is cancelled, otherwise eviction drops
it instead of offloading it, so no SSD write and no SSD-side delete occur.

## Status

Functional test (1 GB segment, 200 x 10 MB): marked keys dropped 20/20,
read-before-evict cancelled 10/10, put failures 0 with the safety threshold
(8 without it). Byte-reduction magnitude and hit cost are being measured in the
parent research repository (`results/e7/mooncake/mc_markdrop_20261209/`).
