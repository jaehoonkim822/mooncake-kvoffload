# L1 offload admission diagnostic

This fork revision preserves the Mooncake source change used by the 2026-12-09
L1 lifecycle diagnostic. It is an experiment-only hook, not a supported policy
or production configuration.

## Source and behavior

- Upstream base: `e1ea5d31bb5e46ff2df9f90e7c2fbaf52fcdee8c` (Mooncake 0.3.14).
- Changed source: `mooncake-store/src/eviction/offloading_reclaimer.cpp`.
- Environment input: `MOONCAKE_EXPERIMENTAL_SKIP_OFFLOAD_KEYS_FILE` points to a
  newline-delimited list of raw Mooncake object keys.
- The reclaimer skips local-disk offload admission for listed keys, then
  continues its normal memory-reclaimer path. The q14 lifecycle variant refreshes
  the key set as the file changes and supports cancellation by removing a key.
- A skipped object may lose its last CPU replica. This hook therefore does not
  promise DRAM retention or preserve a later cache hit.

## Experiment provenance

- q6 exact-key admission diagnostic: run manifest and binary SHA-256 are in
  `results/e7/mooncake/l1_q6_offload_admission_20261209/run.json` in the parent
  research repository. The binary reported Mooncake 0.3.14 and was built from
  the same upstream base with the static exact-key patch.
- q14 lifecycle/cancel diagnostic: source patch and run evidence are in
  `results/e7/mooncake/l1_cancel_on_read_stream036_20261209/` in the parent
  repository. The binary reported the same upstream base with the dynamic
  lifecycle variant. The archived patch includes the required public
  declaration in `mooncake-store/include/eviction/offloading_reclaimer.h`.
- Both experiments ran on host `dsksi320` (155). Their detailed settings and
  limitations are recorded in the run manifests and analysis files.

The original 155 build command and full compiler/dependency lockfile were not
captured in the experiment manifests. The pinned source is now recoverable, but
bit-for-bit build reproduction still requires recording those build inputs in a
future run manifest.
