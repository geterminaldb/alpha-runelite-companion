# Alpha Companion — 0.2.0-rc1

Installing Alpha Companion enables local collection by default. While enabled, it saves GE offers, currency balance updates and account/session observations on this device, including while Alpha Desktop is closed. Disable the plugin in RuneLite to stop new collection. Dataset pairing is optional and enables acknowledgement processing. Plugin Hub review is pending.

## Purpose
Inventory changes query only coins and platinum tokens. Sync Inventory in the Alpha Companion toolbar panel saves full backpack holdings with their observation time. Optional hourly inventory sync is off by default; restarting or changing sessions restarts its waiting period. GE observations and price monitoring do not request full inventory. Scoped records require a compatible Desktop reader; leave dataset pairing blank until a compatible Desktop reader is configured. Save locally with Alpha closed. Alpha imports, verifies provenance, interprets and analyses; the plugin does not trade, calculate fills or grant capital authority. A complete zero differs from unavailable inventory. Pre-login records keep unknown account identity. Offline progress is not assigned invented execution times.

## Storage and pairing
Scoped observations use spool-scoped-v1 and matching receipts use alpha-acks-scoped-v1 under the private plugin directory. The minimum compatible Desktop reader must validate GE, CURRENCY and HOLDINGS snapshots and explicitly read these two paths with their new installation identity. Existing readers may continue to read spool-v2 and alpha-acks-v2 separately. This plugin leaves those directories untouched. Without a compatible reader, local observations remain pending up to the storage limit; no Desktop import or recommendation is implied. An immutable installation.json is the installation authority; RuneLite configuration mirrors its ID but is not permission to replace it. Never delete it or reuse an old stream. Each start creates a new UUID stream exclusively. Existing old queue/alpha-acks directories are not migrated or deleted by this release.

Each observation has a unique numbered immutable JSONL file. Its canonical commit marker is staged, forced, read back and atomically moved to an absent target; only complete matching data plus marker is import-visible. Failed data and stages are preserved. Filepath supplies storage access; an ordinary zero-byte coordination.lock is protected by a short-lived FileChannel lock. Its retained filename is not a retained process owner. Cooperating clients serialize quota and publication operations and never select an existing stream for writing.

Pair Alpha's exact dataset UUID in plugin settings. Blank means capture without ACK retirement. Alpha binds installation/dataset and publishes ACK only after raw evidence and provenance are durably accepted. ACK is not financial, analytical or game-action authority. Wire producer alpha-companion/0.1-isolated remains unchanged; release version and storage layout are separately versioned. Existing record IDs and bytes are never relabelled.

## Bounds and truthful status
In-memory admission: 4,096 records / 16 MiB reserved; maximum encoded record 1 MiB. Shared conservative disk admission: 1 GiB, including retained data and a 32 KiB future-metadata reservation per data record; it may stop earlier than physical disk exhaustion. quota.json is derived and atomically replaceable; evidence is not. A new session validates history and recounts usage. An active writer refuses missing or invalid quota. Orphan stages are retained and counted. Startup inventory is bounded to 100,000 entries; reaching the bound refuses rather than silently omitting history.

Acknowledged payloads require matching proofs plus seven days of wall and monotonic grace; restart resets grace conservatively. Retirement retains commit, ACK and retirement certificates. Metadata accumulates and is not automatically discarded. These bounds are not a lifetime scaling guarantee.

Durable count refers to this writer. Shared byte counters describe the last shared inventory plus this writer's changes; other writers may have progressed. They are not a simultaneous complete global snapshot. Pending memory, local durable storage and Alpha ACK remain distinct. Publication errors, queue omissions and unavailable analysis are explicit.

## Threat model and limitations
Ordinary local cooperating RuneLite and Alpha processes; interrupted writes, unexpected process exit, corruption detectable by canonical/hash checks and ordinary access/storage errors. No JNA, JNI, native helper, reflection, Unsafe, subprocess or Filepath.Unchecked in shipping plugin sources. No direct java.io filesystem operations; IOException is only an exception type. The FileChannel is obtained through supported Filepath.

Native hard-link/delete-pending detection is deliberately unavailable. Do not claim resistance to privileged tampering, arbitrary ancestor alias substitution or a filesystem that violates the assumed atomic move/locking semantics. Windows local filesystem fixtures are qualified separately; other operating systems and power-loss/directory durability are not certified. No non-atomic publication fallback. RuneLite itself may use native libraries; none is added or bundled by this plugin.

Client shutdown/disable cooperatively drains the ordered worker. No forced takeover or process termination. Preserve failed data for review. Restart can start a fresh stream only if existing committed history is valid.

## Privacy and attribution
No network upload, credentials, authentication files, telemetry or subscription. Local account hashes and gameplay observations remain private; never publish spools, ACKs, profiles, Alpha history or test credentials. Public package contains only the release source, build metadata, licence and documentation.

Hooks derive from y5c GE Bridge revision d06edb51e2a1308f1b84b8248b4ffd01bde5ab32. The original BSD-2-Clause notice, conditions and disclaimer remain unchanged in LICENSE and the JAR. No third-party JAR is shaded. DEPENDENCIES.json identifies the five compile-only API artifacts and their licences/hashes.

## Build and operational gates
Java release 11; RuneLite 1.13.8; pinned local Temurin 11.0.32.1+1 and Gradle 8.10. Standard Hub build recipe remains selected; Hub controls its own build/review and may resolve RuneLite platform dependencies. Local reproducibility is reported in the separate qualification evidence, not assumed from compilation.

This source does not install a production Alpha importer, retire an old recorder or migrate history. Normal-client availability, publication and production cutover require separate explicit approval. Never inject this JAR into a Hub-managed normal installation. Developer-client acceptance is separate from normal-client acceptance.
