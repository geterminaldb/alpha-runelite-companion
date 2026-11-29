package alpha.companion;

import com.google.gson.Gson;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

import java.util.*;
import java.util.concurrent.*;
import net.runelite.client.util.Filepath;

/** Ordered single-worker persistence; Filepath is supplied by the plugin, never a production path. */
public final class QueueStore implements AutoCloseable {
  public interface Fault {
    void at(String point) throws IOException;
  }

  private final Filepath spool;
  private final Filepath root;
  private final Gson gson;
  private final Fault fault;
  private boolean closed = false;
  public final String installation, stream;
  private long next = 1, pendingBytes = 0;
  private String previous = null;
  private final long pendingLimit;
  private final int recordLimit;
  private boolean failed = false;
  private long acknowledgedBytes = 0, metadataBytes = 0, unpublishedBytes = 0;
  private final Map<String, Long> ackMonotonic = new HashMap<>(), ackWall = new HashMap<>();
  private final Set<String> accountedAck = new HashSet<>();
  private final Set<String> acceptedRecords = new HashSet<>();
  private java.util.stream.Stream<Filepath> ackWalk;
  private Iterator<Filepath> ackDirectories;
  private Filepath ackDirectory;
  private long ackSequence = 1;

  public QueueStore(Filepath root, String installation, Gson gson, long pendingLimit, Fault fault)
      throws IOException {
    this(root, installation, gson, pendingLimit, 1048576, fault);
  }

  public QueueStore(
      Filepath root,
      String installation,
      Gson gson,
      long pendingLimit,
      int recordLimit,
      Fault fault)
      throws IOException {
    this(root, installation, gson, pendingLimit, recordLimit, fault, UUID.randomUUID().toString());
  }

  QueueStore(
      Filepath base,
      String installation,
      Gson gson,
      long pendingLimit,
      int recordLimit,
      Fault fault,
      String freshStream)
      throws IOException {
    this(base, installation, gson, pendingLimit, recordLimit, fault, freshStream, true);
  }

  private QueueStore(
      Filepath base,
      String installation,
      Gson gson,
      long pendingLimit,
      int recordLimit,
      Fault fault,
      String freshStream,
      boolean immediate)
      throws IOException {
    require(
        uuid(installation)
            && uuid(freshStream)
            && pendingLimit > 0
            && recordLimit > 0
            && recordLimit <= 1048576,
        "CONFIG");
    this.spool = base;
    this.root = base.join("streams");
    this.installation = installation;
    this.stream = freshStream;
    this.gson = gson;
    this.pendingLimit = pendingLimit;
    this.recordLimit = recordLimit;
    this.fault = fault;
    if (immediate)
      try (Guard ignored = new Guard(spool)) {
        initialiseStream();
      }
  }

  static CompletableFuture<QueueStore> openLater(
      ScheduledExecutorService worker,
      Filepath base,
      String id,
      Gson gson,
      long disk,
      int recordLimit,
      Fault fault)
      throws IOException {
    QueueStore q =
        new QueueStore(
            base, id, gson, disk, recordLimit, fault, UUID.randomUUID().toString(), false);
    return Guard.later(
        worker,
        base,
        () -> {
          q.initialiseStream();
          return q;
        });
  }

  private void initialiseStream() throws IOException {
    String saved = installation(spool, gson, false);
    require(installation.equals(saved), "INSTALLATION");
    root.createDirectories();
    validateDirectory(root);
    long actual = footprint();
    readQuota();
    scan();
    measure();
    writeQuota(actual);
    root.join(stream).createDirectory(); // Never reopen an existing stream, even after a crash.
  }

  private static boolean uuid(String s) {
    return s != null
        && s.matches("[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}");
  }

  @FunctionalInterface
  private interface Work<T> {
    T run() throws IOException;
  }

  private static final class Guard implements AutoCloseable {
    final FileChannel channel;
    FileLock held;

    Guard(Filepath base) throws IOException {
      this(base, false);
    }

    private Guard(Filepath base, boolean deferred) throws IOException {
      base.createDirectories();
      validateDirectory(base);
      channel =
          base.join("coordination.lock")
              .openFileChannel(
                  StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
      if (!deferred)
        try {
          if (!acquire()) throw new IOException("COORDINATION_BUSY");
        } catch (IOException | RuntimeException failure) {
          channel.close();
          throw failure;
        }
    }

    boolean acquire() throws IOException {
      try {
        held = channel.tryLock();
        return held != null;
      } catch (OverlappingFileLockException busy) {
        return false;
      }
    }

    static <T> CompletableFuture<T> later(
        ScheduledExecutorService worker, Filepath base, Work<T> work) {
      // Cancellation can win before mutation, never after the operation is admitted.
      java.util.concurrent.atomic.AtomicBoolean admitted =
          new java.util.concurrent.atomic.AtomicBoolean();
      CompletableFuture<T> result =
          new CompletableFuture<T>() {
            @Override
            public boolean cancel(boolean interrupt) {
              return admitted.compareAndSet(false, true) && super.cancel(false);
            }
          };
      class Attempt implements Runnable {
        Guard guard;
        int attempts;
        long started;

        public void run() {
          try {
            if (result.isCancelled()) {
              if (guard != null) guard.close();
              return;
            }
            if (Thread.currentThread().isInterrupted())
              throw new IOException("COORDINATION_INTERRUPTED");
            if (guard == null) {
              guard = new Guard(base, true);
              started = System.nanoTime();
            }
            if (System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(1))
              throw new IOException("COORDINATION_BUSY");
            attempts++;
            if (!guard.acquire()) {
              if (attempts >= 200) throw new IOException("COORDINATION_BUSY");
              worker.schedule(this, 5, TimeUnit.MILLISECONDS);
              return;
            }
            T value;
            try (Guard acquired = guard) {
              guard = null;
              if (!admitted.compareAndSet(false, true)) return;
              value = work.run();
            }
            result.complete(value);
          } catch (Throwable failure) {
            if (guard != null)
              try {
                guard.close();
              } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
              }
            result.completeExceptionally(failure);
          }
        }
      }
      try {
        worker.execute(new Attempt());
      } catch (RejectedExecutionException failure) {
        result.completeExceptionally(failure);
      }
      return result;
    }

    public void close() throws IOException {
      try {
        if (held != null) held.release();
      } finally {
        channel.close();
      }
    }
  }

  static CompletableFuture<String> installationLater(
      ScheduledExecutorService worker, Filepath base, Gson gson) {
    return Guard.later(worker, base, () -> installation(base, gson, true));
  }

  public static String installation(Filepath base, Gson gson) throws IOException {
    try (Guard ignored = new Guard(base)) {
      return installation(base, gson, true);
    }
  }

  @SuppressWarnings("unchecked")
  private static String installation(Filepath base, Gson gson, boolean initialise)
      throws IOException {
    Filepath p = base.join("installation.json");
    if (!p.exists()) {
      require(
          initialise && !base.join("streams").exists() && !base.join("installation.stage").exists(),
          "INSTALLATION_MISSING");
      Map<String, Object> value = new TreeMap<>();
      value.put("version", "alpha-companion-installation/v2");
      value.put("installation", UUID.randomUUID().toString());
      byte[] b = Canonical.line(value);
      Filepath stage = base.join("installation.stage");
      try (FileChannel ch =
          stage.openFileChannel(
              StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
        ByteBuffer buf = ByteBuffer.wrap(b);
        while (buf.hasRemaining()) ch.write(buf);
        ch.force(true);
      }
      require(Arrays.equals(readBytes(stage, 16384), b), "INSTALLATION_READBACK");
      require(!p.exists(), "INSTALLATION_CONFLICT");
      stage.moveTo(p, StandardCopyOption.ATOMIC_MOVE);
    }
    byte[] bytes = readBytes(p, 16384);
    Map<String, Object> value;
    try {
      value = gson.fromJson(new String(bytes, StandardCharsets.UTF_8), Map.class);
    } catch (RuntimeException e) {
      throw new IOException("INSTALLATION_MALFORMED", e);
    }
    require(
        value != null
            && value.keySet().equals(new TreeSet<>(Arrays.asList("version", "installation")))
            && "alpha-companion-installation/v2".equals(value.get("version"))
            && value.get("installation") instanceof String
            && uuid((String) value.get("installation"))
            && Arrays.equals(bytes, Canonical.line(value)),
        "INSTALLATION_CONFLICT");
    return (String) value.get("installation");
  }

  private static void validateDirectory(Filepath dir) throws IOException {
    require(dir.isDirectory(), "UNSAFE_DIRECTORY");
  }

  private static void plainFile(Filepath file) throws IOException {
    require(file.isFile(), "UNSAFE_FILE");
  }

  private static byte[] readBytes(Filepath p, int max) throws IOException {
    plainFile(p);
    try (FileChannel ch = p.openFileChannel(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      long size = ch.size();
      require(size <= max, "FILE_SIZE");
      ByteBuffer b = ByteBuffer.allocate((int) size);
      while (b.hasRemaining()) {
        if (ch.read(b) < 0) throw new IOException("SHORT_READ");
      }
      require(ch.size() == size, "CHANGED");
      return b.array();
    }
  }

  private long footprint() throws IOException {
    long bytes = 0;
    int count = 0;
    try (java.util.stream.Stream<Filepath> walk = spool.walk(3)) {
      Iterator<Filepath> it = walk.iterator();
      while (it.hasNext()) {
        Filepath p = it.next();
        require(++count <= 100000, "INVENTORY_LIMIT");
        if (p.isFile()) {
          bytes = Math.addExact(bytes, p.size());
          if (p.getFileName().endsWith(".jsonl")) bytes = Math.addExact(bytes, 32768L);
        } else require(p.isDirectory(), "UNSAFE_ENTRY");
      }
    }
    return bytes;
  }

  private long readQuota() throws IOException {
    Filepath p = spool.join("quota.json");
    if (!p.exists()) return -1;
    Map<String, Object> value = parse(read(p, 16384));
    require(
        value.keySet().equals(new TreeSet<>(Arrays.asList("version", "reservedBytes")))
            && "alpha-companion-quota/v2".equals(value.get("version"))
            && value.get("reservedBytes") instanceof String,
        "QUOTA_SCHEMA");
    require(((String) value.get("reservedBytes")).matches("0|[1-9][0-9]*"), "QUOTA_VALUE");
    try {
      long n = Long.parseLong((String) value.get("reservedBytes"));
      require(n >= 0, "QUOTA_VALUE");
      return n;
    } catch (NumberFormatException e) {
      throw new IOException("QUOTA_VALUE", e);
    }
  }

  private void writeQuota(long amount) throws IOException {
    Map<String, Object> value = new TreeMap<>();
    value.put("version", "alpha-companion-quota/v2");
    value.put("reservedBytes", Long.toString(amount));
    byte[] b = Canonical.line(value);
    Filepath stage = spool.join("quota-" + UUID.randomUUID() + ".stage"),
        target = spool.join("quota.json");
    try (FileChannel ch =
        stage.openFileChannel(
            StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
      ByteBuffer buf = ByteBuffer.wrap(b);
      while (buf.hasRemaining()) ch.write(buf);
      ch.force(true);
    }
    require(Arrays.equals(read(stage, 16384), b), "QUOTA_READBACK");
    stage.moveTo(target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    require(Arrays.equals(read(target, 16384), b), "QUOTA_READBACK");
  }

  private void measure() throws IOException {
    pendingBytes = 0;
    acknowledgedBytes = 0;
    metadataBytes = 0;
    unpublishedBytes = 0;
    int entries = 0;
    try (java.util.stream.Stream<Filepath> walk = root.walk(2)) {
      Iterator<Filepath> it = walk.iterator();
      while (it.hasNext()) {
        Filepath p = it.next();
        require(++entries <= 100000, "INVENTORY_LIMIT");
        if (!p.isFile()) continue;
        long bytes = p.size();
        if (p.getFileName().endsWith(".jsonl")) {
          String stem = p.getFileName().replace(".jsonl", "");
          if (p.getParent().join(stem + ".ack-proof").exists())
            acknowledgedBytes = Math.addExact(acknowledgedBytes, bytes);
          else pendingBytes = Math.addExact(pendingBytes, bytes);
          if (!p.getParent().join(stem + ".commit").exists())
            unpublishedBytes = Math.addExact(unpublishedBytes, bytes);
        } else metadataBytes = Math.addExact(metadataBytes, bytes);
      }
    }
  }

  private List<Filepath> children(Filepath dir) throws IOException {
    validateDirectory(dir);
    List<Filepath> out = new ArrayList<>();
    try (java.util.stream.Stream<Filepath> s = dir.walk(1)) {
      Iterator<Filepath> it = s.iterator();
      while (it.hasNext()) {
        Filepath p = it.next();
        require(out.size() < 100000, "INVENTORY_LIMIT");
        if (!p.equals(dir)) out.add(p);
      }
    }
    return out;
  }

  private byte[] read(Filepath p, int max) throws IOException {
    return readBytes(p, max);
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> parse(byte[] bytes) throws IOException {
    try {
      Map<String, Object> o = gson.fromJson(new String(bytes, StandardCharsets.UTF_8), Map.class);
      if (!Arrays.equals(bytes, Canonical.line(o))) throw new IOException("NONCANONICAL");
      return o;
    } catch (RuntimeException e) {
      throw new IOException("MALFORMED", e);
    }
  }

  private static void require(boolean b, String m) throws IOException {
    if (!b) throw new IOException(m);
  }

  private void scan() throws IOException {
    for (Filepath p : children(root)) {
      if (p.getFileName().equals("writer.lock")) continue;
      require(
          p.getFileName()
                  .matches("[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}")
              && p.isDirectory(),
          "QUEUE_ENTRY");
      TreeMap<Long, Filepath> commits = new TreeMap<>();
      for (Filepath f : children(p)) {
        String n = f.getFileName();
        require(
            n.matches("[1-9][0-9]*\\.(jsonl|commit|commit-stage|ack-proof|retired)"),
            "SEGMENT_ENTRY");
        plainFile(f);
        if (n.endsWith(".jsonl")) {
          pendingBytes = Math.addExact(pendingBytes, f.size());
          if (!p.join(n.replace(".jsonl", ".commit")).exists())
            unpublishedBytes = Math.addExact(unpublishedBytes, f.size());
        } else metadataBytes = Math.addExact(metadataBytes, f.size());
        if (n.endsWith(".commit")) commits.put(Long.parseLong(n.split("\\.")[0]), f);
      }
      long seq = 1;
      String prev = null;
      for (Map.Entry<Long, Filepath> item : commits.entrySet()) {
        require(item.getKey() == seq, "MISSING_COMMIT");
        Map<String, Object> marker = parse(read(item.getValue(), 16384));
        require(
            marker
                    .keySet()
                    .equals(
                        new TreeSet<>(
                            Arrays.asList(
                                "version",
                                "producer",
                                "installation",
                                "stream",
                                "sequence",
                                "previous",
                                "account",
                                "digest",
                                "bytes")))
                && "alpha-companion-commit/v1".equals(marker.get("version")),
            "MARKER_FIELDS");
        Filepath data = p.join(seq + ".jsonl");
        if (!data.exists() && p.join(seq + ".retired").exists()) {
          Map<String, Object> retired = parse(read(p.join(seq + ".retired"), 16384));
          require(
              "alpha-companion-retired/v1".equals(retired.get("version"))
                  && retired
                      .keySet()
                      .equals(new TreeSet<>(Arrays.asList("version", "commit", "ack"))),
              "RETIREMENT_FIELDS");
          require(
              Canonical.encode(retired.get("ack"))
                  .equals(Canonical.encode(parse(read(p.join(seq + ".ack-proof"), 16384)))),
              "RETIREMENT_ACK");
          require(
              Canonical.encode(marker).equals(Canonical.encode(retired.get("commit"))),
              "RETIREMENT_COMMIT");
          require(
              installation.equals(marker.get("installation"))
                  && p.getFileName().equals(marker.get("stream"))
                  && "alpha-companion/0.1-isolated".equals(marker.get("producer"))
                  && Objects.equals(marker.get("previous"), prev)
                  && String.valueOf(seq).equals(marker.get("sequence")),
              "RETIREMENT_CHAIN");
          prev = (String) marker.get("digest");
          seq++;
          continue;
        }
        byte[] bytes = read(data, 1048576);
        Map<String, Object> record = parse(bytes);
        require(
            record
                    .keySet()
                    .equals(
                        new TreeSet<>(
                            Arrays.asList(
                                "version",
                                "producer",
                                "installation",
                                "stream",
                                "sequence",
                                "previous",
                                "account",
                                "session",
                                "observedAt",
                                "monotonicNanos",
                                "kind",
                                "coverage",
                                "payload",
                                "digest")))
                && "alpha-companion-observation/v1".equals(record.get("version"))
                && "alpha-companion/0.1-isolated".equals(record.get("producer"))
                && Objects.equals(record.get("producer"), marker.get("producer")),
            "RECORD_FIELDS");
        Object digest = record.remove("digest");
        String calculated =
            Canonical.sha(Canonical.encode(record).getBytes(StandardCharsets.US_ASCII));
        require(calculated.equals(digest) && digest.equals(marker.get("digest")), "CORRUPTION");
        require(
            Objects.equals(record.get("previous"), prev)
                && Objects.equals(marker.get("previous"), prev),
            "CHAIN");
        require(
            String.valueOf(seq).equals(record.get("sequence"))
                && String.valueOf(seq).equals(marker.get("sequence"))
                && p.getFileName().equals(record.get("stream"))
                && p.getFileName().equals(marker.get("stream")),
            "IDENTITY");
        require(
            installation.equals(record.get("installation"))
                && installation.equals(marker.get("installation")),
            "INSTALLATION");
        require(
            String.valueOf(bytes.length).equals(marker.get("bytes"))
                && Objects.equals(record.get("account"), marker.get("account")),
            "MARKER");
        prev = (String) digest;
        seq++;
      }
    }
  }

  private void exclusive(Filepath p, byte[] b) throws IOException {
    validateDirectory(p.getParent());
    try (FileChannel ch =
        p.openFileChannel(
            StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
      ByteBuffer buf = ByteBuffer.wrap(b);
      int end = buf.limit();
      buf.limit(Math.max(1, end / 2));
      while (buf.hasRemaining()) ch.write(buf);
      fault.at("partial-write");
      buf.limit(end);
      while (buf.hasRemaining()) ch.write(buf);
      fault.at("written");
      ch.force(true);
      fault.at("forced");
    }
    require(Arrays.equals(read(p, b.length), b), "READBACK");
    if (!p.getFileName().endsWith(".jsonl")) metadataBytes += b.length;
  }

  public synchronized Map<String, Object> append(Map<String, Object> snapshot) throws IOException {
    try (Guard ignored = new Guard(spool)) {
      return appendHeld(snapshot);
    }
  }

  CompletableFuture<Map<String, Object>> appendLater(
      ScheduledExecutorService worker, Map<String, Object> snapshot) {
    return Guard.later(worker, spool, () -> appendHeld(snapshot));
  }

  private synchronized Map<String, Object> appendHeld(Map<String, Object> snapshot)
      throws IOException {
    require(!failed && !closed, "NOT_WRITABLE");
    Map<String, Object> core = new TreeMap<>(snapshot);
    core.put("version", "alpha-companion-observation/v1");
    core.put("producer", "alpha-companion/0.1-isolated");
    core.put("installation", installation);
    core.put("stream", stream);
    core.put("sequence", String.valueOf(next));
    core.put("previous", previous);
    Map<String, Object> record = Canonical.seal(core);
    byte[] bytes = Canonical.line(record);
    require(bytes.length <= recordLimit, "RECORD_SIZE");
    long reserved = readQuota();
    require(reserved >= 0, "QUOTA_MISSING");
    require(bytes.length + 32768L <= pendingLimit - reserved, "SPOOL_CAPACITY");
    writeQuota(reserved + bytes.length + 32768L);
    Filepath dir = root.join(stream);
    try {
      exclusive(dir.join(next + ".jsonl"), bytes);
      pendingBytes += bytes.length;
      unpublishedBytes += bytes.length;
      fault.at("data-durable");
      Map<String, Object> marker = new TreeMap<>();
      for (String k :
          Arrays.asList(
              "producer", "installation", "stream", "sequence", "previous", "account", "digest"))
        marker.put(k, record.get(k));
      marker.put("version", "alpha-companion-commit/v1");
      marker.put("bytes", String.valueOf(bytes.length));
      byte[] encoded = Canonical.line(marker);
      Filepath stage = dir.join(next + ".commit-stage"), dest = dir.join(next + ".commit");
      exclusive(stage, encoded);
      fault.at("before-publication");
      require(!dest.exists(), "EXISTING_COMMIT");
      stage.moveTo(dest, StandardCopyOption.ATOMIC_MOVE);
      fault.at("published");
      require(Arrays.equals(read(dest, 16384), encoded), "COMMIT_READBACK");
      unpublishedBytes -= bytes.length;
      next++;
      previous = (String) record.get("digest");
      return record;
    } catch (IOException | RuntimeException e) {
      failed = true;
      throw e;
    }
  }

  public long pendingBytes() {
    return pendingBytes;
  }

  public long acknowledgedBytes() {
    return acknowledgedBytes;
  }

  public synchronized Map<String, Object> storageStatus() {
    Map<String, Object> s = new TreeMap<>();
    s.put("pendingDataBytes", String.valueOf(pendingBytes));
    s.put("acknowledgedRetainedBytes", String.valueOf(acknowledgedBytes));
    s.put("unpublishedBytesIncludedInPending", String.valueOf(unpublishedBytes));
    s.put("metadataBytes", String.valueOf(metadataBytes));
    s.put("acknowledgedRecords", String.valueOf(acceptedRecords.size()));
    s.put("pendingLimit", String.valueOf(pendingLimit));
    s.put("failed", failed);
    s.put("physicalFootprintVerified", false);
    s.put("counterScope", "LAST_SHARED_INVENTORY_PLUS_THIS_WRITER_CHANGES");
    s.put("otherWriterProgressMayBeNewer", true);
    s.put("layout", "spool-v2");
    s.put("nativeAliasDetection", false);
    s.put("budgetScope", "SHARED_CONSERVATIVE_PHYSICAL");
    return s;
  }

  public synchronized void acknowledge(
      Filepath ackRoot, String dataset, long wallMillis, long monoNanos, long graceMillis)
      throws IOException {
    try (Guard ignored = new Guard(spool)) {
      acknowledgeHeld(ackRoot, dataset, wallMillis, monoNanos, graceMillis);
    }
  }

  CompletableFuture<Void> acknowledgeLater(
      ScheduledExecutorService worker, Filepath root, String id, long grace) {
    return Guard.later(
        worker,
        spool,
        () -> {
          acknowledgeHeld(root, id, System.currentTimeMillis(), System.nanoTime(), grace);
          return null;
        });
  }

  private synchronized void acknowledgeHeld(
      Filepath ackRoot, String dataset, long wallMillis, long monoNanos, long graceMillis)
      throws IOException {
    require(!failed && !closed, "NOT_WRITABLE");
    Map<String, Object> binding = parse(read(ackRoot.join("binding.json"), 16384));
    require(
        dataset != null
            && dataset.matches(
                "[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}")
            && binding
                .keySet()
                .equals(new TreeSet<>(Arrays.asList("version", "dataset", "installation"))),
        "BINDING_FIELDS");
    require(
        "alpha-companion-binding/v1".equals(binding.get("version"))
            && dataset.equals(binding.get("dataset"))
            && installation.equals(binding.get("installation")),
        "BINDING");
    if (ackWalk == null) {
      validateDirectory(root);
      ackWalk = root.walk(1);
      ackDirectories = ackWalk.iterator();
    }
    for (int step = 0; step < 64; step++) {
      if (ackDirectory == null) {
        if (!ackDirectories.hasNext()) {
          ackWalk.close();
          ackWalk = null;
          ackDirectories = null;
          measure();
          return;
        }
        Filepath candidate = ackDirectories.next();
        if (candidate.equals(root) || candidate.getFileName().equals("writer.lock")) continue;
        validateDirectory(candidate);
        ackDirectory = candidate;
        ackSequence = 1;
      }
      Filepath dir = ackDirectory;
      long seq = ackSequence;
      if (!dir.join(seq + ".commit").exists()) {
        ackDirectory = null;
        continue;
      }
      {
        String key = dir.getFileName() + "-" + seq;
        Filepath ap = ackRoot.join(key + ".ack");
        if (!ap.exists()) {
          ackDirectory = null;
          continue;
        }
        Map<String, Object> ack = parse(read(ap, 16384)),
            commit = parse(read(dir.join(seq + ".commit"), 16384));
        require(
            ack.keySet()
                .equals(
                    new TreeSet<>(
                        Arrays.asList(
                            "version",
                            "dataset",
                            "installation",
                            "producer",
                            "stream",
                            "account",
                            "sequence",
                            "digest",
                            "rawStore",
                            "rawCommit",
                            "receipt"))),
            "ACK_FIELDS");
        require(
            "alpha-companion-ack/v1".equals(ack.get("version"))
                && dataset.equals(ack.get("dataset")),
            "ACK_DATASET");
        for (String k :
            Arrays.asList("installation", "producer", "stream", "account", "sequence", "digest"))
          require(Objects.equals(commit.get(k), ack.get(k)), "ACK_SCOPE");
        for (String k : Arrays.asList("rawStore", "rawCommit", "receipt"))
          require(
              ack.get(k) instanceof String && ((String) ack.get(k)).matches("[a-f0-9]{64}"),
              "ACK_RECEIPT");
        Filepath proof = dir.join(seq + ".ack-proof");
        byte[] proofBytes = Canonical.line(ack);
        if (proof.exists()) require(Arrays.equals(read(proof, 16384), proofBytes), "ACK_CONFLICT");
        else exclusive(proof, proofBytes);
        acceptedRecords.add(key);
        long length = Long.parseLong((String) commit.get("bytes"));
        Filepath data = dir.join(seq + ".jsonl");
        if (data.exists()) accountedAck.add(key);
        if (!ackMonotonic.containsKey(key)
            || wallMillis < ackWall.get(key)
            || monoNanos < ackMonotonic.get(key)) {
          ackMonotonic.put(key, monoNanos);
          ackWall.put(key, wallMillis);
        }
        boolean elapsed =
            wallMillis - ackWall.get(key) >= graceMillis
                && (monoNanos - ackMonotonic.get(key)) / 1000000 >= graceMillis;
        if (elapsed && data.exists()) {
          Filepath retired = dir.join(seq + ".retired");
          Map<String, Object> certificate = new TreeMap<>();
          certificate.put("version", "alpha-companion-retired/v1");
          certificate.put("commit", commit);
          certificate.put("ack", ack);
          byte[] certificateBytes = Canonical.line(certificate);
          if (retired.exists())
            require(Arrays.equals(read(retired, 16384), certificateBytes), "RETIREMENT_CONFLICT");
          else exclusive(retired, certificateBytes);
          require(Arrays.equals(read(ap, 16384), proofBytes), "ACK_CHANGED");
          fault.at("retirement-durable");
          byte[] retiring = read(data, 1048576);
          Map<String, Object> sealed = parse(retiring);
          Object head = sealed.remove("digest");
          require(
              retiring.length == length
                  && Objects.equals(head, commit.get("digest"))
                  && Objects.equals(
                      head,
                      Canonical.sha(
                          Canonical.encode(sealed)
                              .getBytes(StandardCharsets.US_ASCII))),
              "RETIREMENT_DATA_CHANGED");
          data.delete();
        }
        ackSequence++;
      }
    }
    measure();
  }

  public synchronized void close() throws IOException {
    closed = true;
    if (ackWalk != null) {
      ackWalk.close();
      ackWalk = null;
      ackDirectories = null;
      ackDirectory = null;
    }
  }
}
