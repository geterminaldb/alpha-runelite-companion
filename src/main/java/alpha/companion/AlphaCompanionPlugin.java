package alpha.companion;

import com.google.gson.Gson;
import java.util.*;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.*;
import javax.inject.Inject;
import net.runelite.api.*;
import net.runelite.api.events.*;
import net.runelite.api.gameval.InventoryID;
import net.runelite.client.callback.ClientThread;
import net.runelite.client.eventbus.Subscribe;
import net.runelite.client.events.ClientShutdown;
import net.runelite.client.plugins.Plugin;
import net.runelite.client.plugins.PluginDescriptor;

/** Isolated Alpha derivative. Observation hooks adapted from GE Bridge (BSD-2, y5c 2026). */
@PluginDescriptor(
    name = "Alpha Companion",
    description = "Local observation collector; no game actions",
    tags = {"alpha"},
    internalName = "alpha-companion")
public final class AlphaCompanionPlugin extends Plugin {
  @Inject private net.runelite.client.config.ConfigManager configManager;
  @Inject private AlphaCompanionConfig config;

  @com.google.inject.Provides
  AlphaCompanionConfig provideConfig(net.runelite.client.config.ConfigManager manager) {
    return manager.getConfig(AlphaCompanionConfig.class);
  }

  @Inject private Client client;
  @Inject private ClientThread clientThread;
  @Inject private Gson gson;
  @Inject private net.runelite.client.ui.overlay.OverlayManager overlayManager;
  @Inject private AlphaCompanionOverlay overlay;
  private final CaptureLifecycle lifecycle = new CaptureLifecycle();
  private volatile BoundedCapture capture;
  private volatile CompletableFuture<Void> stopped = CompletableFuture.completedFuture(null);
  private volatile String status = "OFFLINE";
  private volatile boolean enabled = false;
  private volatile String session = UUID.randomUUID().toString();
  private long account = -1;
  private int readyTicks = 0;
  @Inject private net.runelite.client.ui.ClientToolbar toolbar;
  private net.runelite.client.ui.NavigationButton inventoryButton;
  private long hourlyStart;
  private boolean timingHour;
  private enum Scope { GE, CURRENCY, HOLDINGS }

  private void addInventoryButton() {
    net.runelite.client.ui.PluginPanel panel = new net.runelite.client.ui.PluginPanel() {};
    javax.swing.JButton sync = new javax.swing.JButton("Sync Inventory");
    sync.addActionListener(event -> {
      String selectedSession = session;
      clientThread.invoke(() -> {
        synchronizeAccount();
        if (selectedSession.equals(session)) syncHoldings();
      });
    });
    panel.add(sync);
    java.awt.image.BufferedImage icon = new java.awt.image.BufferedImage(16, 16,
        java.awt.image.BufferedImage.TYPE_INT_ARGB);
    java.awt.Graphics2D graphics = icon.createGraphics();
    graphics.setColor(java.awt.Color.CYAN);
    graphics.drawString("A", 3, 13);
    graphics.dispose();
    inventoryButton = net.runelite.client.ui.NavigationButton.builder()
        .tooltip("Alpha Companion inventory").icon(icon).panel(panel).build();
    toolbar.addNavigation(inventoryButton);
  }

  private void syncHoldings() {
    synchronizeAccount();
    if (!enabled || capture == null || account == 0 || account == -1 ||
        readyTicks < 2 || client.getGameState() != GameState.LOGGED_IN) return;
    hourlyStart = System.nanoTime();
    observe(Scope.HOLDINGS);
  }
  private final boolean[] slotObserved = new boolean[8];

  public String collectionStatus() {
    BoundedCapture c = capture;
    if (c == null) return status;
    return c.error != null
        ? "CAPTURE_ERROR: " + c.error
        : status
            + "; Local durable "
            + c.durable
            + "; queued "
            + c.depth()
            + "; omitted "
            + c.omitted
            + "; Alpha ACK "
            + c.storage.getOrDefault("acknowledgedRecords", "unknown")
            + "; pending bytes "
            + c.storage.getOrDefault("pendingDataBytes", "unknown")
            + "; analysis not observed"
            + (c.ackError == null ? "" : "; ACK error " + c.ackError);
  }

  @Override
  protected void startUp() {
    if (!stopped.isDone()) {
      status = "PREVIOUS_WRITER_PENDING";
      return;
    }
    enabled = true;
    status = "INITIALIZING";
    addInventoryButton();
    overlayManager.add(overlay);
    boolean started =
        lifecycle.startLater(
            setup -> {
              net.runelite.client.util.Filepath base = getPluginDirectory().join("spool-scoped-v1");
              return QueueStore.installationLater(setup, base, gson)
                  .thenCompose(
                      installation -> {
                        try {
                          configManager.setConfiguration(
                              "alphaCompanion", "scopedInstallationId", installation);
                          String dataset = ReleaseIdentity.dataset(config.dataset());
                          long disk = 1073741824L, queued = 16 * 1024 * 1024L;
                          int records = 4096;
                          if (disk <= 0 || queued <= 4096 || records <= 0)
                            throw new IllegalArgumentException("LIMITS");
                          return QueueStore.openLater(
                                  setup, base, installation, gson, disk, 1048576, p -> {})
                              .thenApply(
                                  q -> {
                                    try {
                                      BoundedCapture c =
                                          new BoundedCapture(
                                              q, records, queued, true, 1000L, 7L * 86400000);
                                      if (dataset != null)
                                        c.bind(getPluginDirectory().join("alpha-acks-scoped-v1"), dataset);
                                      return c;
                                    } catch (Exception e) {
                                      try {
                                        q.close();
                                      } catch (Exception cleanup) {
                                        e.addSuppressed(cleanup);
                                      }
                                      throw new CompletionException(e);
                                    }
                                  });
                        } catch (Exception e) {
                          return CompletableFuture.failedFuture(e);
                        }
                      });
            },
            r -> clientThread.invoke(r),
            c -> {
              capture = c;
              status = "COLLECTING";
              boundary("START_UNCERTAIN_PRIOR_COVERAGE");
              observe(Scope.GE);
            });
    stopped = lifecycle.completion();
    if (!started) {
      enabled = false;
      status = "PREVIOUS_WRITER_PENDING";
    }
    stopped.whenComplete(
        (v, e) -> {
          if (e != null) {
            status = "CAPTURE_ERROR: " + e.getMessage();
            enabled = false;
          }
        });
  }

  private void closeCapture() {
    enabled = false;
    capture = null;
    status = "CLOSING";
    stopped = lifecycle.close();
    stopped.whenComplete(
        (v, e) -> {
          status = e == null ? "OFFLINE" : "CAPTURE_ERROR: " + e.getMessage();
        });
  }

  @Override
  protected void shutDown() {
    if (inventoryButton != null) toolbar.removeNavigation(inventoryButton);
    timingHour = false;
    overlayManager.remove(overlay);
    closeCapture();
  }

  @Subscribe
  public void onClientShutdown(ClientShutdown e) {
    closeCapture();
    e.waitFor(stopped);
  }

  @Subscribe
  public void onGameStateChanged(GameStateChanged e) {
    if (!enabled) return;
    status = "CLIENT_" + e.getGameState().name();
    readyTicks = 0;
    timingHour = false;
    Arrays.fill(slotObserved, false);
    session = UUID.randomUUID().toString();
    boundary(e.getGameState().name());
  }

  @Subscribe
  public void onGrandExchangeOfferChanged(GrandExchangeOfferChanged e) {
    if (enabled) {
      if (e.getSlot() >= 0 && e.getSlot() < 8 && client.getGameState() == GameState.LOGGED_IN)
        slotObserved[e.getSlot()] = true;
      observe(Scope.GE);
    }
  }

  @Subscribe
  public void onItemContainerChanged(ItemContainerChanged e) {
    if (enabled && e.getContainerId() == InventoryID.INV) {
      if (client.getGameState() == GameState.LOGGED_IN) observe(Scope.CURRENCY);
    }
  }

  @Subscribe
  public void onGameTick(GameTick e) {
    if (!enabled) return;
    synchronizeAccount();
    readyTicks++;
    if (client.getGameState() == GameState.LOGGED_IN && config.hourlyHoldings()) {
      if (!timingHour) {
        hourlyStart = System.nanoTime();
        timingHour = true;
      } else if (System.nanoTime() - hourlyStart >= TimeUnit.HOURS.toNanos(1)) {
        syncHoldings();
      }
    } else {
      timingHour = false;
    }
    observe(Scope.GE);
  }

  private void synchronizeAccount() {
    long a = client.getAccountHash();
    if (a != account) {
      account = a;
      session = UUID.randomUUID().toString();
      readyTicks = 0;
      timingHour = false;
      Arrays.fill(slotObserved, false);
    }
  }

  private Map<String, Object> base(String kind, String coverage, Map<String, Object> payload) {
    synchronizeAccount();
    long a = account;
    Map<String, Object> m = new TreeMap<>();
    m.put("account", a == 0 || a == -1 ? null : Long.toString(a));
    m.put("session", session);
    m.put(
        "observedAt",
        java.time.format.DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'")
            .withZone(java.time.ZoneOffset.UTC)
            .format(Instant.now()));
    m.put("monotonicNanos", Long.toString(System.nanoTime() & Long.MAX_VALUE));
    m.put("kind", kind);
    m.put("coverage", coverage);
    m.put("payload", payload);
    return m;
  }

  private void boundary(String reason) {
    BoundedCapture c = capture;
    if (c != null)
      c.submit(base("BOUNDARY", "UNAVAILABLE", Collections.singletonMap("reason", reason)));
  }

  private void observe(Scope scope) {
    BoundedCapture c = capture;
    if (c == null) return;
    synchronizeAccount();
    boolean logged = client.getGameState() == GameState.LOGGED_IN;
    List<Object> slots = new ArrayList<>();
    GrandExchangeOffer[] offers = client.getGrandExchangeOffers();
    for (int i = 0; i < 8; i++) {
      Map<String, Object> s = new TreeMap<>();
      s.put("slot", Integer.toString(i));
      GrandExchangeOffer o = offers != null && i < offers.length ? offers[i] : null;
      boolean complete = logged && readyTicks >= 2 && o != null;
      s.put("coverage", complete ? "COMPLETE" : "UNAVAILABLE");
      if (o != null) {
        s.put("state", o.getState().name());
        s.put("item", Integer.toString(o.getItemId()));
        s.put("price", Long.toString(o.getPrice()));
        s.put("total", Integer.toString(o.getTotalQuantity()));
        s.put("filled", Integer.toString(o.getQuantitySold()));
        s.put("spent", Long.toString(o.getSpent()));
      }
      slots.add(s);
    }
    Map<String, Object> inventory = new TreeMap<>();
    boolean identified = logged && account != 0 && account != -1;
    ItemContainer container = scope == Scope.GE || !identified ? null : client.getItemContainer(InventoryID.INV);
    Item[] items = scope == Scope.HOLDINGS && container != null ? container.getItems() : null;
    List<Object> raw = new ArrayList<>();
    boolean valid =
        logged && readyTicks >= 2 && "COMPLETE".equals(InventoryEvidence.completeness(items));
    if (items != null)
      for (Item item : items) {
        if (item == null) {
          valid = false;
          raw.add(null);
          continue;
        }
        Map<String, Object> x = new TreeMap<>();
        x.put("id", Integer.toString(item.getId()));
        x.put("quantity", Integer.toString(item.getQuantity()));
        raw.add(x);
      }
    inventory.put("coverage", items == null ? "UNAVAILABLE" : valid ? "COMPLETE" : "INCOMPLETE");
    if (scope == Scope.CURRENCY && container != null) {
      for (int id : new int[]{995, 13204}) {
        int quantity = container.count(id);
        if (quantity < 0) {
          raw.clear();
          break;
        }
        raw.add(Map.of("id", Integer.toString(id), "quantity", Integer.toString(quantity)));
      }
      inventory.put("coverage", raw.size() == 2 ? "COMPLETE" : "UNAVAILABLE");
    }
    inventory.put("items", raw);
    Map<String, Object> p = new TreeMap<>();
    p.put("inventoryScope", scope.name());
    p.put("slots", slots);
    p.put("inventory", inventory);
    p.put("world", Integer.toString(client.getWorld()));
    p.put("clientState", client.getGameState().name());
    c.submit(base("SNAPSHOT", logged && readyTicks >= 2 ? "COMPLETE" : "UNAVAILABLE", p));
  }
}
