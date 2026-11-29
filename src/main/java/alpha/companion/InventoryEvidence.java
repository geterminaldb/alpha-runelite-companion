package alpha.companion;

import net.runelite.api.Item;

/** Completeness of the exact client-container array serialized in this snapshot. */
final class InventoryEvidence {
  static final String CONTRACT = "ge-bridge-inventory/v1";

  static String completeness(Item[] items) {
    if (items == null) return "UNAVAILABLE";
    // The client may omit trailing empty slots. Null entries themselves are ambiguous.
    if (items.length > 28) return "INCOMPLETE";
    for (Item item : items) {
      if (item == null) return "INCOMPLETE";
      if (item.getId() == -1 && item.getQuantity() == 0) continue;
      if (item.getId() <= 0 || item.getQuantity() <= 0) return "INCOMPLETE";
    }
    return "COMPLETE";
  }
}
