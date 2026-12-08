package alpha.companion;

import net.runelite.client.config.*;

@ConfigGroup("alphaCompanion")
public interface AlphaCompanionConfig extends Config {
  @ConfigItem(keyName = "hourlyHoldings", name = "Hourly inventory sync",
      description = "Save a full backpack snapshot locally after each continuous hour enabled and logged in.")
  default boolean hourlyHoldings() {
    return false;
  }

  @ConfigItem(
      keyName = "dataset",
      name = "Alpha dataset ID",
      description =
          "Exact UUID supplied by Alpha pairing. Blank captures locally without acknowledgements.")
  default String dataset() {
    return "";
  }
}
