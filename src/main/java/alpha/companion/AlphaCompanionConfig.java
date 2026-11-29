package alpha.companion;

import net.runelite.client.config.*;

@ConfigGroup("alphaCompanion")
public interface AlphaCompanionConfig extends Config {
  @ConfigItem(
      keyName = "dataset",
      name = "Alpha dataset ID",
      description =
          "Exact UUID supplied by Alpha pairing. Blank captures locally without acknowledgements.")
  default String dataset() {
    return "";
  }
}
