package alpha.companion;

import java.awt.*;
import javax.inject.Inject;
import net.runelite.client.ui.overlay.*;
import net.runelite.client.ui.overlay.components.LineComponent;

public final class AlphaCompanionOverlay extends OverlayPanel {
  private final AlphaCompanionPlugin plugin;

  @Inject
  public AlphaCompanionOverlay(AlphaCompanionPlugin plugin) {
    this.plugin = plugin;
    setPosition(OverlayPosition.TOP_LEFT);
  }

  @Override
  public Dimension render(Graphics2D graphics) {
    panelComponent.getChildren().clear();
    panelComponent.getChildren().add(LineComponent.builder().left("Alpha Companion").build());
    panelComponent
        .getChildren()
        .add(LineComponent.builder().left(plugin.collectionStatus()).build());
    return super.render(graphics);
  }
}
