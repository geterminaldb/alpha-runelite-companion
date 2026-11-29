package alpha.companion;

import java.io.IOException;
import java.util.UUID;
/** Configuration identity is never regenerated over an existing queue. */
public final class ReleaseIdentity {
  public static String installation(String saved, boolean queueExists) throws IOException {
    if (saved == null || saved.isEmpty()) {
      if (queueExists) throw new IOException("INSTALLATION_IDENTITY_MISSING");
      return UUID.randomUUID().toString();
    }
    if (!saved.matches("[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}"))
      throw new IOException("INSTALLATION_IDENTITY_INVALID");
    return saved;
  }

  public static String dataset(String saved) throws IOException {
    if (saved == null || saved.isEmpty()) return null;
    if (!saved.matches("[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}"))
      throw new IOException("DATASET_IDENTITY_INVALID");
    return saved;
  }
}
