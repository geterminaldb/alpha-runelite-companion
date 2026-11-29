package alpha.companion;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Candidate canonical format. Numbers deliberately forbidden: quantities use decimal strings. */
public final class Canonical {
  private Canonical() {}

  public static String quote(String s) {
    StringBuilder b = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Character.isHighSurrogate(c)
          && (i + 1 == s.length() || !Character.isLowSurrogate(s.charAt(i + 1))))
        throw new IllegalArgumentException("SURROGATE");
      if (Character.isLowSurrogate(c) && (i == 0 || !Character.isHighSurrogate(s.charAt(i - 1))))
        throw new IllegalArgumentException("SURROGATE");
      if (c == '"' || c == '\\') b.append('\\').append(c);
      else if (c < 32 || c > 126) b.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
      else b.append(c);
    }
    return b.append('"').toString();
  }

  public static String encode(Object value) {
    return walk(value, 0, new int[] {0});
  }

  private static String walk(Object x, int depth, int[] nodes) {
    if (depth > 12 || ++nodes[0] > 10000) throw new IllegalArgumentException("SHAPE_LIMIT");
    if (x == null) return "null";
    if (x instanceof Boolean) return x.toString();
    if (x instanceof String) return quote((String) x);
    if (x instanceof List) {
      List<?> a = (List<?>) x;
      if (a.size() > 1000) throw new IllegalArgumentException("ARRAY_LIMIT");
      StringJoiner j = new StringJoiner(",", "[", "]");
      for (Object y : a) j.add(walk(y, depth + 1, nodes));
      return j.toString();
    }
    if (x instanceof Map) {
      Map<?, ?> m = (Map<?, ?>) x;
      TreeSet<String> keys = new TreeSet<>();
      for (Object k : m.keySet()) {
        if (!(k instanceof String) || !((String) k).matches("[A-Za-z][A-Za-z0-9]*"))
          throw new IllegalArgumentException("KEY");
        keys.add((String) k);
      }
      StringJoiner j = new StringJoiner(",", "{", "}");
      for (String k : keys) j.add(quote(k) + ":" + walk(m.get(k), depth + 1, nodes));
      return j.toString();
    }
    throw new IllegalArgumentException("TYPE");
  }

  public static byte[] line(Object v) {
    return (encode(v) + "\n").getBytes(StandardCharsets.US_ASCII);
  }

  public static String sha(byte[] b) {
    try {
      byte[] h = MessageDigest.getInstance("SHA-256").digest(b);
      StringBuilder s = new StringBuilder();
      for (byte c : h) s.append(String.format(Locale.ROOT, "%02x", c & 255));
      return s.toString();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  public static Map<String, Object> seal(Map<String, Object> core) {
    Map<String, Object> v = new TreeMap<>(core);
    v.put("digest", sha(encode(core).getBytes(StandardCharsets.US_ASCII)));
    return Collections.unmodifiableMap(v);
  }

  public static long reserve(Object x) {
    return bound(x, 0, new int[] {0}) + 4096;
  }

  private static long bound(Object x, int d, int[] n) {
    if (d > 12 || ++n[0] > 10000) throw new IllegalArgumentException("SHAPE_LIMIT");
    if (x == null || x instanceof Boolean) return 5;
    if (x instanceof String) return 2 + 6L * ((String) x).length();
    if (x instanceof List) {
      List<?> a = (List<?>) x;
      if (a.size() > 1000) throw new IllegalArgumentException("ARRAY_LIMIT");
      long s = 2;
      for (Object y : a) s += 1 + bound(y, d + 1, n);
      return s;
    }
    if (x instanceof Map) {
      long s = 2;
      for (Map.Entry<?, ?> e : ((Map<?, ?>) x).entrySet()) {
        if (!(e.getKey() instanceof String)) throw new IllegalArgumentException("KEY");
        s += 4 + 6L * ((String) e.getKey()).length() + bound(e.getValue(), d + 1, n);
      }
      return s;
    }
    throw new IllegalArgumentException("TYPE");
  }
}
