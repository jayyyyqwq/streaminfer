package io.streaminfer;

import java.util.HashMap;
import java.util.Map;

/** Minimal {@code --key value} / {@code --flag} parsing. Unknown options are an error, not ignored. */
public final class Args {

    private final Map<String, String> values = new HashMap<>();

    private Args() {}

    public static Args parse(String[] args, int from, String... allowed) {
        var known = java.util.Set.of(allowed);
        var parsed = new Args();
        for (int i = from; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + arg);
            }
            String key = arg.substring(2);
            if (!known.contains(key)) {
                throw new IllegalArgumentException("unknown option --" + key + " (known: " + known.stream().sorted().toList() + ")");
            }
            if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                throw new IllegalArgumentException("--" + key + " needs a value");
            }
            parsed.values.put(key, args[++i]);
        }
        return parsed;
    }

    public String get(String key, String fallback) {
        return values.getOrDefault(key, fallback);
    }

    public int getInt(String key, int fallback) {
        String value = values.get(key);
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " must be a whole number, got " + value);
        }
    }
}
