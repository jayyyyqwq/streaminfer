package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

class ConfigTest {

    private static Config config(String[] argv, Map<String, String> env) {
        return Config.from(Args.parse(argv, 0, Config.OPTIONS), env);
    }

    @Test
    void defaultsNameTheConsumerGroupExplicitly() {
        var c = config(new String[0], Map.of());
        assertEquals("streaminfer-workers", c.groupId());
        assertFalse(c.groupId().isBlank());
        assertEquals("localhost:9092", c.bootstrap());
        assertNull(c.modelPath());
        assertEquals(32, c.maxBatch());
    }

    @Test
    void optionsBeatEnvironmentBeatDefaults() {
        var env = Map.of("STREAMINFER_GROUP", "from-env", "STREAMINFER_MAX_BATCH", "16", "STREAMINFER_IN_TOPIC", "env-in");
        var c = config(new String[] {"--group", "from-flag", "--in", "flag-in"}, env);
        assertEquals("from-flag", c.groupId());
        assertEquals("flag-in", c.inTopic());
        assertEquals(16, c.maxBatch());
    }

    @Test
    void invalidSettingsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> config(new String[] {"--max-batch", "0"}, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> config(new String[] {"--concurrency", "0"}, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> config(new String[] {"--max-wait-ms", "0"}, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> config(new String[] {"--in", "a", "--out", "a"}, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> config(new String[] {"--metrics-port", "70000"}, Map.of()));
        assertThrows(NumberFormatException.class, () -> config(new String[] {"--max-batch", "many"}, Map.of()));
    }

    @Test
    void singleRequestBatchesNeedNoWait() {
        var c = config(new String[] {"--max-batch", "1", "--max-wait-ms", "0"}, Map.of());
        assertEquals(1, c.batching().maxBatch());
    }

    @Test
    void argumentParsingIsStrict() {
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"--nope", "1"}, 0, "yes"));
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"--yes"}, 0, "yes"));
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"--yes", "--other"}, 0, "yes", "other"));
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"stray"}, 0, "yes"));
        assertEquals(5, Args.parse(new String[] {"--yes", "5"}, 0, "yes").getInt("yes", 0));
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"--yes", "x"}, 0, "yes").getInt("yes", 0));
    }
}
