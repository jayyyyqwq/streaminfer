package io.streaminfer;

import io.streaminfer.pipeline.Pipeline;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/**
 * Settings for {@code run}. Each value comes from a command-line option, else an environment variable,
 * else a default, in that order.
 *
 * @param groupId the Kafka consumer group; set explicitly so offsets survive restarts and scale-out works
 */
public record Config(
        String bootstrap,
        String inTopic,
        String outTopic,
        String dlqTopic,
        String groupId,
        Path modelPath,
        int maxBatch,
        int maxWaitMs,
        int concurrency,
        int metricsPort,
        int threads) {

    public static final String[] OPTIONS = {
        "bootstrap", "in", "out", "dlq", "group", "model", "max-batch", "max-wait-ms", "concurrency", "metrics-port", "threads"
    };

    public Config {
        if (bootstrap.isBlank() || inTopic.isBlank() || outTopic.isBlank() || dlqTopic.isBlank() || groupId.isBlank()) {
            throw new IllegalArgumentException("bootstrap, topics and group must not be blank");
        }
        if (inTopic.equals(outTopic) || inTopic.equals(dlqTopic) || outTopic.equals(dlqTopic)) {
            throw new IllegalArgumentException("the input, output and dead-letter topics must differ");
        }
        if (maxBatch < 1 || concurrency < 1 || threads < 1) {
            throw new IllegalArgumentException("max-batch, concurrency and threads must be at least 1");
        }
        if (maxWaitMs < 1 && maxBatch > 1) {
            throw new IllegalArgumentException("max-wait-ms must be at least 1 when max-batch > 1");
        }
        if (metricsPort < 0 || metricsPort > 65535) {
            throw new IllegalArgumentException("metrics-port must be between 0 and 65535");
        }
    }

    public static Config from(Args args, Map<String, String> env) {
        String model = pick(args.get("model", null), env.get("STREAMINFER_MODEL"), "");
        return new Config(
                pick(args.get("bootstrap", null), env.get("STREAMINFER_BOOTSTRAP"), "localhost:9092"),
                pick(args.get("in", null), env.get("STREAMINFER_IN_TOPIC"), "features"),
                pick(args.get("out", null), env.get("STREAMINFER_OUT_TOPIC"), "predictions"),
                pick(args.get("dlq", null), env.get("STREAMINFER_DLQ_TOPIC"), "predictions.dlq"),
                pick(args.get("group", null), env.get("STREAMINFER_GROUP"), "streaminfer-workers"),
                model.isEmpty() ? null : Path.of(model),
                Integer.parseInt(pick(args.get("max-batch", null), env.get("STREAMINFER_MAX_BATCH"), "32")),
                Integer.parseInt(pick(args.get("max-wait-ms", null), env.get("STREAMINFER_MAX_WAIT_MS"), "5")),
                Integer.parseInt(pick(args.get("concurrency", null), env.get("STREAMINFER_CONCURRENCY"), "2")),
                Integer.parseInt(pick(args.get("metrics-port", null), env.get("STREAMINFER_METRICS_PORT"), "9400")),
                Integer.parseInt(pick(args.get("threads", null), env.get("STREAMINFER_THREADS"), "1")));
    }

    private static String pick(String first, String second, String fallback) {
        if (first != null && !first.isBlank()) {
            return first;
        }
        return second != null && !second.isBlank() ? second : fallback;
    }

    public Pipeline.Settings batching() {
        return new Pipeline.Settings(maxBatch, Duration.ofMillis(Math.max(maxWaitMs, 1)), concurrency);
    }
}
