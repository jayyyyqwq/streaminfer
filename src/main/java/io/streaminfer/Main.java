package io.streaminfer;

import io.streaminfer.bench.Bench;
import io.streaminfer.bench.Sample;
import io.streaminfer.codec.Codec;
import io.streaminfer.engine.Model;
import io.streaminfer.engine.ModelException;
import io.streaminfer.engine.OnnxModel;
import io.streaminfer.kafka.KafkaRunner;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.metrics.MetricsServer;
import io.streaminfer.pipeline.Pipeline;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import reactor.core.Disposable;

public final class Main {

    private static final String USAGE = """
            usage: streaminfer <command> [options]

              demo        classify a few bundled digits, then compare naive and batched serving (about 20 s)
              bench       the full benchmark: throughput by batch size, and latency at fixed request rates
              run         consume --in, write --out and --dlq, serve /metrics        (needs Kafka)
              produce     send bundled digits to --in at --rate per second            (needs Kafka)

            run options (each also reads a STREAMINFER_* environment variable):
              --bootstrap host:port   --in topic   --out topic   --dlq topic   --group id
              --model file.onnx       --max-batch n   --max-wait-ms n   --concurrency n
              --metrics-port n        --threads n (ONNX Runtime threads per call)
            """;

    private Main() {}

    public static void main(String[] argv) {
        try {
            System.exit(dispatch(argv));
        } catch (IllegalArgumentException e) {
            System.err.println("streaminfer: " + e.getMessage());
            System.exit(2);
        } catch (Exception e) {
            System.err.println("streaminfer: " + e);
            System.exit(1);
        }
    }

    static int dispatch(String[] argv) throws Exception {
        if (argv.length == 0 || argv[0].equals("--help") || argv[0].equals("-h")) {
            System.out.print(USAGE);
            return argv.length == 0 ? 2 : 0;
        }
        return switch (argv[0]) {
            case "demo" -> demo();
            case "bench" -> bench();
            case "run" -> run(Args.parse(argv, 1, Config.OPTIONS));
            case "produce" -> produce(Args.parse(argv, 1, "bootstrap", "in", "rate", "count"));
            default -> throw new IllegalArgumentException("unknown command " + argv[0] + "\n" + USAGE);
        };
    }

    private static int demo() throws ModelException {
        Sample sample = Sample.load();
        try (OnnxModel model = OnnxModel.loadBundled(1)) {
            System.out.println("model: digits MLP (64 -> 128 -> 64 -> 10), ONNX Runtime, 1 thread per call\n");
            float[][] probabilities = model.infer(java.util.Arrays.copyOf(sample.features(), 6));
            for (int i = 0; i < probabilities.length; i++) {
                var prediction = io.streaminfer.model.Prediction.fromProbabilities("req-" + i, probabilities[i]);
                System.out.printf("  req-%d  predicted %d (%.0f%%)   true label %d%n", i, prediction.label(), 100 * prediction.confidence(), sample.labels()[i]);
            }
            System.out.println("\nnaive (one model call per request) against micro-batched, same model and requests:\n");
            warmUp(model, sample);
            System.out.println(Bench.header());
            for (var settings : new Object[][] {{"naive, batch 1", 1}, {"micro-batched, up to 32", 32}}) {
                int batch = (int) settings[1];
                System.out.println(Bench.row(Bench.closedLoop(
                        model, sample, (String) settings[0], new Pipeline.Settings(batch, Duration.ofMillis(2), 2), 20_000)));
            }
            System.out.println("\nRun `streaminfer bench` for latency at fixed request rates.");
        }
        return 0;
    }

    private static int bench() throws ModelException {
        Sample sample = Sample.load();
        try (OnnxModel model = OnnxModel.loadBundled(1)) {
            System.out.printf("%d cores, %s, ONNX Runtime with 1 thread per call%n%n", Runtime.getRuntime().availableProcessors(), System.getProperty("java.vm.name"));
            warmUp(model, sample);

            System.out.println("closed loop: requests offered as fast as the pipeline accepts them (maximum throughput)");
            System.out.println(Bench.header());
            for (int batch : new int[] {1, 8, 32, 128}) {
                System.out.println(Bench.row(Bench.closedLoop(
                        model, sample, "batch up to " + batch, new Pipeline.Settings(batch, Duration.ofMillis(2), 2), 30_000)));
            }

            System.out.println("\nopen loop: a fixed request rate, 4 s each (latency includes any queueing)");
            System.out.println(Bench.header());
            for (int rate : new int[] {2_000, 6_000, 12_000}) {
                for (var settings : new Object[][] {{"naive @ " + rate + "/s", 1}, {"batched @ " + rate + "/s", 32}}) {
                    int batch = (int) settings[1];
                    System.out.println(Bench.row(Bench.openLoop(
                            model, sample, (String) settings[0], new Pipeline.Settings(batch, Duration.ofMillis(2), 2), rate, Duration.ofSeconds(4))));
                }
            }
        }
        return 0;
    }

    private static void warmUp(Model model, Sample sample) {
        Bench.closedLoop(model, sample, "warm-up", new Pipeline.Settings(32, Duration.ofMillis(2), 2), 5_000);
        Bench.closedLoop(model, sample, "warm-up", new Pipeline.Settings(1, Duration.ofMillis(2), 2), 3_000);
    }

    private static int run(Args args) throws Exception {
        Config config = Config.from(args, System.getenv());
        Metrics metrics = new Metrics();
        Model model = config.modelPath() == null ? OnnxModel.loadBundled(config.threads()) : OnnxModel.load(config.modelPath(), config.threads());
        Pipeline pipeline = new Pipeline(model, config.batching(), metrics);
        MetricsServer server = new MetricsServer(metrics, config.metricsPort());
        Disposable running = KafkaRunner.start(config, pipeline);

        CountDownLatch stop = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.dispose();
            pipeline.close();
            server.close();
            model.close();
            stop.countDown();
        }));
        System.out.printf("streaminfer running: group %s, metrics on :%d/metrics%n", config.groupId(), server.port());
        stop.await();
        return 0;
    }

    private static int produce(Args args) throws Exception {
        String bootstrap = args.get("bootstrap", "localhost:9092");
        String topic = args.get("in", "features");
        int rate = args.getInt("rate", 200);
        int count = args.getInt("count", 2_000);
        if (rate < 1 || count < 1) {
            throw new IllegalArgumentException("--rate and --count must be at least 1");
        }
        Sample sample = Sample.load();
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            long gapNanos = 1_000_000_000L / rate;
            long next = System.nanoTime();
            for (int i = 0; i < count; i++) {
                int row = i % sample.size();
                producer.send(new ProducerRecord<>(topic, "req-" + i, Codec.encodeRequest("req-" + i, sample.features()[row])));
                next += gapNanos;
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                }
            }
            producer.flush();
        }
        System.out.printf("sent %d requests to %s at about %d/s%n", count, topic, rate);
        return 0;
    }

    /** Exposed for tests that want the environment without touching the real one. */
    static Config configFrom(Args args, Map<String, String> env) {
        return Config.from(args, env);
    }
}
