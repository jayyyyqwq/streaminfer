package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.streaminfer.codec.Codec;
import io.streaminfer.engine.OnnxModel;
import io.streaminfer.kafka.KafkaRunner;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.model.Prediction;
import io.streaminfer.pipeline.Pipeline;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import reactor.core.Disposable;

/**
 * The whole path against a real Kafka broker running inside the test JVM: produce, score, route poison
 * messages to the dead-letter topic, commit offsets, and survive a restart without reprocessing.
 */
class KafkaPipelineTest {

    private static final String IN = "features";
    private static final String OUT = "predictions";
    private static final String DLQ = "predictions.dlq";
    private static final String GROUP = "it-workers";

    private static EmbeddedKafkaKraftBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1, IN, OUT, DLQ);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    void scoresRoutesPoisonToTheDlqCommitsOffsetsAndDoesNotReprocessAfterARestart() throws Exception {
        TestData data = TestData.load();
        int vectors = data.features().length; // 30
        Config config = new Config(broker.getBrokersAsString(), IN, OUT, DLQ, GROUP, null, 8, 5, 2, 0, 1);

        // 60 good requests with two poison messages in the middle.
        try (var producer = producer()) {
            for (int i = 0; i < 60; i++) {
                if (i == 20) {
                    producer.send(new ProducerRecord<>(IN, "bad-json", "this is not json".getBytes(StandardCharsets.UTF_8)));
                }
                if (i == 40) {
                    producer.send(new ProducerRecord<>(IN, "bad-width", Codec.encodeRequest("short", new float[] {1f, 2f})));
                }
                producer.send(new ProducerRecord<>(IN, "r" + i, Codec.encodeRequest("r" + i, data.features()[i % vectors])));
            }
            producer.flush();
        }

        runUntilDrained(config);

        List<Prediction> predictions = readPredictions(60);
        assertEquals(60, predictions.size(), "every good request is answered exactly once");
        Set<String> ids = new HashSet<>();
        for (Prediction p : predictions) {
            assertTrue(ids.add(p.id()), "duplicate " + p.id());
            int i = Integer.parseInt(p.id().substring(1));
            assertEquals(data.labels()[i % vectors], p.label(), "wrong label for " + p.id());
        }

        List<ConsumerRecord<String, byte[]>> dead = readAll(DLQ, 2);
        assertEquals(Set.of("bad-json", "bad-width"), Set.of(dead.get(0).key(), dead.get(1).key()));
        Map<String, String> reasons = new HashMap<>();
        dead.forEach(r -> reasons.put(r.key(), Codec.rejectionReason(r.value())));
        assertEquals("not valid JSON", reasons.get("bad-json"));
        assertEquals("expected 64 features, got 2", reasons.get("bad-width"));

        assertEquals(62, committedOffsets(), "all 62 input messages are committed");

        // Restart with 5 new requests: only those are processed.
        try (var producer = producer()) {
            for (int i = 100; i < 105; i++) {
                producer.send(new ProducerRecord<>(IN, "r" + i, Codec.encodeRequest("r" + i, data.features()[i % vectors])));
            }
            producer.flush();
        }
        runUntilDrained(config);
        assertEquals(65, readPredictions(65).size(), "the restart must not reprocess the first 62 messages");
        assertEquals(67, committedOffsets());
    }

    /** Runs a pipeline until the group has committed everything currently in the input topic. */
    private static void runUntilDrained(Config config) throws Exception {
        long end = endOffset();
        try (var model = OnnxModel.loadBundled(1);
                var pipeline = new Pipeline(model, config.batching(), new Metrics())) {
            Disposable running = KafkaRunner.start(config, pipeline);
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (committedOffsets() < end) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("group did not catch up: committed " + committedOffsets() + " of " + end);
                    }
                    Thread.sleep(100);
                }
            } finally {
                running.dispose();
            }
        }
    }

    private static KafkaProducer<String, byte[]> producer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(p);
    }

    private static long endOffset() {
        try (var consumer = consumer("end-offset-probe")) {
            var tp = new TopicPartition(IN, 0);
            return consumer.endOffsets(List.of(tp)).get(tp);
        }
    }

    private static long committedOffsets() throws Exception {
        try (var admin = AdminClient.create(Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString()))) {
            var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get();
            return offsets.values().stream().mapToLong(o -> o.offset()).sum();
        }
    }

    private static List<Prediction> readPredictions(int expected) {
        List<Prediction> out = new ArrayList<>();
        readAll(OUT, expected).forEach(r -> out.add(Codec.decodePrediction(r.value())));
        return out;
    }

    /** Reads a topic from the start until {@code expected} records arrive, or fails after a timeout. */
    private static List<ConsumerRecord<String, byte[]>> readAll(String topic, int expected) {
        List<ConsumerRecord<String, byte[]>> all = new ArrayList<>();
        try (var consumer = consumer("reader-" + topic + "-" + System.nanoTime())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (all.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(all::add);
            }
            // Drain a little longer so an unexpected extra record would be seen.
            consumer.poll(Duration.ofMillis(500)).forEach(all::add);
        }
        return all;
    }

    private static KafkaConsumer<String, byte[]> consumer(String group) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return new KafkaConsumer<>(p);
    }
}
