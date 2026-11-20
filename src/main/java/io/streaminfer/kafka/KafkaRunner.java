package io.streaminfer.kafka;

import io.streaminfer.Config;
import io.streaminfer.codec.Codec;
import io.streaminfer.pipeline.Incoming;
import io.streaminfer.pipeline.Outcome;
import io.streaminfer.pipeline.Pipeline;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOffset;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;
import reactor.util.retry.Retry;

/**
 * Connects the {@link Pipeline} to Kafka.
 *
 * <p><b>Delivery is at-least-once.</b> An input offset is acknowledged only after every output record for
 * its batch has been acknowledged by the broker. If the process dies in between, the batch is read again
 * and its results are produced again; downstream consumers should treat the request id as the dedupe key.
 * Producer idempotence removes duplicates caused by retries inside one run.
 */
public final class KafkaRunner {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaRunner.class);

    private KafkaRunner() {}

    /** Starts consuming. Dispose the result to stop. Broker errors are retried with backoff. */
    public static Disposable start(Config config, Pipeline pipeline) {
        return Flux.defer(() -> run(config, pipeline))
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofSeconds(30))
                        .doBeforeRetry(signal -> LOG.warn("pipeline failed, restarting: {}", signal.failure().toString())))
                .subscribe(ignored -> {}, error -> LOG.error("pipeline stopped", error));
    }

    private static Flux<Void> run(Config config, Pipeline pipeline) {
        ReceiverOptions<String, byte[]> receiverOptions = ReceiverOptions.<String, byte[]>create(consumerProps(config))
                .subscription(List.of(config.inTopic()))
                .commitInterval(Duration.ofMillis(200))
                .commitBatchSize(0);
        KafkaSender<String, byte[]> sender = KafkaSender.create(SenderOptions.<String, byte[]>create(producerProps(config)));

        Flux<Incoming<ReceiverOffset>> incoming = KafkaReceiver.create(receiverOptions)
                .receive()
                .map(record -> new Incoming<>(record.receiverOffset(), record.key(), record.value(), System.nanoTime()));

        LOG.info("consuming {} as group {}, writing {} and {}", config.inTopic(), config.groupId(), config.outTopic(), config.dlqTopic());
        return pipeline.processBatches(incoming)
                .concatMap(batch -> sender.send(Flux.fromIterable(records(config, batch)))
                        .then(reactor.core.publisher.Mono.fromRunnable(() -> batch.forEach(o -> o.token().acknowledge()))))
                .doFinally(signal -> sender.close())
                .thenMany(Flux.empty());
    }

    private static List<SenderRecord<String, byte[], ReceiverOffset>> records(Config config, List<Outcome<ReceiverOffset>> batch) {
        List<SenderRecord<String, byte[], ReceiverOffset>> out = new ArrayList<>(batch.size());
        for (Outcome<ReceiverOffset> outcome : batch) {
            ProducerRecord<String, byte[]> record = switch (outcome) {
                case Outcome.Predicted<ReceiverOffset> p ->
                        new ProducerRecord<>(config.outTopic(), p.key(), Codec.encode(p.prediction()));
                case Outcome.Rejected<ReceiverOffset> r ->
                        new ProducerRecord<>(config.dlqTopic(), r.key(), Codec.encodeRejection(r.reason(), r.payload()));
            };
            out.add(SenderRecord.create(record, outcome.token()));
        }
        return out;
    }

    static Map<String, Object> consumerProps(Config config) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap(),
                ConsumerConfig.GROUP_ID_CONFIG, config.groupId(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, config.maxBatch() * config.concurrency() * 2);
    }

    static Map<String, Object> producerProps(Config config) {
        return Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.LINGER_MS_CONFIG, 5);
    }
}
