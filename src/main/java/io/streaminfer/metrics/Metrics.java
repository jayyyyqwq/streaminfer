package io.streaminfer.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Everything the pipeline reports, exposed in the Prometheus text format. */
public final class Metrics {

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final DistributionSummary batchSize;
    private final Timer inference;
    private final Timer latency;
    private final Counter predictions;
    private final Counter rejectedDecode;
    private final Counter rejectedInference;
    private final Counter fallbacks;

    public Metrics() {
        batchSize = DistributionSummary.builder("streaminfer.batch.size")
                .description("Requests scored together in one model call")
                .serviceLevelObjectives(1, 2, 4, 8, 16, 32, 64, 128)
                .register(registry);
        inference = Timer.builder("streaminfer.inference")
                .description("Time spent inside the model per batch")
                .serviceLevelObjectives(ms(1), ms(2), ms(5), ms(10), ms(25), ms(50), ms(100), ms(250))
                .register(registry);
        latency = Timer.builder("streaminfer.latency")
                .description("Time from a request arriving to its result being ready")
                .serviceLevelObjectives(ms(1), ms(5), ms(10), ms(25), ms(50), ms(100), ms(250), ms(500), ms(1000))
                .register(registry);
        predictions = Counter.builder("streaminfer.predictions").register(registry);
        rejectedDecode = Counter.builder("streaminfer.rejected").tag("kind", "decode").register(registry);
        rejectedInference = Counter.builder("streaminfer.rejected").tag("kind", "inference").register(registry);
        fallbacks = Counter.builder("streaminfer.batch.fallbacks")
                .description("Batches that failed and were retried one request at a time")
                .register(registry);
    }

    private static Duration ms(long millis) {
        return Duration.ofMillis(millis);
    }

    public void batch(int size, long inferenceNanos) {
        batchSize.record(size);
        inference.record(inferenceNanos, TimeUnit.NANOSECONDS);
    }

    public void predicted(long latencyNanos) {
        predictions.increment();
        latency.record(latencyNanos, TimeUnit.NANOSECONDS);
    }

    public void rejectedAtDecode(long latencyNanos) {
        rejectedDecode.increment();
        latency.record(latencyNanos, TimeUnit.NANOSECONDS);
    }

    public void rejectedAtInference(long latencyNanos) {
        rejectedInference.increment();
        latency.record(latencyNanos, TimeUnit.NANOSECONDS);
    }

    public void batchFallback() {
        fallbacks.increment();
    }

    public double meanBatchSize() {
        return batchSize.mean();
    }

    public double predictionCount() {
        return predictions.count();
    }

    public double rejectedCount() {
        return rejectedDecode.count() + rejectedInference.count();
    }

    public double fallbackCount() {
        return fallbacks.count();
    }

    /** The current metrics in Prometheus text exposition format. */
    public String scrape() {
        return registry.scrape();
    }
}
