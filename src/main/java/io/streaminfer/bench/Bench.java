package io.streaminfer.bench;

import io.streaminfer.engine.Model;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.pipeline.Incoming;
import io.streaminfer.pipeline.Outcome;
import io.streaminfer.pipeline.Pipeline;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;

/**
 * Measures what micro-batching buys.
 *
 * <p>Both modes push the same JSON requests through the same pipeline and model. "Naive" is a batch size of
 * one, which is how a plain consumer calls a model: one request, one call.
 *
 * <ul>
 *   <li><b>closed loop</b> offers requests as fast as the pipeline will take them, to find maximum
 *       throughput.
 *   <li><b>open loop</b> offers a fixed rate, whatever the pipeline is doing, and measures how long each
 *       request waited. This is what real traffic does, and it shows queueing delay once a configuration
 *       can no longer keep up.
 * </ul>
 */
public final class Bench {

    /** Result of one run. Latency is arrival to result ready, in milliseconds. */
    public record Result(
            String label,
            int requests,
            double seconds,
            double throughput,
            double p50Ms,
            double p99Ms,
            double maxMs,
            double meanBatch,
            double accuracy) {}

    private Bench() {}

    public static Result closedLoop(Model model, Sample sample, String label, Pipeline.Settings settings, int requests) {
        // Stamped when the pipeline asks for the request, so only time inside the pipeline is measured.
        Flux<Incoming<Integer>> source = Flux.range(0, requests).map(i -> request(sample, i));
        return run(model, sample, label, settings, requests, source);
    }

    public static Result openLoop(Model model, Sample sample, String label, Pipeline.Settings settings, int ratePerSecond, Duration duration) {
        final long tickMillis = 5;
        int perTick = Math.max(1, (int) (ratePerSecond * tickMillis / 1000));
        int total = (int) (ratePerSecond * duration.toMillis() / 1000);
        AtomicInteger issued = new AtomicInteger();
        // Requests are created, and stamped, on the timer thread at the moment they "arrive". The buffer after
        // that stands in for the network: if the pipeline falls behind, the backlog's wait shows up as latency.
        Flux<Incoming<Integer>> source = Flux.interval(Duration.ofMillis(tickMillis))
                .map(tick -> {
                    int from = issued.get();
                    int to = Math.min(total, from + perTick);
                    issued.set(to);
                    List<Incoming<Integer>> burst = new ArrayList<>(to - from);
                    for (int i = from; i < to; i++) {
                        burst.add(request(sample, i));
                    }
                    return burst;
                })
                .onBackpressureBuffer()
                .concatMapIterable(burst -> burst)
                .take(total);
        return run(model, sample, label, settings, total, source);
    }

    private static Incoming<Integer> request(Sample sample, int i) {
        return new Incoming<>(i, null, sample.requests()[i % sample.size()], System.nanoTime());
    }

    private static Result run(Model model, Sample sample, String label, Pipeline.Settings settings, int expected, Flux<Incoming<Integer>> source) {
        Metrics metrics = new Metrics();
        long[] latencies = new long[Math.max(expected, 1)];
        int[] correct = {0};
        int[] seen = {0};
        long started = System.nanoTime();
        try (Pipeline pipeline = new Pipeline(model, settings, metrics)) {
            pipeline.process(source).doOnNext(outcome -> {
                if (seen[0] < latencies.length) {
                    latencies[seen[0]] = System.nanoTime() - outcome.arrivedNanos();
                }
                seen[0]++;
                if (outcome instanceof Outcome.Predicted<Integer> p
                        && p.prediction().label() == sample.labels()[p.token() % sample.size()]) {
                    correct[0]++;
                }
            }).blockLast();
        }
        double seconds = (System.nanoTime() - started) / 1e9;
        int n = Math.min(seen[0], latencies.length);
        long[] sorted = Arrays.copyOf(latencies, n);
        Arrays.sort(sorted);
        return new Result(
                label,
                seen[0],
                seconds,
                seen[0] / seconds,
                percentile(sorted, 0.50),
                percentile(sorted, 0.99),
                n == 0 ? 0 : sorted[n - 1] / 1e6,
                metrics.meanBatchSize(),
                seen[0] == 0 ? 0 : (double) correct[0] / seen[0]);
    }

    private static double percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int index = (int) Math.min(sorted.length - 1, Math.ceil(p * sorted.length) - 1);
        return sorted[Math.max(index, 0)] / 1e6;
    }

    public static String header() {
        return String.format("%-26s %9s %12s %9s %9s %9s %7s %9s", "configuration", "requests", "throughput/s", "p50 ms", "p99 ms", "max ms", "batch", "accuracy");
    }

    public static String row(Result r) {
        return String.format(
                "%-26s %9d %12.0f %9.2f %9.2f %9.2f %7.1f %8.1f%%",
                r.label(), r.requests(), r.throughput(), r.p50Ms(), r.p99Ms(), r.maxMs(), r.meanBatch(), 100 * r.accuracy());
    }
}
