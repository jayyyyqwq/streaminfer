package io.streaminfer.pipeline;

import io.streaminfer.codec.Codec;
import io.streaminfer.codec.DecodeException;
import io.streaminfer.engine.Model;
import io.streaminfer.engine.ModelException;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.model.InferenceRequest;
import io.streaminfer.model.Prediction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * Turns a stream of raw messages into a stream of outcomes, scoring them in micro-batches.
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li><b>Order.</b> Outcomes come out in the order messages went in, even when several batches are
 *       being scored at once. A source can therefore acknowledge them in order, which is what makes
 *       at-least-once delivery safe.
 *   <li><b>Backpressure.</b> At most {@code maxBatch * (concurrency + 1)} messages are requested from
 *       upstream, so a slow model slows the source instead of filling memory.
 *   <li><b>No poison pills.</b> A message that cannot be decoded, or that makes the model fail, becomes a
 *       {@link Outcome.Rejected}; it never fails the stream or its batch neighbours.
 * </ul>
 */
public final class Pipeline implements AutoCloseable {

    /** Batching limits. A batch is released when it is full or when {@code maxWait} has passed. */
    public record Settings(int maxBatch, Duration maxWait, int concurrency) {
        public Settings {
            if (maxBatch < 1 || concurrency < 1) {
                throw new IllegalArgumentException("maxBatch and concurrency must be at least 1");
            }
            Objects.requireNonNull(maxWait, "maxWait");
            if (maxBatch > 1 && (maxWait.isNegative() || maxWait.isZero())) {
                throw new IllegalArgumentException("maxWait must be positive when maxBatch > 1");
            }
        }
    }

    private sealed interface Slot<A> {
        Incoming<A> incoming();

        record Valid<A>(Incoming<A> incoming, InferenceRequest request) implements Slot<A> {}

        record Invalid<A>(Incoming<A> incoming, String reason) implements Slot<A> {}
    }

    private final Model model;
    private final Settings settings;
    private final Metrics metrics;
    private final Scheduler inferenceScheduler;

    public Pipeline(Model model, Settings settings, Metrics metrics) {
        this.model = Objects.requireNonNull(model, "model");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.inferenceScheduler = Schedulers.newParallel("streaminfer-infer", settings.concurrency(), true);
    }

    /** Like {@link #process} but keeps the batch boundaries, so a sink can acknowledge a batch at a time. */
    public <A> Flux<List<Outcome<A>>> processBatches(Flux<Incoming<A>> source) {
        Flux<Slot<A>> slots = source.map(this::decode);
        Flux<List<Slot<A>>> batches = settings.maxBatch() == 1
                ? slots.map(List::of)
                : slots.bufferTimeout(settings.maxBatch(), settings.maxWait(), true);
        return batches.flatMapSequential(
                batch -> Mono.fromCallable(() -> score(batch)).subscribeOn(inferenceScheduler),
                settings.concurrency(),
                1);
    }

    public <A> Flux<Outcome<A>> process(Flux<Incoming<A>> source) {
        return processBatches(source).concatMapIterable(batch -> batch);
    }

    private <A> Slot<A> decode(Incoming<A> incoming) {
        try {
            return new Slot.Valid<>(incoming, Codec.decode(incoming.payload(), model.inputSize()));
        } catch (DecodeException e) {
            return new Slot.Invalid<>(incoming, e.getMessage());
        }
    }

    private <A> List<Outcome<A>> score(List<Slot<A>> batch) {
        List<Slot.Valid<A>> valid = new ArrayList<>(batch.size());
        for (Slot<A> slot : batch) {
            if (slot instanceof Slot.Valid<A> v) {
                valid.add(v);
            }
        }
        List<Prediction> predictions = valid.isEmpty() ? List.of() : predictAll(valid);

        List<Outcome<A>> outcomes = new ArrayList<>(batch.size());
        int next = 0;
        for (Slot<A> slot : batch) {
            Incoming<A> in = slot.incoming();
            long latency = System.nanoTime() - in.arrivedNanos();
            switch (slot) {
                case Slot.Invalid<A> invalid -> {
                    metrics.rejectedAtDecode(latency);
                    outcomes.add(new Outcome.Rejected<>(in.token(), in.key(), in.arrivedNanos(), in.payload(), invalid.reason()));
                }
                case Slot.Valid<A> ignored -> {
                    Prediction prediction = predictions.get(next++);
                    if (prediction == null) {
                        metrics.rejectedAtInference(latency);
                        outcomes.add(new Outcome.Rejected<>(
                                in.token(), in.key(), in.arrivedNanos(), in.payload(), "model failed on this input"));
                    } else {
                        metrics.predicted(latency);
                        outcomes.add(new Outcome.Predicted<>(in.token(), in.key(), in.arrivedNanos(), prediction));
                    }
                }
            }
        }
        return outcomes;
    }

    /** One prediction per valid slot, in order; {@code null} for a request the model could not score. */
    private <A> List<Prediction> predictAll(List<Slot.Valid<A>> valid) {
        float[][] rows = new float[valid.size()][];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = valid.get(i).request().features();
        }

        long start = System.nanoTime();
        try {
            float[][] probabilities = model.infer(rows);
            metrics.batch(rows.length, System.nanoTime() - start);
            List<Prediction> out = new ArrayList<>(rows.length);
            for (int i = 0; i < rows.length; i++) {
                out.add(Prediction.fromProbabilities(valid.get(i).request().id(), probabilities[i]));
            }
            return out;
        } catch (ModelException | RuntimeException batchFailure) {
            // One bad row can sink a whole batch. Retry one at a time to find it.
            metrics.batchFallback();
            List<Prediction> out = new ArrayList<>(rows.length);
            for (int i = 0; i < rows.length; i++) {
                try {
                    float[] single = model.infer(new float[][] {rows[i]})[0];
                    out.add(Prediction.fromProbabilities(valid.get(i).request().id(), single));
                } catch (ModelException | RuntimeException itemFailure) {
                    out.add(null);
                }
            }
            return out;
        }
    }

    @Override
    public void close() {
        inferenceScheduler.dispose();
    }
}
