package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.streaminfer.codec.Codec;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.pipeline.Incoming;
import io.streaminfer.pipeline.Outcome;
import io.streaminfer.pipeline.Pipeline;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

class PipelineTest {

    private static final Duration LONG = Duration.ofSeconds(10);

    private static Incoming<Integer> message(int token, float[] row) {
        return new Incoming<>(token, "k" + token, Codec.encodeRequest("id" + token, row), System.nanoTime());
    }

    private static Incoming<Integer> raw(int token, String payload) {
        return new Incoming<>(token, "k" + token, payload.getBytes(StandardCharsets.UTF_8), System.nanoTime());
    }

    private static Pipeline pipeline(FakeModel model, Metrics metrics, int maxBatch, int waitMs, int concurrency) {
        return new Pipeline(model, new Pipeline.Settings(maxBatch, Duration.ofMillis(waitMs), concurrency), metrics);
    }

    @Test
    void batchesAreFilledToTheMaximumBeforeTheyAreReleased() {
        var model = new FakeModel();
        try (var pipeline = pipeline(model, new Metrics(), 4, 5_000, 1)) {
            var outcomes = pipeline.process(Flux.range(0, 10).map(i -> message(i, FakeModel.row(i)))).collectList().block(LONG);
            assertEquals(10, outcomes.size());
        }
        assertEquals(List.of(4, 4, 2), model.batchSizes());
    }

    @Test
    void aPartialBatchIsReleasedWhenMaxWaitPasses() {
        var source = Sinks.many().unicast().<Incoming<Integer>>onBackpressureBuffer();
        try (var pipeline = pipeline(new FakeModel(), new Metrics(), 100, 40, 1)) {
            long start = System.nanoTime();
            StepVerifier.create(pipeline.process(source.asFlux()))
                    .then(() -> source.tryEmitNext(message(0, FakeModel.row(1))))
                    .expectNextCount(1)
                    .thenCancel()
                    .verify(LONG);
            assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() < 5_000, "should not wait for a full batch");
        }
    }

    @Test
    void outcomesKeepInputOrderEvenWhenLaterBatchesFinishFirst() {
        var calls = new AtomicInteger();
        var model = new FakeModel(size -> {
            if (calls.getAndIncrement() == 0) {
                sleep(300); // the first batch is the slowest
            }
        });
        try (var pipeline = pipeline(model, new Metrics(), 2, 5, 3)) {
            var tokens = pipeline.process(Flux.range(0, 12).map(i -> message(i, FakeModel.row(i))))
                    .map(Outcome::token)
                    .collectList()
                    .block(LONG);
            assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), tokens);
        }
    }

    @Test
    void undecodableMessagesAreRejectedInPlaceAndTheRestAreScored() {
        try (var pipeline = pipeline(new FakeModel(), new Metrics(), 8, 20, 1)) {
            List<Outcome<Integer>> outcomes = pipeline.process(Flux.just(
                            message(0, FakeModel.row(1)),
                            raw(1, "this is not json"),
                            raw(2, "{\"id\":\"x\",\"features\":[1,2]}"),
                            message(3, FakeModel.row(2))))
                    .collectList()
                    .block(LONG);

            assertEquals(4, outcomes.size());
            assertInstanceOf(Outcome.Predicted.class, outcomes.get(0));
            var notJson = assertInstanceOf(Outcome.Rejected.class, outcomes.get(1));
            assertEquals("not valid JSON", notJson.reason());
            var tooShort = assertInstanceOf(Outcome.Rejected.class, outcomes.get(2));
            assertEquals("expected 4 features, got 2", tooShort.reason());
            assertEquals("this is not json", new String(notJson.payload(), StandardCharsets.UTF_8));
            var last = assertInstanceOf(Outcome.Predicted.class, outcomes.get(3));
            assertEquals(2, ((Outcome.Predicted<?>) last).prediction().label());
        }
    }

    @Test
    void aPoisonInputOnlyRejectsItself() {
        var model = new FakeModel();
        var metrics = new Metrics();
        try (var pipeline = pipeline(model, metrics, 4, 5_000, 1)) {
            var outcomes = pipeline.process(Flux.just(
                            message(0, FakeModel.row(0)),
                            message(1, FakeModel.poison()),
                            message(2, FakeModel.row(1)),
                            message(3, FakeModel.row(2))))
                    .collectList()
                    .block(LONG);

            assertEquals(3, outcomes.stream().filter(o -> o instanceof Outcome.Predicted).count());
            var rejected = assertInstanceOf(Outcome.Rejected.class, outcomes.get(1));
            assertEquals("model failed on this input", rejected.reason());
        }
        assertEquals(1, metrics.fallbackCount());
        assertEquals(3, metrics.predictionCount());
        assertEquals(1, metrics.rejectedCount());
        // one failed batch call, then each of the four rows on its own
        assertEquals(List.of(4, 1, 1, 1, 1), model.batchSizes());
    }

    @Test
    void aBurstOfPoisonDoesNotStopTheStream() {
        try (var pipeline = pipeline(new FakeModel(), new Metrics(), 8, 20, 2)) {
            var outcomes = pipeline.process(Flux.range(0, 200).map(i -> message(i, i % 5 == 0 ? FakeModel.poison() : FakeModel.row(i))))
                    .collectList()
                    .block(LONG);
            assertEquals(200, outcomes.size());
            assertEquals(40, outcomes.stream().filter(o -> o instanceof Outcome.Rejected).count());
        }
    }

    @Test
    void aSlowModelSlowsTheSourceInsteadOfFillingMemory() throws InterruptedException {
        var pulled = new AtomicInteger();
        var model = new FakeModel(size -> sleep(40));
        try (var pipeline = pipeline(model, new Metrics(), 8, 5, 2)) {
            Flux<Incoming<Integer>> source = Flux.range(0, 1_000_000).doOnNext(i -> pulled.incrementAndGet()).map(i -> message(i, FakeModel.row(i)));
            var subscriber = new BaseSubscriber<Outcome<Integer>>() {
                @Override
                protected void hookOnSubscribe(Subscription subscription) {
                    subscription.request(1); // a consumer that has asked for one result and then stops
                }
            };
            pipeline.process(source).subscribe(subscriber);
            Thread.sleep(600);
            subscriber.dispose();
        }
        assertTrue(pulled.get() < 300, "pulled " + pulled.get() + " of 1,000,000 with almost no demand");
    }

    @Test
    void metricsCountWhatHappened() {
        var metrics = new Metrics();
        try (var pipeline = pipeline(new FakeModel(), metrics, 8, 20, 1)) {
            pipeline.process(Flux.just(message(0, FakeModel.row(0)), raw(1, "{}"), message(2, FakeModel.row(1)))).blockLast(LONG);
        }
        assertEquals(2, metrics.predictionCount());
        assertEquals(1, metrics.rejectedCount());
        assertTrue(metrics.meanBatchSize() >= 1);
    }

    @Test
    void settingsAreValidated() {
        assertThrows(IllegalArgumentException.class, () -> new Pipeline.Settings(0, Duration.ofMillis(5), 1));
        assertThrows(IllegalArgumentException.class, () -> new Pipeline.Settings(8, Duration.ofMillis(5), 0));
        assertThrows(IllegalArgumentException.class, () -> new Pipeline.Settings(8, Duration.ZERO, 1));
        new Pipeline.Settings(1, Duration.ZERO, 1); // batch size 1 needs no wait
    }

    @Test
    void batchSizeOneScoresEachRequestAlone() {
        var model = new FakeModel();
        try (var pipeline = pipeline(model, new Metrics(), 1, 0, 1)) {
            pipeline.process(Flux.range(0, 5).map(i -> message(i, FakeModel.row(i)))).blockLast(LONG);
        }
        assertEquals(Collections.nCopies(5, 1), new ArrayList<>(model.batchSizes()));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
