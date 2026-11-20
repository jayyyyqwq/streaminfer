package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.streaminfer.bench.Bench;
import io.streaminfer.bench.Sample;
import io.streaminfer.engine.OnnxModel;
import io.streaminfer.pipeline.Pipeline;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Small runs of the real benchmark code on the real model: it must measure honestly, not just run. */
class BenchTest {

    @Test
    void closedLoopScoresEveryRequestAndKeepsTheModelAccurate() throws Exception {
        var sample = Sample.load();
        try (var model = OnnxModel.loadBundled(1)) {
            var r = Bench.closedLoop(model, sample, "t", new Pipeline.Settings(16, Duration.ofMillis(2), 2), 1_500);
            assertEquals(1_500, r.requests());
            assertTrue(r.accuracy() > 0.9, "accuracy " + r.accuracy());
            assertTrue(r.throughput() > 0 && r.p99Ms() >= r.p50Ms() && r.maxMs() >= r.p99Ms());
            assertTrue(r.meanBatch() > 1, "mean batch " + r.meanBatch());
        }
    }

    @Test
    void naiveServingUsesBatchesOfOne() throws Exception {
        var sample = Sample.load();
        try (var model = OnnxModel.loadBundled(1)) {
            var r = Bench.closedLoop(model, sample, "naive", new Pipeline.Settings(1, Duration.ZERO, 1), 500);
            assertEquals(1.0, r.meanBatch(), 1e-9);
        }
    }

    @Test
    void openLoopIssuesTheRequestedNumberOfRequests() throws Exception {
        var sample = Sample.load();
        try (var model = OnnxModel.loadBundled(1)) {
            var r = Bench.openLoop(model, sample, "t", new Pipeline.Settings(8, Duration.ofMillis(2), 2), 1_000, Duration.ofSeconds(1));
            assertEquals(1_000, r.requests());
            assertTrue(r.accuracy() > 0.9);
            assertTrue(r.seconds() >= 0.9, "an open-loop run lasts about as long as it was asked to");
        }
    }
}
