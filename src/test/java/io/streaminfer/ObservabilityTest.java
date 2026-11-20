package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.streaminfer.codec.Codec;
import io.streaminfer.metrics.Metrics;
import io.streaminfer.metrics.MetricsServer;
import io.streaminfer.pipeline.Incoming;
import io.streaminfer.pipeline.Pipeline;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

class ObservabilityTest {

    private static String get(int port, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    @Test
    void metricsEndpointServesThePrometheusFormatWithThePipelineSeries() throws Exception {
        var metrics = new Metrics();
        try (var pipeline = new Pipeline(new FakeModel(), new Pipeline.Settings(4, Duration.ofMillis(10), 1), metrics);
                var server = new MetricsServer(metrics, 0)) {
            pipeline.process(Flux.range(0, 6).map(i ->
                            new Incoming<>(i, null, Codec.encodeRequest("r" + i, FakeModel.row(i)), System.nanoTime())))
                    .blockLast(Duration.ofSeconds(10));

            String body = get(server.port(), "/metrics");
            for (String series : new String[] {
                "streaminfer_predictions_total 6.0",
                "streaminfer_batch_size_count",
                "streaminfer_inference_seconds_count",
                "streaminfer_latency_seconds_bucket",
                "streaminfer_rejected_total{kind=\"decode\"} 0.0",
                "streaminfer_batch_fallbacks_total 0.0"
            }) {
                assertTrue(body.contains(series), () -> "missing " + series + " in:\n" + body);
            }
            assertEquals("ok", get(server.port(), "/healthz"));
        }
    }
}
