# StreamInfer

Reactive Kafka inference middleware for Java 21. StreamInfer batches feature vectors, scores them with ONNX Runtime, and publishes predictions or dead letters with at-least-once delivery.

**4.86× throughput in a local inference benchmark.** Batches of 32 increased throughput from 29,116 to 141,440 requests/s at 97.2% accuracy in both runs. p99 latency rose from 0.18 to 1.46 ms. [Benchmark](#benchmark)

## Quickstart

Run from the repository root with JDK 21. The first build downloads Maven and dependencies. The demo uses the bundled model and test vectors and runs without a broker.

**Windows PowerShell**

```powershell
.\mvnw.cmd -B verify
java -jar target/streaminfer.jar demo
```

**Linux or macOS**

```bash
bash mvnw -B verify
java -jar target/streaminfer.jar demo
```

## Architecture

```mermaid
sequenceDiagram
    participant K as Kafka
    participant S as StreamInfer
    participant M as ONNX Runtime
    K->>S: Read from features
    S->>S: Validate and group by size or timeout
    S->>M: Score valid rows in one call
    alt Batch scores successfully
        M-->>S: Predictions
    else Batch inference fails
        M-->>S: Inference error
        S->>M: Retry valid rows individually
    end
    S->>K: Publish predictions and rejected rows
    K-->>S: Acknowledge every output in the batch
    S->>S: Acknowledge input offsets
    S->>K: Commit acknowledged offsets periodically
```

- **Batching and order.** A batch flushes when it fills or the wait timer expires. Reactor applies backpressure and emits scored batches in input order even when inference runs concurrently. Kafka ordering is scoped to each partition.
- **Failures.** Invalid JSON or feature vectors go to the dead-letter topic. If a model call fails for a batch, each valid row is retried individually. Dead letters include the failure reason and the original message as Base64.
- **Delivery.** Input offsets become eligible for commit after the broker acknowledges all outputs for that batch. A crash between publish and commit can replay predictions. Use the request ID to deduplicate downstream.
- **Model contract.** Each input is JSON with an `id` and a numeric `features` array. Predictions contain `id`, `label`, `confidence`, and `probabilities`. Custom ONNX models use one float input shaped `[batch, features]` and one float probability output shaped `[batch, classes]`.

## Kafka demo

With Docker and Compose running, start the single-broker demo and send the bundled digits. The stack includes Prometheus and Grafana.

```sh
docker compose up -d --build
docker compose --profile demo run --rm producer
```

Open the [Grafana dashboard](http://localhost:3000) or inspect the [metrics endpoint](http://localhost:9400/metrics). Prometheus tracks prediction and rejection counts, batch sizes, inference time, and time from input arrival to result. Run `docker compose down` when finished.

For an existing development broker on port 29092 with the three demo topics:

```sh
java -jar target/streaminfer.jar run --bootstrap localhost:29092 --in features --out predictions --dlq predictions.dlq --group streaminfer-workers --max-batch 32 --max-wait-ms 5 --concurrency 2
```

See [Config.java](src/main/java/io/streaminfer/Config.java) for environment settings.

## Benchmark

`java -Xmx256m -jar target/streaminfer.jar demo` runs the in-process comparison below. It uses Java 21 on Windows, 20,000 requests per configuration, bundled held-out digits, and ONNX Runtime with one thread per call. Timings cover the in-process pipeline and exclude Kafka transport.

| Mode | Requests/s | p50 | p99 | Accuracy |
| --- | ---: | ---: | ---: | ---: |
| One request per call | 29,116 | 0.06 ms | 0.18 ms | 97.2% |
| Batches up to 32 | 141,440 | 0.62 ms | 1.46 ms | 97.2% |

Batching trades per-request latency for throughput. At lower arrival rates, requests can wait for the batch timer. Run `java -Xmx256m -jar target/streaminfer.jar bench` to compare more batch sizes and fixed arrival rates.

## Validation and scope

- The 45-test suite covers request validation, ONNX predictions, batch timeout and ordering, metrics, and an embedded Kafka run that exercises dead letters and consumer restart.
- [GitHub Actions](.github/workflows/ci.yml) defines Linux verification and a Compose smoke test for predictions, dead letters, metrics, and Grafana health. The Compose scenario awaits its first hosted run.
- The service loads one model at startup. Kafka delivery has been tested with a single broker. The demo stack is intended for local development.

## Source map

| Area | Entry point |
| --- | --- |
| Batching, backpressure, and inference fallback | [Pipeline.java](src/main/java/io/streaminfer/pipeline/Pipeline.java) |
| Kafka publishing and offset acknowledgement | [KafkaRunner.java](src/main/java/io/streaminfer/kafka/KafkaRunner.java) |
| ONNX adapter | [OnnxModel.java](src/main/java/io/streaminfer/engine/OnnxModel.java) |
| Benchmark workload | [Bench.java](src/main/java/io/streaminfer/bench/Bench.java) |
| Model training and test data export | [make_model.py](tools/make_model.py) |

The bundled MLP is trained on scikit-learn's digits dataset. The export script documents how to regenerate the ONNX model and evaluation fixtures.

[MIT License](LICENSE)
