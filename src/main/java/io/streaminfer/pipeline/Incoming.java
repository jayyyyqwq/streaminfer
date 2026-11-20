package io.streaminfer.pipeline;

/**
 * A raw message entering the pipeline.
 *
 * @param token opaque handle the source needs back to acknowledge this message (a Kafka offset, say)
 * @param key optional routing key, carried through to the output
 * @param payload the message body
 * @param arrivedNanos {@link System#nanoTime()} when it arrived, for end-to-end latency
 */
public record Incoming<A>(A token, String key, byte[] payload, long arrivedNanos) {}
