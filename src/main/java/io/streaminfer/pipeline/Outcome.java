package io.streaminfer.pipeline;

import io.streaminfer.model.Prediction;

/** What became of one incoming message: it was scored, or it was rejected with a reason. */
public sealed interface Outcome<A> {

    A token();

    String key();

    long arrivedNanos();

    record Predicted<A>(A token, String key, long arrivedNanos, Prediction prediction) implements Outcome<A> {}

    /** A message that cannot be scored. It belongs on the dead-letter topic, not in the bin. */
    record Rejected<A>(A token, String key, long arrivedNanos, byte[] payload, String reason)
            implements Outcome<A> {}
}
