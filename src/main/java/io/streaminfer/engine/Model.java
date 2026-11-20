package io.streaminfer.engine;

/** A classifier that scores a whole batch in one call. Implementations must be thread safe. */
public interface Model extends AutoCloseable {

    /** Number of features each row must have. */
    int inputSize();

    /** Number of classes in each returned probability row. */
    int classes();

    /** Scores {@code batch} (rows of {@link #inputSize()} features) and returns one probability row each. */
    float[][] infer(float[][] batch) throws ModelException;

    @Override
    default void close() {}
}
