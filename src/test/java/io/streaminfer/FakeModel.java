package io.streaminfer;

import io.streaminfer.engine.Model;
import io.streaminfer.engine.ModelException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntConsumer;

/**
 * A model with no weights: class = feature 0 mod 3. Feature 1 below zero makes the call fail, which stands in
 * for a poison input.
 */
final class FakeModel implements Model {

    static final int WIDTH = 4;

    private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    private final IntConsumer beforeCall;

    FakeModel() {
        this(size -> {});
    }

    /** {@code beforeCall} runs with the batch size before scoring, to inject delays. */
    FakeModel(IntConsumer beforeCall) {
        this.beforeCall = beforeCall;
    }

    @Override
    public int inputSize() {
        return WIDTH;
    }

    @Override
    public int classes() {
        return 3;
    }

    @Override
    public float[][] infer(float[][] batch) throws ModelException {
        batchSizes.add(batch.length);
        beforeCall.accept(batch.length);
        float[][] out = new float[batch.length][3];
        for (int i = 0; i < batch.length; i++) {
            if (batch[i][1] < 0) {
                throw new ModelException("poison input");
            }
            out[i][((int) batch[i][0]) % 3] = 1f;
        }
        return out;
    }

    List<Integer> batchSizes() {
        return List.copyOf(batchSizes);
    }

    static float[] row(int cls) {
        return new float[] {cls, 0f, 0f, 0f};
    }

    static float[] poison() {
        return new float[] {0f, -1f, 0f, 0f};
    }
}
