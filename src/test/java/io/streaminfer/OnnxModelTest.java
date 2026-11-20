package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.streaminfer.engine.ModelException;
import io.streaminfer.engine.OnnxModel;
import io.streaminfer.model.Prediction;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class OnnxModelTest {

    private static OnnxModel model;
    private static TestData expected;

    @BeforeAll
    static void load() throws ModelException {
        model = OnnxModel.loadBundled(1);
        expected = TestData.load();
    }

    @AfterAll
    static void close() {
        model.close();
    }

    @Test
    void shapesAreReadFromTheModel() {
        assertEquals(64, model.inputSize());
        assertEquals(10, model.classes());
    }

    @Test
    void probabilitiesMatchScikitLearn() throws ModelException {
        float[][] got = model.infer(expected.features());
        assertEquals(expected.features().length, got.length);
        for (int i = 0; i < got.length; i++) {
            assertArrayEquals(expected.probabilities()[i], got[i], 1e-4f, "row " + i);
        }
    }

    @Test
    void predictedLabelsMatchScikitLearn() throws ModelException {
        float[][] got = model.infer(expected.features());
        for (int i = 0; i < got.length; i++) {
            assertEquals(expected.labels()[i], Prediction.fromProbabilities("x", got[i]).label(), "row " + i);
        }
    }

    @Test
    void batchingDoesNotChangeAnswers() throws ModelException {
        float[][] together = model.infer(expected.features());
        for (int i = 0; i < 5; i++) {
            assertArrayEquals(together[i], model.infer(new float[][] {expected.features()[i]})[0], 1e-5f);
        }
    }

    @Test
    void emptyBatchGivesEmptyResult() throws ModelException {
        assertEquals(0, model.infer(new float[0][]).length);
    }

    @Test
    void wrongWidthIsRejected() {
        assertThrows(ModelException.class, () -> model.infer(new float[][] {new float[3]}));
    }

    @Test
    void missingFileIsReportedAsAModelException() {
        assertThrows(ModelException.class, () -> OnnxModel.load(Path.of("does-not-exist.onnx"), 1));
    }
}
