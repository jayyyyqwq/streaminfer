package io.streaminfer.engine;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * An ONNX classifier with one float input of shape [batch, features] and one
 * float output of shape [batch, classes].
 */
public final class OnnxModel implements Model {

    /** The model bundled in the jar, so the demo works with no files. */
    public static final String BUNDLED = "/models/digits-mlp.onnx";

    private final OrtEnvironment env = OrtEnvironment.getEnvironment();
    private final OrtSession session;
    private final String inputName;
    private final int inputSize;
    private final int classes;

    private OnnxModel(byte[] bytes, int intraOpThreads) throws ModelException {
        try {
            var options = new OrtSession.SessionOptions();
            options.setIntraOpNumThreads(intraOpThreads);
            this.session = env.createSession(bytes, options);
            if (session.getInputNames().size() != 1) {
                throw new ModelException("expected exactly one model input, found " + session.getInputNames());
            }
            this.inputName = session.getInputNames().iterator().next();
            this.inputSize = lastDimension(session.getInputInfo().get(inputName).getInfo(), "input");
            var outputName = session.getOutputNames().iterator().next();
            this.classes = lastDimension(session.getOutputInfo().get(outputName).getInfo(), "output");
        } catch (OrtException e) {
            throw new ModelException("cannot load ONNX model", e);
        }
    }

    public static OnnxModel load(Path path, int intraOpThreads) throws ModelException {
        try {
            return new OnnxModel(Files.readAllBytes(path), intraOpThreads);
        } catch (IOException e) {
            throw new ModelException("cannot read " + path, e);
        }
    }

    public static OnnxModel loadBundled(int intraOpThreads) throws ModelException {
        try (InputStream in = OnnxModel.class.getResourceAsStream(BUNDLED)) {
            if (in == null) {
                throw new ModelException("bundled model " + BUNDLED + " is missing from the jar");
            }
            return new OnnxModel(in.readAllBytes(), intraOpThreads);
        } catch (IOException e) {
            throw new ModelException("cannot read bundled model", e);
        }
    }

    private static int lastDimension(Object info, String what) throws ModelException {
        if (!(info instanceof TensorInfo tensor) || tensor.getShape().length != 2) {
            throw new ModelException("model " + what + " must be a 2-D tensor");
        }
        long dim = tensor.getShape()[1];
        if (dim <= 0) {
            throw new ModelException("model " + what + " must have a fixed second dimension");
        }
        return (int) dim;
    }

    @Override
    public int inputSize() {
        return inputSize;
    }

    @Override
    public int classes() {
        return classes;
    }

    @Override
    public float[][] infer(float[][] batch) throws ModelException {
        if (batch.length == 0) {
            return new float[0][];
        }
        for (float[] row : batch) {
            if (row.length != inputSize) {
                throw new ModelException("row has " + row.length + " features, model needs " + inputSize);
            }
        }
        try (OnnxTensor input = OnnxTensor.createTensor(env, batch);
                OrtSession.Result result = session.run(Map.of(inputName, input))) {
            return (float[][]) result.get(0).getValue();
        } catch (OrtException e) {
            throw new ModelException("inference failed", e);
        }
    }

    @Override
    public void close() {
        try {
            session.close();
        } catch (OrtException ignored) {
            // nothing useful to do while shutting down
        }
    }
}
