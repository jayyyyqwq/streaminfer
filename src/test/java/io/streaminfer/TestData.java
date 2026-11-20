package io.streaminfer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;

/** The vectors and scikit-learn predictions written by tools/make_model.py. */
record TestData(float[][] features, int[] labels, float[][] probabilities) {

    static TestData load() {
        try (InputStream in = TestData.class.getResourceAsStream("/digits-expected.json")) {
            JsonNode root = new ObjectMapper().readTree(in);
            int n = root.get("features").size();
            float[][] features = new float[n][];
            float[][] probabilities = new float[n][];
            int[] labels = new int[n];
            for (int i = 0; i < n; i++) {
                features[i] = floats(root.get("features").get(i));
                probabilities[i] = floats(root.get("probabilities").get(i));
                labels[i] = root.get("labels").get(i).asInt();
            }
            return new TestData(features, labels, probabilities);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static float[] floats(JsonNode array) {
        float[] out = new float[array.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = array.get(i).floatValue();
        }
        return out;
    }
}
