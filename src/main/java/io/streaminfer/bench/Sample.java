package io.streaminfer.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.streaminfer.codec.Codec;
import java.io.IOException;
import java.io.InputStream;

/** Held-out digits bundled with the jar: feature vectors, their true labels and ready-made JSON requests. */
public record Sample(float[][] features, int[] labels, byte[][] requests) {

    public static Sample load() {
        try (InputStream in = Sample.class.getResourceAsStream("/models/digits-sample.json")) {
            if (in == null) {
                throw new IllegalStateException("digits-sample.json is missing from the jar");
            }
            JsonNode root = new ObjectMapper().readTree(in);
            int n = root.get("features").size();
            float[][] features = new float[n][];
            int[] labels = new int[n];
            byte[][] requests = new byte[n][];
            for (int i = 0; i < n; i++) {
                JsonNode row = root.get("features").get(i);
                features[i] = new float[row.size()];
                for (int j = 0; j < row.size(); j++) {
                    features[i][j] = row.get(j).floatValue();
                }
                labels[i] = root.get("labels").get(i).asInt();
                requests[i] = Codec.encodeRequest("req-" + i, features[i]);
            }
            return new Sample(features, labels, requests);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read the bundled sample", e);
        }
    }

    public int size() {
        return features.length;
    }
}
