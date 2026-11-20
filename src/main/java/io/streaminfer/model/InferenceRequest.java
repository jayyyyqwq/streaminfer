package io.streaminfer.model;

import java.util.Objects;

/** One thing to classify: an id chosen by the caller and its feature vector. */
public record InferenceRequest(String id, float[] features) {

    public InferenceRequest {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(features, "features");
        if (features.length == 0) {
            throw new IllegalArgumentException("features must not be empty");
        }
    }
}
