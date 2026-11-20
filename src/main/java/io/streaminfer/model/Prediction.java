package io.streaminfer.model;

/** The model's answer for one request: the winning class and the full distribution. */
public record Prediction(String id, int label, float confidence, float[] probabilities) {

    /** Builds a prediction from a probability vector by taking its arg-max. */
    public static Prediction fromProbabilities(String id, float[] probabilities) {
        int best = 0;
        for (int i = 1; i < probabilities.length; i++) {
            if (probabilities[i] > probabilities[best]) {
                best = i;
            }
        }
        return new Prediction(id, best, probabilities[best], probabilities);
    }
}
