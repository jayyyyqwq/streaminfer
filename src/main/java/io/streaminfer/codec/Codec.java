package io.streaminfer.codec;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.streaminfer.model.InferenceRequest;
import io.streaminfer.model.Prediction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * The JSON wire format.
 *
 * <pre>
 * in:   {"id": "r1", "features": [0.0, 3.0, ...]}
 * out:  {"id": "r1", "label": 7, "confidence": 0.98, "probabilities": [...]}
 * dlq:  {"reason": "...", "payload": "&lt;base64 of the original message&gt;"}
 * </pre>
 */
public final class Codec {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private Codec() {}

    /** Parses and validates a request. Throws {@link DecodeException} with a reason a human can act on. */
    public static InferenceRequest decode(byte[] payload, int expectedFeatures) {
        if (payload == null || payload.length == 0) {
            throw new DecodeException("empty message");
        }
        final JsonNode root;
        try {
            root = MAPPER.readTree(payload);
        } catch (java.io.IOException e) {
            throw new DecodeException("not valid JSON", e);
        }
        if (root == null || !root.isObject()) {
            throw new DecodeException("expected a JSON object");
        }
        JsonNode id = root.get("id");
        if (id == null || id.isNull() || !(id.isTextual() || id.isNumber())) {
            throw new DecodeException("missing or invalid \"id\"");
        }
        JsonNode features = root.get("features");
        if (features == null || !features.isArray()) {
            throw new DecodeException("missing \"features\" array");
        }
        if (features.size() != expectedFeatures) {
            throw new DecodeException(
                    "expected " + expectedFeatures + " features, got " + features.size());
        }
        float[] values = new float[features.size()];
        for (int i = 0; i < values.length; i++) {
            JsonNode value = features.get(i);
            if (!value.isNumber()) {
                throw new DecodeException("feature " + i + " is not a number");
            }
            float f = value.floatValue();
            if (!Float.isFinite(f)) {
                throw new DecodeException("feature " + i + " is not finite");
            }
            values[i] = f;
        }
        return new InferenceRequest(id.asText(), values);
    }

    public static byte[] encodeRequest(String id, float[] features) {
        ObjectNode node = MAPPER.createObjectNode().put("id", id);
        ArrayNode array = node.putArray("features");
        for (float f : features) {
            array.add(f);
        }
        return write(node);
    }

    public static byte[] encode(Prediction prediction) {
        ObjectNode node = MAPPER.createObjectNode()
                .put("id", prediction.id())
                .put("label", prediction.label())
                .put("confidence", prediction.confidence());
        ArrayNode probabilities = node.putArray("probabilities");
        for (float p : prediction.probabilities()) {
            probabilities.add(p);
        }
        return write(node);
    }

    public static byte[] encodeRejection(String reason, byte[] payload) {
        String original = payload == null ? "" : Base64.getEncoder().encodeToString(payload);
        return write(MAPPER.createObjectNode().put("reason", reason).put("payload", original));
    }

    /** Reads back a prediction; used by tools and tests. */
    public static Prediction decodePrediction(byte[] json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            float[] probabilities = new float[node.get("probabilities").size()];
            for (int i = 0; i < probabilities.length; i++) {
                probabilities[i] = node.get("probabilities").get(i).floatValue();
            }
            return new Prediction(
                    node.get("id").asText(), node.get("label").asInt(), node.get("confidence").floatValue(), probabilities);
        } catch (java.io.IOException e) {
            throw new DecodeException("not a prediction", e);
        }
    }

    public static String rejectionReason(byte[] json) {
        try {
            return MAPPER.readTree(json).get("reason").asText();
        } catch (java.io.IOException e) {
            throw new DecodeException("not a rejection", e);
        }
    }

    private static byte[] write(JsonNode node) {
        try {
            return MAPPER.writeValueAsBytes(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialise JSON", e);
        }
    }

    /** UTF-8 text of a payload, for logs. */
    public static String text(byte[] payload) {
        return payload == null ? "" : new String(payload, StandardCharsets.UTF_8);
    }
}
