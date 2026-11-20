package io.streaminfer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.streaminfer.codec.Codec;
import io.streaminfer.codec.DecodeException;
import io.streaminfer.model.Prediction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CodecTest {

    private static byte[] bytes(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void request_roundTrips() {
        var request = Codec.decode(Codec.encodeRequest("r1", new float[] {1f, 2.5f, -3f}), 3);
        assertEquals("r1", request.id());
        assertArrayEquals(new float[] {1f, 2.5f, -3f}, request.features());
    }

    @Test
    void numericIdIsAccepted() {
        assertEquals("42", Codec.decode(bytes("{\"id\":42,\"features\":[1,2]}"), 2).id());
    }

    static Stream<Arguments> badMessages() {
        return Stream.of(
                Arguments.of("", "empty message"),
                Arguments.of("not json", "not valid JSON"),
                Arguments.of("[1,2]", "expected a JSON object"),
                Arguments.of("{\"features\":[1,2]}", "missing or invalid \"id\""),
                Arguments.of("{\"id\":null,\"features\":[1,2]}", "missing or invalid \"id\""),
                Arguments.of("{\"id\":{\"a\":1},\"features\":[1,2]}", "missing or invalid \"id\""),
                Arguments.of("{\"id\":\"a\"}", "missing \"features\" array"),
                Arguments.of("{\"id\":\"a\",\"features\":\"1,2\"}", "missing \"features\" array"),
                Arguments.of("{\"id\":\"a\",\"features\":[1,2,3]}", "expected 2 features, got 3"),
                Arguments.of("{\"id\":\"a\",\"features\":[1,\"x\"]}", "feature 1 is not a number"),
                Arguments.of("{\"id\":\"a\",\"features\":[1,null]}", "feature 1 is not a number"),
                Arguments.of("{\"id\":\"a\",\"features\":[1,1e60]}", "feature 1 is not finite"));
    }

    @ParameterizedTest
    @MethodSource("badMessages")
    void badMessagesAreRejectedWithAReason(String payload, String reason) {
        var e = assertThrows(DecodeException.class, () -> Codec.decode(bytes(payload), 2));
        assertTrue(e.getMessage().contains(reason), () -> "got: " + e.getMessage());
    }

    @Test
    void nullPayloadIsRejected() {
        assertThrows(DecodeException.class, () -> Codec.decode(null, 2));
    }

    @Test
    void prediction_roundTrips() {
        var original = Prediction.fromProbabilities("p", new float[] {0.1f, 0.7f, 0.2f});
        var back = Codec.decodePrediction(Codec.encode(original));
        assertEquals("p", back.id());
        assertEquals(1, back.label());
        assertEquals(0.7f, back.confidence(), 1e-6);
        assertArrayEquals(original.probabilities(), back.probabilities(), 1e-6f);
    }

    @Test
    void rejection_carriesTheOriginalPayloadAndReason() {
        byte[] json = Codec.encodeRejection("bad", bytes("raw"));
        assertEquals("bad", Codec.rejectionReason(json));
        assertTrue(Codec.text(json).contains(Base64.getEncoder().encodeToString(bytes("raw"))));
    }

    @Test
    void fromProbabilities_picksTheLargestAndBreaksTiesToTheFirst() {
        assertEquals(2, Prediction.fromProbabilities("x", new float[] {0.2f, 0.3f, 0.5f}).label());
        assertEquals(0, Prediction.fromProbabilities("x", new float[] {0.5f, 0.5f}).label());
    }
}
