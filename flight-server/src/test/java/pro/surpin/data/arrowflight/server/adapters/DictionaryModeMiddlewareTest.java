package pro.surpin.data.arrowflight.server.adapters;

import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks explicit result representation is validated and scoped to one request. */
@Tag("unit")
class DictionaryModeMiddlewareTest {
    /** Checks absent and explicit encoded requests preserve the default representation. */
    @Test
    void encodedIsTheDefault() {
        assertFalse(call().decodedDictionaries());
        assertFalse(call("encoded").decodedDictionaries());
        assertFalse(call(" ENCODED ").decodedDictionaries());
        assertFalse(new ResultModeMiddleware(null, false).decodedDictionaries());
        assertFalse(new ResultModeMiddleware(null, false, "test").decodedDictionaries());
    }

    /** Checks decoded mode is explicit and does not affect the next request. */
    @Test
    void decodedIsRequestScoped() {
        assertTrue(call("decoded").decodedDictionaries());
        assertTrue(call(" DECODED ").decodedDictionaries());
        assertFalse(call().decodedDictionaries());
    }

    /** Checks unknown, empty and duplicate values are refused instead of guessed. */
    @Test
    void rejectsUnknownAndAmbiguousModes() {
        for (String[] values : new String[][]{{""}, {"plain"}, {"true"}, {"encoded,decoded"},
                {"decoded", "encoded"}, {"decoded", "decoded"}}) {
            FlightRuntimeException failure = assertThrows(FlightRuntimeException.class, () -> call(values));
            assertEquals(FlightStatusCode.INVALID_ARGUMENT, failure.status().code());
        }
    }

    /**
     * Creates middleware from the same headers a transport call supplies.
     *
     * @param values dictionary representation values
     * @return middleware for one request
     */
    private static ResultModeMiddleware call(String... values) {
        FlightCallHeaders headers = new FlightCallHeaders();
        for (String value : values) {
            headers.insert(ResultModeMiddleware.DICTIONARY_MODE_HEADER, value);
        }
        return new ResultModeMiddleware.Factory().onCallStarted(null, headers, null);
    }
}
