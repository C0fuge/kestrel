package pro.surpin.data.arrowflight.server.services;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import pro.surpin.data.arrowflight.server.services.TimeTravelClause.Kind;

/** Tests token text, offsets and value compatibility independently of text materialization. */
@Tag("unit")
class TimeTravelTokenTest {

    /**
     * The former token value used as the equality, hash and text oracle.
     *
     * @param kind token kind
     * @param start start offset
     * @param end end offset
     * @param text token text
     */
    private record Token(Kind kind, int start, int end, String text) { }

    /** Checks every token kind, preserving source text and offsets. */
    @Test
    void tokenKindsKeepTheirOriginalTextAndOffsets() {
        assertTokens("SELECT Ω_1$,12.5-foo.bar='a''b' \"c\"\"d\" $tag$ignored ' quote$tag$ ?",
                new Token(Kind.WORD, 0, 6, "SELECT"),
                new Token(Kind.WORD, 7, 11, "Ω_1$"),
                new Token(Kind.OTHER, 11, 12, ","),
                new Token(Kind.NUMBER, 12, 16, "12.5"),
                new Token(Kind.MINUS, 16, 17, "-"),
                new Token(Kind.WORD, 17, 20, "foo"),
                new Token(Kind.DOT, 20, 21, "."),
                new Token(Kind.WORD, 21, 24, "bar"),
                new Token(Kind.OTHER, 24, 25, "="),
                new Token(Kind.STRING, 25, 31, "'a''b'"),
                new Token(Kind.QUOTED, 32, 38, "\"c\"\"d\""),
                new Token(Kind.OTHER, 39, 64, "$tag$ignored ' quote$tag$"),
                new Token(Kind.OTHER, 65, 66, "?"));
    }

    /** Keeps comment skipping and malformed-input spans unchanged. */
    @Test
    void commentsAndUnterminatedTokensKeepTheSameBoundaries() {
        assertTokens(" \t/* outer /* nested */ FOR VERSION AS OF 9 */ SELECT/* gap */x-- FROM hidden\nFROM y",
                new Token(Kind.WORD, 47, 53, "SELECT"),
                new Token(Kind.WORD, 62, 63, "x"),
                new Token(Kind.WORD, 78, 82, "FROM"),
                new Token(Kind.WORD, 83, 84, "y"));
        assertTokens("SELECT /* unfinished /* nested */ hidden",
                new Token(Kind.WORD, 0, 6, "SELECT"));
        assertTokens("'unterminated", new Token(Kind.STRING, 0, 13, "'unterminated"));
        assertTokens("\"unterminated", new Token(Kind.QUOTED, 0, 13, "\"unterminated"));
        assertTokens("$TAG$unterminated", new Token(Kind.OTHER, 0, 17, "$TAG$unterminated"));
        assertTokens("$1", new Token(Kind.OTHER, 0, 1, "$"), new Token(Kind.NUMBER, 1, 2, "1"));
        assertTokens("x\uD801\uDC00=１", new Token(Kind.WORD, 0, 1, "x"),
                new Token(Kind.OTHER, 1, 2, "\uD801"), new Token(Kind.OTHER, 2, 3, "\uDC00"),
                new Token(Kind.OTHER, 3, 4, "="), new Token(Kind.NUMBER, 4, 5, "１"));
    }

    /** Preserves the existing constructor's materialized text and null-safe value behavior. */
    @Test
    void materializedConstructorRetainsRecordValueSemantics() {
        for (Token expected : List.of(new Token(Kind.WORD, 100, -5, "independent text"),
                new Token(null, 0, 0, null), new Token(Kind.STRING, 4, 0, ""))) {
            TimeTravelClause.Token actual = new TimeTravelClause.Token(expected.kind(),
                    expected.start(), expected.end(), expected.text());
            assertValue(expected, actual);
            assertFalse(actual.equals(null));
            assertFalse(actual.equals(expected));
            assertNotEquals(new TimeTravelClause.Token(expected.kind(), expected.start() + 1,
                    expected.end(), expected.text()), actual);
        }
    }

    /** Reuses materialized text on sequential reads of a partial source span. */
    @Test
    void sequentialReadsReuseTheMaterializedText() {
        TimeTravelClause.Token token = TimeTravelClause.tokens("SELECT value").get(0);
        assertSame(token.text(), token.text());
    }

    /**
     * Keeps a shared token's value stable when several readers first access its text.
     *
     * @throws Exception when a reader fails or completion cannot be observed
     */
    @Test
    void concurrentReadersObserveTheSameTokenValue() throws Exception {
        TimeTravelClause.Token token = TimeTravelClause.tokens("quoted_identifier").get(0);
        Token expected = new Token(Kind.WORD, 0, 17, "quoted_identifier");
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<Future<?>> readers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                readers.add(pool.submit(() -> {
                    start.await();
                    for (int n = 0; n < 100; n++) {
                        assertValue(expected, token);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> reader : readers) {
                reader.get(10, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Compares the lexer's values with explicit original token values.
     *
     * @param sql SQL text
     * @param expected original token values
     */
    private static void assertTokens(String sql, Token... expected) {
        List<TimeTravelClause.Token> actual = TimeTravelClause.tokens(sql);
        assertEquals(expected.length, actual.size(), sql);
        for (int i = 0; i < expected.length; i++) {
            assertValue(expected[i], actual.get(i));
            assertEquals(expected[i].text(), sql.substring(actual.get(i).start(), actual.get(i).end()));
        }
    }

    /**
     * Checks accessors and the former record's generated value methods.
     *
     * @param expected original token value
     * @param actual current token
     */
    private static void assertValue(Token expected, TimeTravelClause.Token actual) {
        assertEquals(expected.kind(), actual.kind());
        assertEquals(expected.start(), actual.start());
        assertEquals(expected.end(), actual.end());
        assertEquals(expected.hashCode(), actual.hashCode());
        assertEquals(expected.toString(), actual.toString());
        assertEquals(expected.text(), actual.text());
        TimeTravelClause.Token materialized = new TimeTravelClause.Token(expected.kind(),
                expected.start(), expected.end(), expected.text());
        assertEquals(materialized, actual);
        assertEquals(actual, materialized);
        assertEquals(expected.hashCode(), actual.hashCode());
    }
}
