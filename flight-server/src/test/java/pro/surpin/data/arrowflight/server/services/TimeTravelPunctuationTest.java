package pro.surpin.data.arrowflight.server.services;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import pro.surpin.data.arrowflight.server.services.TimeTravelClause.Kind;
import pro.surpin.data.arrowflight.server.services.TimeTravelClause.Token;

/** Checks token contents and UTF-16 spans across symbols and lexical boundaries. */
@Tag("unit")
class TimeTravelPunctuationTest {

    /** Keeps compound operators and qualified names split at their original offsets. */
    @Test
    void compoundOperatorsKeepIndividualTokenSpans() {
        String sql = "SELECT (a<=? AND b<>-2), c::INT / 3 FROM s.t;";
        assertEquals(List.of(
                new Token(Kind.WORD, 0, 6, "SELECT"),
                new Token(Kind.OTHER, 7, 8, "("),
                new Token(Kind.WORD, 8, 9, "a"),
                new Token(Kind.OTHER, 9, 10, "<"),
                new Token(Kind.OTHER, 10, 11, "="),
                new Token(Kind.OTHER, 11, 12, "?"),
                new Token(Kind.WORD, 13, 16, "AND"),
                new Token(Kind.WORD, 17, 18, "b"),
                new Token(Kind.OTHER, 18, 19, "<"),
                new Token(Kind.OTHER, 19, 20, ">"),
                new Token(Kind.MINUS, 20, 21, "-"),
                new Token(Kind.NUMBER, 21, 22, "2"),
                new Token(Kind.OTHER, 22, 23, ")"),
                new Token(Kind.OTHER, 23, 24, ","),
                new Token(Kind.WORD, 25, 26, "c"),
                new Token(Kind.OTHER, 26, 27, ":"),
                new Token(Kind.OTHER, 27, 28, ":"),
                new Token(Kind.WORD, 28, 31, "INT"),
                new Token(Kind.OTHER, 32, 33, "/"),
                new Token(Kind.NUMBER, 34, 35, "3"),
                new Token(Kind.WORD, 36, 40, "FROM"),
                new Token(Kind.WORD, 41, 42, "s"),
                new Token(Kind.DOT, 42, 43, "."),
                new Token(Kind.WORD, 43, 44, "t"),
                new Token(Kind.OTHER, 44, 45, ";")), TimeTravelClause.tokens(sql));
    }

    /** Keeps quoted blocks whole while dropping nested and line comments. */
    @Test
    void commentsAndQuotedBlocksKeepTheirBoundaries() {
        String sql = "SELECT 'a'';/*x*/', \"s.t\", $q$--<>$q$, count(*) FROM s.t"
                + " /* outer /* - */ ; */ WHERE x!=1 -- ?\n;";
        assertEquals(List.of(
                new Token(Kind.WORD, 0, 6, "SELECT"),
                new Token(Kind.STRING, 7, 18, "'a'';/*x*/'"),
                new Token(Kind.OTHER, 18, 19, ","),
                new Token(Kind.QUOTED, 20, 25, "\"s.t\""),
                new Token(Kind.OTHER, 25, 26, ","),
                new Token(Kind.OTHER, 27, 37, "$q$--<>$q$"),
                new Token(Kind.OTHER, 37, 38, ","),
                new Token(Kind.WORD, 39, 44, "count"),
                new Token(Kind.OTHER, 44, 45, "("),
                new Token(Kind.OTHER, 45, 46, "*"),
                new Token(Kind.OTHER, 46, 47, ")"),
                new Token(Kind.WORD, 48, 52, "FROM"),
                new Token(Kind.WORD, 53, 54, "s"),
                new Token(Kind.DOT, 54, 55, "."),
                new Token(Kind.WORD, 55, 56, "t"),
                new Token(Kind.WORD, 79, 84, "WHERE"),
                new Token(Kind.WORD, 85, 86, "x"),
                new Token(Kind.OTHER, 86, 87, "!"),
                new Token(Kind.OTHER, 87, 88, "="),
                new Token(Kind.NUMBER, 88, 89, "1"),
                new Token(Kind.OTHER, 95, 96, ";")), TimeTravelClause.tokens(sql));
    }

    /** Keeps unknown symbols and paired or isolated surrogates at UTF-16 offsets. */
    @Test
    void unicodeSymbolsKeepUtf16Offsets() {
        String sql = "SELECT \u03b1 + \u2603, \ud83d\ude00, \ud800, \udfff FROM s.t";
        assertEquals(List.of(
                new Token(Kind.WORD, 0, 6, "SELECT"),
                new Token(Kind.WORD, 7, 8, "\u03b1"),
                new Token(Kind.OTHER, 9, 10, "+"),
                new Token(Kind.OTHER, 11, 12, "\u2603"),
                new Token(Kind.OTHER, 12, 13, ","),
                new Token(Kind.OTHER, 14, 15, "\ud83d"),
                new Token(Kind.OTHER, 15, 16, "\ude00"),
                new Token(Kind.OTHER, 16, 17, ","),
                new Token(Kind.OTHER, 18, 19, "\ud800"),
                new Token(Kind.OTHER, 19, 20, ","),
                new Token(Kind.OTHER, 21, 22, "\udfff"),
                new Token(Kind.WORD, 23, 27, "FROM"),
                new Token(Kind.WORD, 28, 29, "s"),
                new Token(Kind.DOT, 29, 30, "."),
                new Token(Kind.WORD, 30, 31, "t")), TimeTravelClause.tokens(sql));
    }

    /** Keeps decimal tokens, dollar parameters and dollar-quoted symbols distinct. */
    @Test
    void numericAndDollarTokensKeepTheirExistingShapes() {
        String sql = "SELECT -12.5 + $1, $$x+y$$, ? FROM s.t WHERE v>=0;";
        assertEquals(List.of(
                new Token(Kind.WORD, 0, 6, "SELECT"),
                new Token(Kind.MINUS, 7, 8, "-"),
                new Token(Kind.NUMBER, 8, 12, "12.5"),
                new Token(Kind.OTHER, 13, 14, "+"),
                new Token(Kind.OTHER, 15, 16, "$"),
                new Token(Kind.NUMBER, 16, 17, "1"),
                new Token(Kind.OTHER, 17, 18, ","),
                new Token(Kind.OTHER, 19, 26, "$$x+y$$"),
                new Token(Kind.OTHER, 26, 27, ","),
                new Token(Kind.OTHER, 28, 29, "?"),
                new Token(Kind.WORD, 30, 34, "FROM"),
                new Token(Kind.WORD, 35, 36, "s"),
                new Token(Kind.DOT, 36, 37, "."),
                new Token(Kind.WORD, 37, 38, "t"),
                new Token(Kind.WORD, 39, 44, "WHERE"),
                new Token(Kind.WORD, 45, 46, "v"),
                new Token(Kind.OTHER, 46, 47, ">"),
                new Token(Kind.OTHER, 47, 48, "="),
                new Token(Kind.NUMBER, 48, 49, "0"),
                new Token(Kind.OTHER, 49, 50, ";")), TimeTravelClause.tokens(sql));
    }
}
