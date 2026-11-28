package pro.surpin.data.arrowflight.server.adapters;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

/** Exercises the unmodified JDBC client in a child containing only this class and its official JAR. */
public final class JdbcDictionaryClientProbe {
    /** Prevents construction of this command-line-only probe. */
    private JdbcDictionaryClientProbe() {
    }

    /**
     * Runs prepared and statement getters against one fixed parent-owned endpoint fixture.
     *
     * @param args JDBC URL, fixed query and enum or list result kind
     * @throws Exception on driver, protocol or getter failure
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !(args[2].equals("enum") || args[2].equals("list"))) {
            throw new IllegalArgumentException("Expected JDBC URL, query and enum/list kind");
        }
        String[] classpath = System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator));
        if (classpath.length != 2 || !Files.isDirectory(Path.of(classpath[0]))
                || !Files.isRegularFile(Path.of(classpath[1]))) {
            throw new IllegalStateException("Probe classpath must contain only probe classes and the client JAR");
        }
        Class<?> driver = Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        Path jar = Path.of(driver.getProtectionDomain().getCodeSource().getLocation().toURI());
        var digest = MessageDigest.getInstance("SHA-256");
        try (var input = new DigestInputStream(Files.newInputStream(jar), digest)) {
            input.transferTo(java.io.OutputStream.nullOutputStream());
        }
        System.out.println("Dictionary JDBC client artifact=" + jar.getFileName() + " sha256="
                + HexFormat.of().formatHex(digest.digest()));
        Properties settings = new Properties();
        settings.setProperty("useEncryption", "false");
        settings.setProperty("threadPoolSize", "1");
        settings.setProperty("useClientCache", "false");
        try (var connection = DriverManager.getConnection(args[0], settings);
                var prepared = connection.prepareStatement(args[1])) {
            String version = connection.getMetaData().getDriverVersion();
            if (!version.equals("19.0.0")) {
                throw new AssertionError("Unexpected JDBC client version " + version);
            }
            int expectedType = args[2].equals("enum") ? Types.VARCHAR : Types.ARRAY;
            if (prepared.getMetaData().getColumnType(1) != expectedType) {
                throw new AssertionError("Prepared metadata does not describe dictionary values");
            }
            try (var rows = prepared.executeQuery()) {
                checkRows(rows, args[2]);
            }
            try (var statement = connection.createStatement(); var rows = statement.executeQuery(args[1])) {
                checkRows(rows, args[2]);
            }
            System.out.println("Dictionary JDBC child version=" + version + " kind=" + args[2]
                    + " prepared=PASS statement=PASS classpath_entries=" + classpath.length);
        }
    }

    /**
     * Compares getter values and null state with fixed independent expectations.
     *
     * @param rows client result set
     * @param kind enum or list fixture
     * @throws Exception on a JDBC error or incorrect value
     */
    private static void checkRows(ResultSet rows, String kind) throws Exception {
        List<String> actual = new ArrayList<>();
        while (rows.next()) {
            String text = rows.getString(1);
            boolean textNull = rows.wasNull();
            Object object = rows.getObject(1);
            boolean objectNull = rows.wasNull();
            if (textNull != (text == null) || objectNull != (object == null)) {
                throw new AssertionError("JDBC null getters disagree");
            }
            if (kind.equals("list") && !(object instanceof java.sql.Array)) {
                throw new AssertionError("JDBC list getter did not return java.sql.Array");
            }
            if (object instanceof java.sql.Array array) {
                try {
                    actual.add(Arrays.deepToString((Object[]) array.getArray()));
                    if (!"[\"a\",null]".equals(text)) {
                        throw new AssertionError("List text does not contain enum labels: " + text);
                    }
                } finally {
                    array.free();
                }
            } else {
                if (!java.util.Objects.equals(object, text)) {
                    throw new AssertionError("JDBC object and text getters disagree");
                }
                actual.add(text);
            }
        }
        List<String> expected = kind.equals("enum") ? Arrays.asList("a", "b", null) : List.of("[a, null]");
        if (!expected.equals(actual)) {
            throw new AssertionError("Expected " + expected + ", received " + actual);
        }
    }
}
