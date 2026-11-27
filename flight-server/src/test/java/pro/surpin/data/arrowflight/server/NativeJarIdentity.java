package pro.surpin.data.arrowflight.server;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.sql.DriverManager;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.concurrent.TimeUnit;

import org.duckdb.DuckDBDriver;

/** Verifies optional native screening inputs in the actual workload JVM before warmup. */
final class NativeJarIdentity {
    /** Prevents construction of the static identity helper. */
    private NativeJarIdentity() { }

    /**
     * Checks explicit native identities without probing the historical default path.
     *
     * @return whether an optional native JAR was checked
     * @throws Exception when an input, mapped library or identity cannot be verified
     */
    static boolean verifyIfRequested() throws Exception {
        if (System.getProperty("perf.nativeJarSha256") == null) {
            if (Boolean.getBoolean("perf.nativeIdentityOnly")) {
                throw new IllegalArgumentException("Identity-only mode requires an explicit native JAR");
            }
            return false;
        }
        Path output = Path.of(required("perf.output"));
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("pid", Long.toString(ProcessHandle.current().pid()));
        observed.put("identity_started_monotonic_ns", Long.toString(System.nanoTime()));
        try {
            Path expectedJar = Path.of(required("perf.nativeJar")).toRealPath();
            String jarSha = expectedHash("perf.nativeJarSha256");
            String nativeSha = expectedHash("perf.nativeLibrarySha256");
            String runtimeSha = System.getProperty("perf.nativeRuntimeSha256");
            if (runtimeSha != null) {
                expectedHash("perf.nativeRuntimeSha256");
            }
            List<java.net.URL> drivers = Collections.list(DuckDBDriver.class.getClassLoader()
                    .getResources("org/duckdb/DuckDBDriver.class"));
            observed.put("driver_resources", Integer.toString(drivers.size()));
            Path actualJar = Path.of(DuckDBDriver.class.getProtectionDomain().getCodeSource()
                    .getLocation().toURI()).toRealPath();
            observed.put("jar_location", actualJar.toString());
            observed.put("jar_sha256", sha256(actualJar));
            require(drivers.size() == 1, "Expected exactly one DuckDB driver class resource");
            require(actualJar.equals(expectedJar), "Driver CodeSource is not the requested JAR");
            require(observed.get("jar_sha256").equals(jarSha), "Actual driver JAR SHA-256 differs");
            Properties properties = new Properties();
            properties.setProperty("threads", "1");
            properties.setProperty("memory_limit", "128MiB");
            properties.setProperty("max_temp_directory_size", "128MiB");
            properties.setProperty("autoinstall_known_extensions", "false");
            properties.setProperty("autoload_known_extensions", "false");
            try (var connection = DriverManager.getConnection("jdbc:duckdb:", properties);
                    var statement = connection.createStatement();
                    var result = statement.executeQuery("SELECT library_version, source_id FROM pragma_version()")) {
                require(result.next(), "Native version query returned no row");
                observed.put("native_version", result.getString(1));
                observed.put("native_source", result.getString(2));
            }
            List<String> maps = Files.readAllLines(Path.of("/proc/self/maps"));
            Files.writeString(output.resolve("native-process-maps.txt"), String.join("\n", maps) + "\n",
                    StandardOpenOption.CREATE_NEW);
            Path nativeLibrary = mapped(maps, "/libduckdb_java");
            Path runtime = mapped(maps, "/libstdc++.so");
            observed.put("native_file", nativeLibrary.getFileName().toString());
            observed.put("native_sha256", sha256(nativeLibrary));
            observed.put("runtime_file", runtime.getFileName().toString());
            observed.put("runtime_sha256", sha256(runtime));
            elf(output, "native-mapped-elf", nativeLibrary);
            elf(output, "native-runtime-elf", runtime);
            write(output.resolve("native-identity.json"), observed);
            require(observed.get("native_sha256").equals(nativeSha), "Actual mapped JNI SHA-256 differs");
            require(runtimeSha == null || observed.get("runtime_sha256").equals(runtimeSha),
                    "Actual mapped libstdc++ SHA-256 differs");
            require(observed.get("native_version").equals("v1.5.6")
                    && observed.get("native_source").equals("069cc9f9b5"), "Actual native version/source differs");
            Files.writeString(output.resolve("native-identity-verified.txt"), "verified before warmup\n",
                    StandardOpenOption.CREATE_NEW);
            return true;
        } catch (Exception failure) {
            try {
                if (!Files.exists(output.resolve("native-identity.json"))) {
                    write(output.resolve("native-identity.json"), observed);
                }
                Files.writeString(output.resolve("native-identity-failure.txt"), failure.toString() + "\n",
                        StandardOpenOption.CREATE_NEW);
            } catch (Exception retentionFailure) {
                failure.addSuppressed(retentionFailure);
            }
            throw failure;
        }
    }

    /**
     * Returns a mandatory property without silently supplying a different identity.
     *
     * @param name property name
     * @return nonempty configured value
     */
    private static String required(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing native identity property " + name);
        }
        return value;
    }

    /**
     * Checks a mandatory expected SHA-256 value.
     *
     * @param name property name
     * @return validated lowercase hexadecimal hash
     */
    private static String expectedHash(String name) {
        String value = required(name);
        require(value.matches("[0-9a-f]{64}"), "Invalid native identity SHA-256 property " + name);
        return value;
    }

    /**
     * Finds exactly one readable mapped file, preserving ambiguous or missing mappings as failures.
     *
     * @param maps process mapping lines
     * @param marker mapped library path marker
     * @return real mapped path
     * @throws Exception when the mapping cannot be proved
     */
    private static Path mapped(List<String> maps, String marker) throws Exception {
        List<String> paths = maps.stream().filter(line -> line.contains(marker))
                .map(line -> unescape(line.substring(line.indexOf('/')).strip())).distinct().toList();
        require(paths.size() == 1, "Expected exactly one mapped " + marker);
        Path path = Path.of(paths.getFirst()).toRealPath();
        require(Files.isReadable(path), "Mapped library is not readable");
        return path;
    }

    /**
     * Decodes octal escapes used by Linux process mapping paths.
     *
     * @param text escaped path
     * @return decoded path
     */
    private static String unescape(String text) {
        return Pattern.compile("\\\\([0-7]{3})").matcher(text).replaceAll(match ->
                Matcher.quoteReplacement(Character.toString(Integer.parseInt(match.group(1), 8))));
    }

    /**
     * Hashes an actual loaded file with bounded memory.
     *
     * @param path readable file
     * @return lowercase SHA-256
     * @throws Exception when the file cannot be read or SHA-256 is unavailable
     */
    private static String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[65536];
            int count;
            while ((count = input.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * Retains ELF identities and symbol versions of the actual mapped files with a bounded child process.
     *
     * @param output evidence directory
     * @param label immutable evidence prefix
     * @param library readable actual mapped file
     * @throws Exception when ELF inspection fails or exceeds fifteen seconds
     */
    private static void elf(Path output, String label, Path library) throws Exception {
        write(output.resolve(label + ".command.json"), Map.of("executable", "readelf", "options", "-h -V",
                "mapped_file", library.toString()));
        Process process = null;
        String status = "launch_failed";
        try {
            process = new ProcessBuilder("readelf", "-h", "-V", library.toString())
                    .redirectErrorStream(true).redirectOutput(output.resolve(label + ".txt").toFile()).start();
            if (!process.waitFor(15, TimeUnit.SECONDS)) {
                status = "timeout";
                throw new IllegalArgumentException("Mapped ELF inspection exceeded fifteen seconds");
            }
            status = Integer.toString(process.exitValue());
            require(process.exitValue() == 0, "Actual mapped ELF inspection failed");
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
            Files.writeString(output.resolve(label + ".status.txt"), status + "\n", StandardOpenOption.CREATE_NEW);
        }
    }

    /**
     * Writes immutable string-valued JSON identity observations.
     *
     * @param path fresh output path
     * @param values identity observations
     * @throws Exception when evidence cannot be retained
     */
    private static void write(Path path, Map<String, String> values) throws Exception {
        String text = values.entrySet().stream().map(entry -> quote(entry.getKey()) + ":" + quote(entry.getValue()))
                .collect(java.util.stream.Collectors.joining(",", "{", "}\n"));
        Files.writeString(path, text, StandardOpenOption.CREATE_NEW);
    }

    /**
     * Encodes a JSON string without dropping control characters.
     *
     * @param text observed value
     * @return JSON string
     */
    private static String quote(String text) {
        StringBuilder result = new StringBuilder("\"");
        for (int index = 0; index < text.length(); index++) {
            char character = text.charAt(index);
            if (character == '"' || character == '\\') {
                result.append('\\').append(character);
            } else if (character < 32) {
                result.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) character));
            } else {
                result.append(character);
            }
        }
        return result.append('"').toString();
    }

    /**
     * Refuses an identity that cannot be established.
     *
     * @param condition required condition
     * @param message refusal reason
     */
    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
