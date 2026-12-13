package com.github.isuhorukov.osm.pgsnapshot;

import com.beust.jcommander.JCommander;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class PbfSourceTest {
    @TempDir
    Path tempDir;

    private HttpServer server;

    private String serve() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static CliParameters parameters(String location) {
        CliParameters parameters = new CliParameters();
        JCommander.newBuilder().addObject(parameters).build().parse("-source_pbf", location);
        return parameters;
    }

    @Test
    void rejectsUnsupportedSchemesAndUserInfoWithoutPrintingCredentials() {
        for (String url : List.of("ftp://host/sample.pbf", "https:/map.pbf", "https://user:secret@host/map.pbf?token=secret",
                "http://bad host/sample.pbf?token=secret")) {
            CliParameters options = parameters(url);
            assertFalse(options.toString().contains("secret"));
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> PbfSource.open(options));
            assertEquals(error.getMessage(), OsmPbfTransformation.optionsError(options));
            assertFalse(error.getMessage().contains("secret"));
        }
        String signed = "https://host/sample.pbf?token=secret#fragment";
        assertEquals(signed, parameters(signed).getSourceFilePath());
        assertEquals("https://host/sample.pbf?token=secret", PbfSource.remoteUri(signed).toString());
        assertEquals("https://host/sample.pbf", PbfSource.forLog(signed));
    }

    @Test
    void rejectsHttpErrorAndEmptyInputBeforeStartingOsmium() throws IOException {
        String base = serve();
        server.createContext("/empty", exchange -> {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        IOException missing = assertThrows(IOException.class,
                () -> PbfSource.open(parameters(base + "/missing.pbf?token=secret")));
        assertTrue(missing.getMessage().contains("HTTP 404"));
        assertFalse(missing.getMessage().contains("secret"));
        assertThrows(IOException.class, () -> PbfSource.open(parameters(base + "/empty")));
    }

    private byte[] sample() throws Exception {
        assumeTrue(Files.isExecutable(Path.of("/usr/bin/osmium")));
        Path osm = Path.of(getClass().getResource("/pipeline/sample.osm").toURI());
        Process process = new ProcessBuilder("/usr/bin/osmium", "cat", osm.toString(), "-f", "pbf",
                "--output-header=osmosis_replication_sequence_number=123").start();
        byte[] data = process.getInputStream().readAllBytes();
        assertEquals(0, process.waitFor());
        return data;
    }

    @Test
    void chunkedResponseProvidesHeaderAndDockerCommandsWithoutInputMount() throws Exception {
        byte[] data = sample();
        String base = serve();
        server.createContext("/extract", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            try (var output = exchange.getResponseBody()) {
                output.write(data);
            }
        });
        String url = base + "/extract?token=secret";
        Path config;
        try (PbfSource source = PbfSource.open(parameters(url))) {
            config = source.curlHome();
            assertEquals("extract.pbf", source.path().getName());
            assertEquals(-1, source.length());
            assertEquals(123L, source.header().getSequence());
            String input = url + "#input.osm.pbf";
            ExternalProcessing docker = new ExternalProcessing(true);
            List<String> command = docker.multipolygonExportCommand(source);
            assertTrue(command.containsAll(List.of("-i", "--entrypoint", "/usr/bin/osmium", "openstreetmap_h3:latest",
                    "--input-format=pbf", "flex_mem", "--config=/dev/stdin", input)));
            assertFalse(command.contains("-v"));
            assertTrue(docker.addLocationsToWaysCommand(source, false).contains(input));
            assertTrue(docker.adminBoundariesCommand(source, tempDir.resolve("admin.pbf").toFile()).contains(input));
            assertTrue(docker.extractRelationsCommand(source, tempDir.resolve("relations.pbf").toFile()).contains(input));
        }
        assertFalse(Files.exists(config));
    }

    @Test
    void remoteRelationExtractionFailsIfSnapshotChanges() throws Exception {
        byte[] data = sample();
        assumeTrue(new ProcessBuilder("which", "curl").start().waitFor() == 0);
        String base = serve();
        String modified = "Fri, 11 Dec 2026 20:20:34 GMT";
        AtomicInteger rejected = new AtomicInteger();
        server.createContext("/snapshot", exchange -> {
            if (modified.equals(exchange.getRequestHeaders().getFirst("If-Unmodified-Since"))) {
                rejected.incrementAndGet();
                exchange.sendResponseHeaders(412, -1);
                exchange.close();
                return;
            }
            exchange.getResponseHeaders().add("Last-Modified", modified);
            exchange.sendResponseHeaders(200, data.length);
            try (var output = exchange.getResponseBody()) {
                output.write(data);
            }
        });
        try (PbfSource source = PbfSource.open(parameters(base + "/snapshot?token=secret"))) {
            IllegalStateException error = assertThrows(IllegalStateException.class, () ->
                    new ExternalProcessing(false).extractRelations(source, List.of(201L), tempDir.resolve("out.pbf").toFile()));
            assertTrue(rejected.get() > 0);
            assertFalse(error.getMessage().contains("secret"));
        }
    }

    @Test
    void redirectedHttpInputMatchesLocalTsvAndParquetWithoutStagingPbf() throws Exception {
        byte[] data = sample();
        assumeTrue(new ProcessBuilder("which", "curl").start().waitFor() == 0);
        String base = serve();
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/sample.osm.pbf", exchange -> {
            exchange.getResponseHeaders().add("Location", "/download?signature=secret");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.createContext("/download", exchange -> {
            if (!"signature=secret".equals(exchange.getRequestURI().getRawQuery())) {
                exchange.sendResponseHeaders(403, -1);
                exchange.close();
                return;
            }
            if (requests.getAndIncrement() > 0 && !"\"snapshot\"".equals(exchange.getRequestHeaders().getFirst("If-Match"))) {
                exchange.sendResponseHeaders(412, -1);
                exchange.close();
                return;
            }
            exchange.getResponseHeaders().add("ETag", "\"snapshot\"");
            exchange.sendResponseHeaders(200, data.length);
            try (var output = exchange.getResponseBody()) {
                output.write(data);
            }
        });

        Path remote = Files.createDirectory(tempDir.resolve("remote output"));
        Path log = tempDir.resolve("loader.log");
        Process loader = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin/java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                OsmPbfTransformation.class.getName(), "-osmium_docker", "false", "-source_pbf",
                base + "/sample.osm.pbf?token=secret", "-arrow_format", "PARQUET", "-updatable")
                .directory(remote.toFile()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(loader.waitFor(60, TimeUnit.SECONDS));
            assertEquals(0, loader.exitValue(), Files.readString(log));
        } finally {
            loader.destroyForcibly();
        }
        assertFalse(Files.readString(log).contains("secret"));
        assertTrue(requests.get() >= 3, "expected header and multiple osmium reads");
        assertEquals(List.of("sample_loc_ways"), list(remote));

        Path local = Files.write(tempDir.resolve("sample.osm.pbf"), data);
        assertEquals(0, OsmPbfTransformation.run(new String[]{"-osmium_docker", "false", "-source_pbf",
                local.toString(), "-arrow_format", "PARQUET", "-updatable"}));
        Path expected = tempDir.resolve("sample_loc_ways");
        Path result = remote.resolve("sample_loc_ways");
        for (String dir : List.of("nodes", "ways", "relations", "multipolygon", "arrow/nodes", "arrow/ways",
                "arrow/relations", "arrow/multipolygon")) {
            List<String> files = list(expected.resolve(dir));
            assertFalse(files.isEmpty());
            assertEquals(files, list(result.resolve(dir)));
            for (String name : files) {
                assertArrayEquals(Files.readAllBytes(expected.resolve(dir).resolve(name)),
                        Files.readAllBytes(result.resolve(dir).resolve(name)), dir + "/" + name);
            }
        }
        String state = "import_related_metadata/osm_import_state.tsv";
        assertEquals(Files.readString(expected.resolve(state)), Files.readString(result.resolve(state)));
    }

    private static List<String> list(Path path) throws IOException {
        try (Stream<Path> files = Files.list(path)) {
            return files.map(file -> file.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }
}
