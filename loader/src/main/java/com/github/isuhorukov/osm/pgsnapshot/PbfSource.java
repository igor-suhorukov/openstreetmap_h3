package com.github.isuhorukov.osm.pgsnapshot;

import com.github.isuhorukov.osm.pgsnapshot.model.Partition;
import com.github.isuhorukov.osm.pgsnapshot.pbfextractor.ReplicationHeader;
import com.github.isuhorukov.osm.pgsnapshot.util.PartitionEstimator;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** A reopenable osmium input. For URLs the local path is only used for naming and the working directory. */
public final class PbfSource implements AutoCloseable {
    private static final Pattern URL = Pattern.compile("(?i)^(?:https?:|[a-z][a-z0-9+.-]*://)");
    private final File path;
    private final String url;
    private final long length;
    private final ReplicationHeader header;
    private final Map<Short, Long> sampledNodes;
    private final Path curlHome;

    private PbfSource(File path, String url, long length, ReplicationHeader header,
                      Map<Short, Long> sampledNodes, Path curlHome) {
        this.path = path;
        this.url = url;
        this.length = length;
        this.header = header;
        this.sampledNodes = sampledNodes;
        this.curlHome = curlHome;
    }

    public static PbfSource local(File file) {
        return new PbfSource(file.getAbsoluteFile(), null, file.length(), null, null, null);
    }

    public static PbfSource open(CliParameters parameters) throws IOException, InterruptedException {
        String location = parameters.getSourceFilePath();
        URI uri = remoteUri(location);
        if (uri == null) {
            File file = new File(location);
            if (!file.isFile() || file.length() == 0) {
                throw new IllegalArgumentException("Input PBF must be a non-empty file: " + file);
            }
            return local(file);
        }

        File path = new File(fileName(uri)).getAbsoluteFile();
        HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(30)).build();
        HttpRequest request = HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(1)).build();
        HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        URI resolved;
        long length;
        ReplicationHeader header;
        Map<Short, Long> sampledNodes;
        try (DataInputStream input = new DataInputStream(new BufferedInputStream(response.body(), 65536))) {
            if (response.statusCode() != 200) {
                throw new IOException("HTTP " + response.statusCode() + " reading " + path.getName());
            }
            // libosmium invokes curl without redirect handling. Give every pass the same final URL.
            resolved = httpUri(response.uri().toASCIIString());
            length = response.headers().firstValueAsLong("Content-Length").orElse(-1);
            header = ReplicationHeader.read(input, path);
            boolean sample = !parameters.isAdminUnitsOnly() && !parameters.isUpdate()
                    && (parameters.isSaveArrow() || parameters.isLoadPostgresqlJdbc());
            sampledNodes = sample ? PartitionEstimator.sampleNodeCounts(input, length) : Map.of();
        } catch (EOFException e) {
            throw new IOException("Empty or truncated PBF: " + path.getName(), e);
        }
        return new PbfSource(path, resolved.toASCIIString(), length, header, sampledNodes,
                curlConfig(response.headers()));
    }

    // libosmium starts a new curl for each pass. Pin the snapshot when the server supplies a validator.
    private static Path curlConfig(HttpHeaders headers) throws IOException {
        String config = "fail\nconnect-timeout = 30\n";
        String etag = headers.firstValue("ETag").orElse("");
        String modified = headers.firstValue("Last-Modified").orElse("");
        if (etag.matches("\"[!#-~]*\"")) {
            String quoted = etag.replace("\\", "\\\\").replace("\"", "\\\"");
            config += "header = \"If-Match: " + quoted + "\"\n";
        } else if (modified.matches("[a-zA-Z0-9, :]+")) {
            config += "header = \"If-Unmodified-Since: " + modified + "\"\n";
        }
        Path directory = Files.createTempDirectory("osmium-curl-");
        try {
            Files.writeString(directory.resolve(".curlrc"), config);
            return directory;
        } catch (IOException e) {
            deleteConfig(directory);
            throw e;
        }
    }

    Path curlHome() {
        return curlHome;
    }

    private static void deleteConfig(Path directory) throws IOException {
        Files.deleteIfExists(directory.resolve(".curlrc"));
        Files.deleteIfExists(directory);
    }

    @Override
    public void close() throws IOException {
        if (curlHome != null) {
            deleteConfig(curlHome);
        }
    }

    static URI remoteUri(String location) {
        return location != null && URL.matcher(location).find() ? httpUri(location) : null;
    }

    private static URI httpUri(String location) {
        try {
            URI uri = new URI(location);
            if (("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                    && uri.getHost() != null && uri.getUserInfo() == null) {
                // Discard fragments and normalize the scheme for libosmium without rewriting signed queries.
                return URI.create(uri.getScheme().toLowerCase(Locale.ROOT) + ":"
                        + uri.getRawSchemeSpecificPart());
            }
        } catch (URISyntaxException ignored) {
            // Do not include credentials or query parameters in the error.
        }
        throw new IllegalArgumentException("-source_pbf requires a local path or an HTTP(S) URL without user info");
    }

    private static String fileName(URI uri) {
        String path = uri.getRawPath();
        String name = path.substring(path.lastIndexOf('/') + 1).replaceAll("[^a-zA-Z0-9._-]", "_");
        if (name.isEmpty() || name.equals(".") || name.equals("..")) {
            name = "source";
        }
        return name.endsWith(".pbf") ? name : name + ".pbf";
    }

    static String forLog(String argument) {
        if (argument == null || !URL.matcher(argument).find()) {
            return argument;
        }
        return argument.replaceFirst("://[^/]*@", "://***@").replaceFirst("[?#].*", "");
    }

    public File path() {
        return path;
    }

    public boolean isRemote() {
        return url != null;
    }

    String argument(boolean absolute) {
        if (!isRemote()) {
            return absolute ? path.getAbsolutePath() : path.getName();
        }
        // osmium export infers the format again on its second pass, ignoring --input-format.
        // curl leaves the fragment out of the HTTP request, including for signed URLs.
        return url.endsWith(".pbf") ? url : url + "#input.osm.pbf";
    }

    long length() {
        return length;
    }

    public ReplicationHeader header() throws IOException {
        return isRemote() ? header : ReplicationHeader.read(path);
    }

    public List<Partition> partitions(double threshold) throws IOException {
        return isRemote() ? PartitionEstimator.partitions(sampledNodes, threshold)
                : PartitionEstimator.estimatePartitions(path, threshold);
    }
}
