package com.github.isuhorukov.osm.pgsnapshot;

import com.github.isuhorukov.osm.pgsnapshot.output.ResourceCopier;
import org.apache.commons.io.IOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

public class ExternalProcessing {
    private static final Logger log = LoggerFactory.getLogger(ExternalProcessing.class);
    public static final String MULTIPOLYGON_SOURCE_TSV = "/multipolygon/source.tsv";
    private static final int GETID_MISSING_OBJECTS_EXIT_CODE = 1;

    private final boolean invokeDockerCommand;

    public ExternalProcessing(boolean invokeDockerCommand) {
        this.invokeDockerCommand = invokeDockerCommand;
    }

    public long splitMultipolygonsAndWriteScripts(File resultDirectory, int scriptCount, long multipolygonCount)
            throws IOException, InterruptedException {
        long partSize = multipolygonCount / scriptCount + 1;
        String resultDirFullPath = resultDirectory.getPath();
        String multipolygonSourceTsv = resultDirFullPath + MULTIPOLYGON_SOURCE_TSV;
        String splitCommand = "grep $'\\trelation\\t' multipolygon/source.tsv | split -l " + partSize
                + " - multipolygon/multipolygon_";
        log.info(splitCommand);
        long multipolygonSplitStart = System.currentTimeMillis();
        runProcess(new ProcessBuilder("/bin/bash", "-c", splitCommand).directory(resultDirectory).start(), splitCommand);
        long splitTime = System.currentTimeMillis() - multipolygonSplitStart;

        try {
            Files.delete(new File(multipolygonSourceTsv).toPath());
        } catch (IOException e) {
            log.warn("Failed to delete temporary file: {}", multipolygonSourceTsv, e);
        }

        generateMultipolygonCopyScripts(resultDirFullPath);
        return splitTime;
    }

    static void generateMultipolygonCopyScripts(String resultDirFullPath) throws IOException {
        List<String> multipolyParts = Arrays.stream(
                Objects.requireNonNull(new File(resultDirFullPath, "multipolygon").listFiles())).
                map(File::getName).collect(Collectors.toList());
        for (String multipolyPart : multipolyParts) {
            String copyCommand = "\\timing on\ncopy preimport_multipolygon FROM '/input/multipolygon/" + multipolyPart + "';";
            try (FileOutputStream copyScriptOutput = new FileOutputStream(String.format("%s/sql/y_multipoly_%s.sql",
                    resultDirFullPath, multipolyPart.replace("multipolygon_", "")))) {
                IOUtils.write(copyCommand, copyScriptOutput, StandardCharsets.UTF_8);
            }
        }
    }

    public PipedProcess startAddLocationsToWays(PbfSource source, boolean preserveAllNodes) throws IOException {
        return PipedProcess.start(addLocationsToWaysCommand(source, preserveAllNodes),
                source.path().getParentFile());
    }

    List<String> addLocationsToWaysCommand(PbfSource source, boolean preserveAllNodes) {
        List<String> command = osmiumCommand(source, false);
        Collections.addAll(command, "add-locations-to-ways", source.argument(false), inputOptions(source),
                "--output-format", "pbf,pbf_compression=none",
                preserveAllNodes ? "--keep-untagged-nodes" : "--keep-member-nodes",
                "-i", getIndexType(source), "-o", "-");
        return command;
    }

    public PipedProcess startMultipolygonExport(PbfSource source) throws IOException {
        return PipedProcess.start(multipolygonExportCommand(source), source.path().getParentFile(),
                ResourceCopier.resourceBytes("/" + ResourceCopier.OSMIUM_EXPORT_JSON));
    }

    List<String> multipolygonExportCommand(PbfSource source) {
        List<String> command = osmiumCommand(source, true);
        Collections.addAll(command, "export", "-e", "--config=/dev/stdin", "-i", getIndexType(source),
                "--geometry-types", "polygon", inputOptions(source), "-f", "pg", "-x", "tags_type=hstore",
                source.argument(false), "-o", "-");
        return command;
    }

    public void extractAdminBoundaries(PbfSource source, File outputPbfFile)
            throws IOException, InterruptedException {
        try (PipedProcess filter = PipedProcess.start(adminBoundariesCommand(source, outputPbfFile),
                source.path().getParentFile())) {
            filter.waitForSuccess();
        }
    }

    List<String> adminBoundariesCommand(PbfSource source, File outputPbfFile) {
        List<String> command = osmiumCommand(source, false, outputPbfFile.getAbsoluteFile().getParent());
        Collections.addAll(command, "tags-filter", source.argument(true), "r/boundary=administrative",
                "--overwrite", inputOptions(source), "-f", "pbf", "-o", outputPbfFile.getAbsolutePath());
        return command;
    }

    public PipedProcess startRelationsOpl(File pbfFile) throws IOException {
        return PipedProcess.start(relationsOplCommand(pbfFile), pbfFile.getAbsoluteFile().getParentFile());
    }

    List<String> relationsOplCommand(File pbfFile) {
        List<String> command = osmiumCommand(PbfSource.local(pbfFile), false);
        Collections.addAll(command, "cat", pbfFile.getAbsolutePath(), "-t", "relation", "-f", "opl", "-o", "-");
        return command;
    }

    public void extractRelations(PbfSource source, Collection<Long> relationIds, File outputPbfFile)
            throws IOException, InterruptedException {
        StringBuilder ids = new StringBuilder();
        for (long relationId : relationIds) {
            ids.append('r').append(relationId).append('\n');
        }
        try (PipedProcess getid = PipedProcess.start(extractRelationsCommand(source, outputPbfFile),
                source.path().getParentFile(), ids.toString().getBytes(StandardCharsets.US_ASCII))) {
            // getid also exits with 1 on download failure. Never apply a potentially partial remote subset.
            getid.waitForSuccessUpTo(source.isRemote() ? 0 : GETID_MISSING_OBJECTS_EXIT_CODE);
        }
    }

    List<String> extractRelationsCommand(PbfSource source, File outputPbfFile) {
        List<String> command = osmiumCommand(source, true, outputPbfFile.getAbsoluteFile().getParent());
        Collections.addAll(command, "getid", "-r", "--overwrite", "-i", "-", inputOptions(source), "-f", "pbf",
                source.argument(true), "-o", outputPbfFile.getAbsolutePath());
        return command;
    }

    // Explicit format for signed URLs and endpoints without a suffix. Verbose osmium logs include the full URL.
    private static String inputOptions(PbfSource source) {
        return source.isRemote() ? "--input-format=pbf" : "-v";
    }

    private List<String> osmiumCommand(PbfSource source, boolean standardInput, String... extraMounts) {
        String basePath = source.path().getParent();
        List<String> command = new ArrayList<>();
        if (invokeDockerCommand) {
            Collections.addAll(command, "docker", "run");
            if (standardInput) {
                command.add("-i");
            }
            Collections.addAll(command, "--rm", "--log-driver", "none");
            if (!source.isRemote()) {
                Collections.addAll(command, "-w", basePath, "-v", basePath + ":" + basePath);
            }
            for (String mount : extraMounts) {
                if (source.isRemote() || !mount.equals(basePath)) {
                    Collections.addAll(command, "-v", mount + ":" + mount);
                }
            }
            if (source.isRemote()) {
                // The standalone osmium image lacks curl and the HTTPS trust store.
                Collections.addAll(command, "--volume", source.curlHome() + ":/curl:ro", "--env", "CURL_HOME=/curl",
                        "--entrypoint", "/usr/bin/osmium", "openstreetmap_h3:latest");
                return command;
            }
            command.add("mschilde/osmium-tool");
        } else if (source.isRemote()) {
            Collections.addAll(command, "env", "CURL_HOME=" + source.curlHome());
        }
        command.add("/usr/bin/osmium");
        return command;
    }

    public static String getIndexType(File sourcePbfFile) {
        return getIndexType(PbfSource.local(sourcePbfFile));
    }

    private static String getIndexType(PbfSource source) {
        long sourceFileLength = source.length();
        if (sourceFileLength < 0) {
            return "flex_mem";
        }
        long maxMemory = Runtime.getRuntime().maxMemory();
        return sourceFileLength > maxMemory ? "dense_file_array" : "sparse_mem_array";
    }

    static void runProcess(Process process, String commandDescription) throws IOException, InterruptedException {
        int exitCode;
        try {
            exitCode = process.waitFor();
        } catch (InterruptedException e) {
            process.destroy();
            throw e;
        }
        if (log.isInfoEnabled()) {
            log.info(IOUtils.toString(process.getInputStream(), StandardCharsets.UTF_8));
        }
        if(log.isErrorEnabled()) {
            log.error(IOUtils.toString(process.getErrorStream(), StandardCharsets.UTF_8));
        }
        if (exitCode != 0) {
            throw new IllegalStateException("exit code " + exitCode + " command: " + commandDescription);
        }
    }
}
