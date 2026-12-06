package com.github.isuhorukov.osm.pgsnapshot;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;

import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

final class PostgisTestContainer {

    private static final ImageFromDockerfile IMAGE = new ImageFromDockerfile()
            .withDockerfile(Path.of("../postgis_docker-master/Dockerfile"));

    static GenericContainer<?> start(String password) {
        assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is required");
        GenericContainer<?> postgis = new GenericContainer<>(IMAGE)
                .withEnv("POSTGRES_PASSWORD", password)
                .withExposedPorts(5432)
                .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\s", 2)
                        .withStartupTimeout(Duration.ofMinutes(2)));
        postgis.start();
        return postgis;
    }
}
