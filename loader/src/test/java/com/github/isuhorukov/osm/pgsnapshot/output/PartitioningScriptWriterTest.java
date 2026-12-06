package com.github.isuhorukov.osm.pgsnapshot.output;

import com.github.isuhorukov.osm.pgsnapshot.TableAccessMethod;
import com.github.isuhorukov.osm.pgsnapshot.model.statistics.BlockStat;
import com.github.isuhorukov.osm.pgsnapshot.model.statistics.Stat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.github.isuhorukov.osm.pgsnapshot.TableAccessMethod.DEFAULT;
import static org.junit.jupiter.api.Assertions.*;

class PartitioningScriptWriterTest {

    @TempDir
    Path tempDir;

    private File prepareResultDir() {
        File resultDir = tempDir.toFile();
        ResultLayout.prepareResultDirectories(resultDir, true, false);
        return resultDir;
    }

    private BlockStat blockWithNodes(long id, Map<Short, Stat> nodeStat) {
        BlockStat b = new BlockStat(id);
        b.setNodeCount(10);
        b.setNodeStat(nodeStat);
        return b;
    }

    private BlockStat blockWithWays(long id, Map<Short, Stat> wayStat) {
        BlockStat b = new BlockStat(id);
        b.setWayCount(10);
        b.setWayStat(wayStat);
        return b;
    }

    private Stat singleStat(short h33) {
        Stat s = new Stat(h33);
        s.incrementCount();
        s.incrementSize(1000000);
        return s;
    }

    @Test
    void savePartitioningScripts_relationBlock_isSkipped() {
        File resultDir = prepareResultDir();

        BlockStat relBlock = new BlockStat(0L);
        relBlock.setRelationCount(5);

        // must include a way block so distributeH33ByPartitionsForWays doesn't fail
        BlockStat wayBlock = blockWithWays(1L, Collections.singletonMap((short) 100, singleStat((short) 100)));

        // relation block should be silently skipped — no exception
        assertDoesNotThrow(() -> PartitioningScriptWriter.savePartitioningScripts(
                resultDir, 1, 0.48, List.of(relBlock, wayBlock), DEFAULT));
    }

    @Test
    void savePartitioningScripts_mixedNodeAndWayBlock_throwsIllegalState() {
        File resultDir = prepareResultDir();

        BlockStat mixedBlock = new BlockStat(0L);
        mixedBlock.setNodeCount(5);
        mixedBlock.setWayCount(5);
        List<BlockStat> blocks = List.of(mixedBlock);

        assertThrows(IllegalStateException.class, () ->
                PartitioningScriptWriter.savePartitioningScripts(resultDir, 1, 0.48, blocks, DEFAULT));
    }

    @Test
    void savePartitioningScripts_nodeBlockWithNullStat_isSkipped() {
        File resultDir = prepareResultDir();

        BlockStat nodeBlockNullStat = new BlockStat(0L);
        nodeBlockNullStat.setNodeCount(5);
        // nodeStat is null — should be skipped without exception

        // must include a way block so distributeH33ByPartitionsForWays doesn't fail
        BlockStat wayBlock = blockWithWays(1L, Collections.singletonMap((short) 100, singleStat((short) 100)));

        assertDoesNotThrow(() -> PartitioningScriptWriter.savePartitioningScripts(
                resultDir, 1, 0.48, List.of(nodeBlockNullStat, wayBlock), DEFAULT));
    }

    @Test
    void savePartitioningScripts_wayBlockWithNullStat_isSkipped() {
        File resultDir = prepareResultDir();

        // wayStat is null — should be skipped; the non-null way block provides the required stats
        BlockStat wayBlockNullStat = new BlockStat(0L);
        wayBlockNullStat.setWayCount(5);

        BlockStat wayBlock = blockWithWays(1L, Collections.singletonMap((short) 100, singleStat((short) 100)));

        assertDoesNotThrow(() -> PartitioningScriptWriter.savePartitioningScripts(
                resultDir, 1, 0.48, List.of(wayBlockNullStat, wayBlock), DEFAULT));
    }

    @Test
    void savePartitioningScripts_blockWithNoContent_throwsIllegalState() {
        File resultDir = prepareResultDir();

        BlockStat emptyBlock = new BlockStat(0L);
        // nodeCount=0, wayCount=0, relationCount=0 — should throw
        List<BlockStat> blocks = List.of(emptyBlock);

        assertThrows(IllegalStateException.class, () ->
                PartitioningScriptWriter.savePartitioningScripts(resultDir, 1, 0.48, blocks, DEFAULT));
    }

    @Test
    void savePartitioningScripts_nodeBlocks_createsSqlScripts() {
        File resultDir = prepareResultDir();

        Map<Short, Stat> nodeStat = new HashMap<>();
        nodeStat.put((short) 100, singleStat((short) 100));
        nodeStat.put((short) 200, singleStat((short) 200));
        BlockStat nodeBlock = blockWithNodes(0L, nodeStat);

        // must include a way block so distributeH33ByPartitionsForWays doesn't fail
        BlockStat wayBlock = blockWithWays(1L, Collections.singletonMap((short) 100, singleStat((short) 100)));

        assertDoesNotThrow(() -> PartitioningScriptWriter.savePartitioningScripts(
                resultDir, 1, 0.48, List.of(nodeBlock, wayBlock), DEFAULT));

        File[] sqlFiles = new File(resultDir, ResultLayout.SQL_DIR).listFiles(
                (d, name) -> name.startsWith("nodes_import_"));
        assertNotNull(sqlFiles);
        assertTrue(sqlFiles.length > 0);
    }

    @Test
    void savePartitioningScripts_wayBlocks_createsSqlScripts() {
        File resultDir = prepareResultDir();

        Map<Short, Stat> wayStat = new HashMap<>();
        wayStat.put((short) 100, singleStat((short) 100));
        BlockStat wayBlock = blockWithWays(0L, wayStat);

        assertDoesNotThrow(() -> PartitioningScriptWriter.savePartitioningScripts(
                resultDir, 1, 0.48, List.of(wayBlock), DEFAULT));

        File[] sqlFiles = new File(resultDir, ResultLayout.SQL_DIR).listFiles(
                (d, name) -> name.startsWith("ways_import_"));
        assertNotNull(sqlFiles);
        assertTrue(sqlFiles.length > 0);
    }

    @Test
    void savePartitioningScripts_customMethod_appliedToPartitions() throws Exception {
        File resultDir = prepareResultDir();

        Map<Short, Stat> wayStat = new HashMap<>();
        wayStat.put((short) 100, singleStat((short) 100));
        BlockStat wayBlock = blockWithWays(0L, wayStat);

        TableAccessMethod storage = TableAccessMethod.fromOptions("vexec_parquet", null);
        PartitioningScriptWriter.savePartitioningScripts(resultDir, 1, 0.48, List.of(wayBlock), storage);
        assertTrue(Files.readString(tempDir.resolve("sql/ways_import_000.sql")).contains("USING \"vexec_parquet\";"));
        assertTrue(Files.readString(tempDir.resolve("static/multipolygon_tables.sql")).contains("USING \"vexec_parquet\";"));
    }

    @Test
    void savePartitioningScripts_updatable_nodePartitionForEveryWayPartition() throws Exception {
        File plainDir = new File(tempDir.toFile(), "plain");
        File updatableDir = new File(tempDir.toFile(), "updatable");
        ResultLayout.prepareResultDirectories(plainDir, true, false);
        ResultLayout.prepareResultDirectories(updatableDir, true, false);
        Map<Short, Stat> wayStat = new HashMap<>();
        wayStat.put((short) -31635, singleStat((short) -31635));
        wayStat.put((short) 24898, singleStat((short) 24898));
        List<BlockStat> blocks = List.of(blockWithWays(0L, wayStat),
                blockWithNodes(1L, Collections.singletonMap((short) 24898, singleStat((short) 24898))));

        PartitioningScriptWriter.savePartitioningScripts(plainDir, 1, 0.48, blocks, DEFAULT);
        PartitioningScriptWriter.savePartitioningScripts(updatableDir, 1, 0.48, blocks, DEFAULT, true);

        String plainNodes = java.nio.file.Files.readString(new File(plainDir, "sql/nodes_import_000.sql").toPath());
        String updatableNodes = java.nio.file.Files.readString(new File(updatableDir, "sql/nodes_import_000.sql").toPath());
        String updatableWays = java.nio.file.Files.readString(new File(updatableDir, "sql/ways_import_000.sql").toPath());
        assertEquals(1, plainNodes.split("CREATE TABLE", -1).length - 1, plainNodes);
        assertEquals(2, updatableNodes.split("CREATE TABLE", -1).length - 1, updatableNodes);
        assertEquals(2, updatableWays.split("CREATE TABLE", -1).length - 1, updatableWays);
        assertEquals(1, updatableNodes.split("COPY", -1).length - 1, updatableNodes);
        assertTrue(updatableNodes.contains("(h3_3,h3_8,id,geom,tags,version)"), updatableNodes);
    }
}
