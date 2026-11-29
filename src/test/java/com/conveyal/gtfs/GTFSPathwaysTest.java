package com.conveyal.gtfs;

import com.conveyal.gtfs.loader.FeedLoadResult;
import com.conveyal.gtfs.model.Level;
import com.conveyal.gtfs.model.Pathway;
import com.conveyal.gtfs.model.Stop;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.sql.DataSource;
import java.io.File;
import java.io.IOException;
import java.util.stream.Stream;
import java.util.zip.ZipFile;

import static com.conveyal.gtfs.GTFS.load;
import static com.conveyal.gtfs.GTFS.makeSnapshot;
import static com.conveyal.gtfs.GTFS.validate;
import static com.conveyal.gtfs.TestUtils.JDBC_URL;
import static com.conveyal.gtfs.TestUtils.assertThatSqlCountQueryYieldsExpectedCount;
import static com.conveyal.gtfs.TestUtils.checkFileTestCase;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for GTFS-Pathways support (levels.txt, pathways.txt and stops.txt#level_id): loading into the database,
 * snapshotting, exporting and the MapDB round trip.
 */
public class GTFSPathwaysTest {

    private static final String FOLDER_NAME = "fake-agency-with-pathways";

    private static String zipFileName;
    private static String dbName;
    private static DataSource dataSource;
    private static FeedLoadResult loadResult;
    private static String loadedNamespace;
    private static String snapshotNamespace;
    private static File mapDbOutputZip;
    private static File snapshotExportZip;

    @BeforeAll
    static void setUp() throws IOException {
        zipFileName = TestUtils.zipFolderFiles(FOLDER_NAME, true);
        dbName = TestUtils.generateNewDB();
        dataSource = TestUtils.createTestDataSource(String.format("%s/%s", JDBC_URL, dbName));
        // Load feed into the database and validate it.
        loadResult = load(zipFileName, dataSource);
        loadedNamespace = loadResult.uniqueIdentifier;
        validate(loadedNamespace, dataSource);
        // Make a snapshot (as the editor does) and export it.
        FeedLoadResult snapshotResult = makeSnapshot(loadedNamespace, dataSource, false);
        snapshotNamespace = snapshotResult.uniqueIdentifier;
        snapshotExportZip = TestUtils.exportGtfs(snapshotNamespace, dataSource, false, true);

        // Round trip through GTFSFeed (MapDB).
        mapDbOutputZip = File.createTempFile("pathways-output", ".zip");
        mapDbOutputZip.delete();
        GTFSFeed feed = GTFSFeed.fromFile(zipFileName);
        feed.toFile(mapDbOutputZip.getAbsolutePath());
        feed.close();
    }

    @AfterAll
    static void tearDown() {
        TestUtils.dropDB(dbName);
        mapDbOutputZip.delete();
        snapshotExportZip.delete();
    }

    @Test
    void canLoadLevelsAndPathways() {
        assertNull(loadResult.fatalException);
        assertEquals(2, loadResult.levels.rowCount);
        assertEquals(4, loadResult.pathways.rowCount);
        assertThatSqlCountQueryYieldsExpectedCount(
            dataSource,
            String.format("select count(*) from %s.stops where level_id = 'L1'", loadedNamespace),
            2
        );
    }

    @Test
    void hasNoReferentialIntegrityErrorsForValidPathways() {
        assertThatSqlCountQueryYieldsExpectedCount(
            dataSource,
            String.format(
                "select count(*) from %s.errors where error_type = 'REFERENTIAL_INTEGRITY' and entity_type in ('Level', 'Pathway', 'Stop')",
                loadedNamespace
            ),
            0
        );
    }

    @Test
    void snapshotContainsLevelsAndPathways() {
        assertThatSqlCountQueryYieldsExpectedCount(
            dataSource,
            String.format("select count(*) from %s.levels", snapshotNamespace),
            2
        );
        assertThatSqlCountQueryYieldsExpectedCount(
            dataSource,
            String.format("select count(*) from %s.pathways", snapshotNamespace),
            4
        );
        assertThatSqlCountQueryYieldsExpectedCount(
            dataSource,
            String.format("select count(*) from %s.stops where level_id is not null", snapshotNamespace),
            4
        );
    }

    /**
     * Expected content shared by the database export and the MapDB round trip. Numeric values are compared in the
     * format written by the database export (no rounding, no trailing zeros). Decimal values in the fixture are
     * exactly representable as binary doubles, because PostgreSQL versions before 12 export values such as 0.08 with
     * extra digits (0.0800000000000000017).
     */
    private static Stream<Arguments> createFileTestCases() {
        return Stream.of(
            Arguments.of(new TestUtils.FileTestCase(
                "levels.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Level.LEVEL_ID_NAME, "L1"),
                    new TestUtils.DataExpectation(Level.LEVEL_INDEX_NAME, "-1.5"),
                    new TestUtils.DataExpectation(Level.LEVEL_NAME_NAME, "Platform level")
                }
            )),
            Arguments.of(new TestUtils.FileTestCase(
                "pathways.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Pathway.PATHWAY_ID_NAME, "stairs_1"),
                    new TestUtils.DataExpectation(Pathway.FROM_STOP_ID_NAME, "node_1"),
                    new TestUtils.DataExpectation(Pathway.TO_STOP_ID_NAME, "1234"),
                    new TestUtils.DataExpectation(Pathway.PATHWAY_MODE_NAME, "2"),
                    new TestUtils.DataExpectation(Pathway.IS_BIDIRECTIONAL_NAME, "1"),
                    new TestUtils.DataExpectation(Pathway.STAIR_COUNT_NAME, "-20"),
                    new TestUtils.DataExpectation(Pathway.MIN_WIDTH_NAME, "1.5"),
                    new TestUtils.DataExpectation(Pathway.SIGNPOSTED_AS_NAME, "To trains"),
                    new TestUtils.DataExpectation(Pathway.REVERSED_SIGNPOSTED_AS_NAME, "Exit"),
                    new TestUtils.DataExpectation(Pathway.TRAVERSAL_TIME_NAME, "")
                }
            )),
            Arguments.of(new TestUtils.FileTestCase(
                "pathways.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Pathway.PATHWAY_ID_NAME, "walkway_1"),
                    new TestUtils.DataExpectation(Pathway.PATHWAY_MODE_NAME, "1"),
                    new TestUtils.DataExpectation(Pathway.LENGTH_NAME, "25.5"),
                    new TestUtils.DataExpectation(Pathway.TRAVERSAL_TIME_NAME, "30")
                }
            )),
            Arguments.of(new TestUtils.FileTestCase(
                "pathways.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Pathway.PATHWAY_ID_NAME, "ramp_1"),
                    new TestUtils.DataExpectation(Pathway.IS_BIDIRECTIONAL_NAME, "0"),
                    new TestUtils.DataExpectation(Pathway.MAX_SLOPE_NAME, "0.125")
                }
            )),
            // Stop 1234 is also part of stop_areas.txt, which uses a different stops loading/export path.
            Arguments.of(new TestUtils.FileTestCase(
                "stops.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Stop.STOP_ID_FIELD, "1234"),
                    new TestUtils.DataExpectation(Stop.LEVEL_ID_FIELD, "L1")
                }
            )),
            Arguments.of(new TestUtils.FileTestCase(
                "stops.txt",
                new TestUtils.DataExpectation[] {
                    new TestUtils.DataExpectation(Stop.STOP_ID_FIELD, "node_1"),
                    new TestUtils.DataExpectation(Stop.LOCATION_TYPE_FIELD, "3"),
                    new TestUtils.DataExpectation(Stop.LEVEL_ID_FIELD, "L0")
                }
            ))
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("createFileTestCases")
    void canExportPathwaysFromSnapshot(TestUtils.FileTestCase fileTestCase) throws IOException {
        assertTrue(snapshotExportZip.exists());
        try (ZipFile zip = new ZipFile(snapshotExportZip)) {
            checkFileTestCase(zip, fileTestCase);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("createFileTestCases")
    void canDoRoundTripLoadAndWriteToZipFile(TestUtils.FileTestCase fileTestCase) throws IOException {
        assertTrue(mapDbOutputZip.exists());
        try (ZipFile zip = new ZipFile(mapDbOutputZip)) {
            checkFileTestCase(zip, fileTestCase);
        }
    }
}
