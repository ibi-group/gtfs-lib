package com.conveyal.gtfs.loader;

import com.conveyal.gtfs.TestUtils;
import com.conveyal.gtfs.util.InvalidNamespaceException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

import static com.conveyal.gtfs.GTFS.makeSnapshot;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * CRUD tests for GTFS-Pathways entities (levels, pathways and stops#level_id) through {@link JdbcTableWriter}, as used
 * by the editor.
 */
public class JDBCTableWriterPathwaysTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static String testDBName;
    private static DataSource testDataSource;
    private static String testNamespace;

    @BeforeAll
    static void setUpClass() throws SQLException {
        testDBName = TestUtils.generateNewDB();
        String dbConnectionUrl = String.format("jdbc:postgresql://localhost/%s", testDBName);
        testDataSource = TestUtils.createTestDataSource(dbConnectionUrl);
        try (Connection connection = testDataSource.getConnection()) {
            connection.createStatement().execute(JdbcGtfsLoader.getCreateFeedRegistrySQL());
            connection.commit();
        }
        // Create an empty snapshot to create a new namespace and all the tables.
        FeedLoadResult result = makeSnapshot(null, testDataSource, false);
        testNamespace = result.uniqueIdentifier;
    }

    @AfterAll
    static void tearDownClass() {
        TestUtils.dropDB(testDBName);
    }

    private static JdbcTableWriter writer(Table table) throws InvalidNamespaceException {
        return new JdbcTableWriter(table, testDataSource, testNamespace);
    }

    private static int create(Table table, String json) throws Exception {
        JsonNode created = MAPPER.readTree(writer(table).create(json, true));
        return created.get("id").asInt();
    }

    private static String levelJson(String levelId, double levelIndex, String levelName) {
        return String.format(
            "{\"level_id\":\"%s\",\"level_index\":%s,\"level_name\":\"%s\"}",
            levelId, levelIndex, levelName
        );
    }

    private static String stopJson(String stopId, int locationType, String parentStation, String levelId) {
        return String.format(
            "{\"stop_id\":\"%s\",\"stop_code\":null,\"stop_name\":\"%s\",\"stop_desc\":null," +
                "\"stop_lat\":4.6,\"stop_lon\":-74.08,\"zone_id\":null,\"stop_url\":null,\"location_type\":%d," +
                "\"parent_station\":%s,\"stop_timezone\":null,\"wheelchair_boarding\":1,\"platform_code\":null," +
                "\"level_id\":%s,\"stop_area_ids\":null}",
            stopId,
            stopId,
            locationType,
            parentStation == null ? "null" : "\"" + parentStation + "\"",
            levelId == null ? "null" : "\"" + levelId + "\""
        );
    }

    private static String pathwayJson(String pathwayId, String fromStopId, String toStopId, int mode) {
        return String.format(
            "{\"pathway_id\":\"%s\",\"from_stop_id\":\"%s\",\"to_stop_id\":\"%s\",\"pathway_mode\":%d," +
                "\"is_bidirectional\":1,\"length\":12.5,\"traversal_time\":20,\"stair_count\":-12," +
                "\"max_slope\":null,\"min_width\":1.2,\"signposted_as\":\"Platforms\"," +
                "\"reversed_signposted_as\":\"Exit\"}",
            pathwayId, fromStopId, toStopId, mode
        );
    }

    private static int count(String sql) throws SQLException {
        try (Connection connection = testDataSource.getConnection()) {
            java.sql.ResultSet resultSet = connection.createStatement().executeQuery(sql);
            resultSet.next();
            return resultSet.getInt(1);
        }
    }

    @Test
    void canCreateUpdateAndDeleteLevelsPathwaysAndStopLevels() throws Exception {
        int streetLevelId = create(Table.LEVELS, levelJson("street", 0, "Street"));
        create(Table.LEVELS, levelJson("platforms", -1, "Platforms"));
        create(Table.STOPS, stopJson("station", 1, null, null));
        create(Table.STOPS, stopJson("entrance", 2, "station", "street"));
        int platformStopId = create(Table.STOPS, stopJson("platform", 0, "station", "platforms"));
        int pathwayId = create(Table.PATHWAYS, pathwayJson("stairs", "entrance", "platform", 2));

        assertEquals(1, count(String.format(
            "select count(*) from %s.pathways where pathway_id = 'stairs' and stair_count = -12 and length = 12.5",
            testNamespace
        )));
        assertEquals(1, count(String.format(
            "select count(*) from %s.stops where stop_id = 'platform' and level_id = 'platforms'",
            testNamespace
        )));

        // A stop referenced by a pathway must not be deleted.
        assertThrows(SQLException.class, () -> writer(Table.STOPS).delete(platformStopId, true));
        // A level referenced by a stop must not be deleted.
        assertThrows(SQLException.class, () -> writer(Table.LEVELS).delete(streetLevelId, true));

        // Renaming a level updates the stops that reference it.
        writer(Table.LEVELS).update(streetLevelId, levelJson("ground", 0, "Ground"), true);
        assertEquals(1, count(String.format(
            "select count(*) from %s.stops where stop_id = 'entrance' and level_id = 'ground'",
            testNamespace
        )));

        // Renaming a stop updates the pathways that reference it.
        writer(Table.STOPS).update(platformStopId, stopJson("platform_a", 0, "station", "platforms"), true);
        assertEquals(1, count(String.format(
            "select count(*) from %s.pathways where pathway_id = 'stairs' and to_stop_id = 'platform_a'",
            testNamespace
        )));

        // Once the pathway is gone, the stop can be deleted.
        writer(Table.PATHWAYS).delete(pathwayId, true);
        writer(Table.STOPS).delete(platformStopId, true);
        assertEquals(0, count(String.format("select count(*) from %s.pathways", testNamespace)));
        assertEquals(0, count(String.format(
            "select count(*) from %s.stops where stop_id = 'platform_a'",
            testNamespace
        )));
    }
}
