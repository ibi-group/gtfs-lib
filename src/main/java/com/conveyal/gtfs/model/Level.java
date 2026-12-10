package com.conveyal.gtfs.model;

import com.conveyal.gtfs.GTFSFeed;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Iterator;

/**
 * A level within a station, as defined in levels.txt (GTFS-Pathways).
 * See https://gtfs.org/schedule/reference/#levelstxt
 */
public class Level extends Entity {

    private static final long serialVersionUID = 6283071538194622031L;
    public String level_id;
    public double level_index;
    public String level_name;
    public String feed_id;

    public static final String TABLE_NAME = "levels";
    public static final String LEVEL_ID_NAME = "level_id";
    public static final String LEVEL_INDEX_NAME = "level_index";
    public static final String LEVEL_NAME_NAME = "level_name";

    @Override
    public String getId () {
        return level_id;
    }

    /**
     * Sets the parameters for a prepared statement following the parameter order defined in
     * {@link com.conveyal.gtfs.loader.Table#LEVELS}. JDBC prepared statement parameters use a one-based index.
     */
    @Override
    public void setStatementParameters(PreparedStatement statement, boolean setDefaultId) throws SQLException {
        int oneBasedIndex = 1;
        if (!setDefaultId) statement.setInt(oneBasedIndex++, id);
        statement.setString(oneBasedIndex++, level_id);
        setOptionalDoubleParameter(statement, oneBasedIndex++, level_index);
        statement.setString(oneBasedIndex, level_name);
    }

    public static class Loader extends Entity.Loader<Level> {

        public Loader(GTFSFeed feed) {
            super(feed, TABLE_NAME);
        }

        @Override
        protected boolean isRequired() {
            return false;
        }

        @Override
        public void loadOneRow() throws IOException {
            Level level = new Level();
            level.id = row + 1; // offset line number by 1 to account for 0-based row index
            level.level_id = getStringField(LEVEL_ID_NAME, true);
            level.level_index = getDoubleField(LEVEL_INDEX_NAME, true, -Double.MAX_VALUE, Double.MAX_VALUE);
            level.level_name = getStringField(LEVEL_NAME_NAME, false);
            level.feed = feed;
            level.feed_id = feed.feedId;
            // Attempting to put a null key or value will cause an NPE in BTreeMap
            if (level.level_id != null) feed.levels.put(level.level_id, level);
        }
    }

    public static class Writer extends Entity.Writer<Level> {
        public Writer(GTFSFeed feed) {
            super(feed, TABLE_NAME);
        }

        @Override
        public void writeHeaders() throws IOException {
            writer.writeRecord(new String[] {LEVEL_ID_NAME, LEVEL_INDEX_NAME, LEVEL_NAME_NAME});
        }

        @Override
        public void writeOneRow(Level level) throws IOException {
            writeStringField(level.level_id);
            writeOptionalDoubleField(level.level_index);
            writeStringField(level.level_name);
            endRecord();
        }

        @Override
        public Iterator<Level> iterator() {
            return this.feed.levels.values().iterator();
        }
    }
}
