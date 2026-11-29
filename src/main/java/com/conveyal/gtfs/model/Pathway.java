package com.conveyal.gtfs.model;

import com.conveyal.gtfs.GTFSFeed;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Iterator;

/**
 * A pathway linking two locations within a station, as defined in pathways.txt (GTFS-Pathways).
 * See https://gtfs.org/schedule/reference/#pathwaystxt
 */
public class Pathway extends Entity {

    private static final long serialVersionUID = -3117264930851625518L;
    public String pathway_id;
    public String from_stop_id;
    public String to_stop_id;
    public int pathway_mode;
    public int is_bidirectional;
    public double length;
    public int traversal_time;
    public int stair_count;
    public double max_slope;
    public double min_width;
    public String signposted_as;
    public String reversed_signposted_as;
    public String feed_id;

    public static final String TABLE_NAME = "pathways";
    public static final String PATHWAY_ID_NAME = "pathway_id";
    public static final String FROM_STOP_ID_NAME = "from_stop_id";
    public static final String TO_STOP_ID_NAME = "to_stop_id";
    public static final String PATHWAY_MODE_NAME = "pathway_mode";
    public static final String IS_BIDIRECTIONAL_NAME = "is_bidirectional";
    public static final String LENGTH_NAME = "length";
    public static final String TRAVERSAL_TIME_NAME = "traversal_time";
    public static final String STAIR_COUNT_NAME = "stair_count";
    public static final String MAX_SLOPE_NAME = "max_slope";
    public static final String MIN_WIDTH_NAME = "min_width";
    public static final String SIGNPOSTED_AS_NAME = "signposted_as";
    public static final String REVERSED_SIGNPOSTED_AS_NAME = "reversed_signposted_as";

    /** Highest pathway_mode defined by the spec (7 = exit gate). */
    public static final int MAX_PATHWAY_MODE = 7;

    @Override
    public String getId () {
        return pathway_id;
    }

    /**
     * Sets the parameters for a prepared statement following the parameter order defined in
     * {@link com.conveyal.gtfs.loader.Table#PATHWAYS}. JDBC prepared statement parameters use a one-based index.
     */
    @Override
    public void setStatementParameters(PreparedStatement statement, boolean setDefaultId) throws SQLException {
        int oneBasedIndex = 1;
        if (!setDefaultId) statement.setInt(oneBasedIndex++, id);
        statement.setString(oneBasedIndex++, pathway_id);
        statement.setString(oneBasedIndex++, from_stop_id);
        statement.setString(oneBasedIndex++, to_stop_id);
        setIntParameter(statement, oneBasedIndex++, pathway_mode);
        setIntParameter(statement, oneBasedIndex++, is_bidirectional);
        setOptionalDoubleParameter(statement, oneBasedIndex++, length);
        setIntParameter(statement, oneBasedIndex++, traversal_time);
        setIntParameter(statement, oneBasedIndex++, stair_count);
        setOptionalDoubleParameter(statement, oneBasedIndex++, max_slope);
        setOptionalDoubleParameter(statement, oneBasedIndex++, min_width);
        statement.setString(oneBasedIndex++, signposted_as);
        statement.setString(oneBasedIndex, reversed_signposted_as);
    }

    public static class Loader extends Entity.Loader<Pathway> {

        public Loader(GTFSFeed feed) {
            super(feed, TABLE_NAME);
        }

        @Override
        protected boolean isRequired() {
            return false;
        }

        @Override
        public void loadOneRow() throws IOException {
            Pathway pathway = new Pathway();
            pathway.id = row + 1; // offset line number by 1 to account for 0-based row index
            pathway.pathway_id = getStringField(PATHWAY_ID_NAME, true);
            pathway.from_stop_id = getStringField(FROM_STOP_ID_NAME, true);
            pathway.to_stop_id = getStringField(TO_STOP_ID_NAME, true);
            pathway.pathway_mode = getIntField(PATHWAY_MODE_NAME, true, 1, MAX_PATHWAY_MODE);
            pathway.is_bidirectional = getIntField(IS_BIDIRECTIONAL_NAME, true, 0, 1);
            pathway.length = getDoubleField(LENGTH_NAME, false, 0, Double.MAX_VALUE);
            pathway.traversal_time = getIntField(TRAVERSAL_TIME_NAME, false, 1, Integer.MAX_VALUE, INT_MISSING);
            // stair_count is negative when the stairs go down from from_stop_id to to_stop_id.
            pathway.stair_count = getIntField(
                STAIR_COUNT_NAME, false, Integer.MIN_VALUE + 1, Integer.MAX_VALUE, INT_MISSING
            );
            pathway.max_slope = getDoubleField(MAX_SLOPE_NAME, false, -Double.MAX_VALUE, Double.MAX_VALUE);
            pathway.min_width = getDoubleField(MIN_WIDTH_NAME, false, 0, Double.MAX_VALUE);
            pathway.signposted_as = getStringField(SIGNPOSTED_AS_NAME, false);
            pathway.reversed_signposted_as = getStringField(REVERSED_SIGNPOSTED_AS_NAME, false);

            getRefField(FROM_STOP_ID_NAME, false, feed.stops);
            getRefField(TO_STOP_ID_NAME, false, feed.stops);

            pathway.feed = feed;
            pathway.feed_id = feed.feedId;
            // Attempting to put a null key or value will cause an NPE in BTreeMap
            if (pathway.pathway_id != null) feed.pathways.put(pathway.pathway_id, pathway);
        }
    }

    public static class Writer extends Entity.Writer<Pathway> {
        public Writer(GTFSFeed feed) {
            super(feed, TABLE_NAME);
        }

        @Override
        public void writeHeaders() throws IOException {
            writer.writeRecord(new String[] {
                PATHWAY_ID_NAME,
                FROM_STOP_ID_NAME,
                TO_STOP_ID_NAME,
                PATHWAY_MODE_NAME,
                IS_BIDIRECTIONAL_NAME,
                LENGTH_NAME,
                TRAVERSAL_TIME_NAME,
                STAIR_COUNT_NAME,
                MAX_SLOPE_NAME,
                MIN_WIDTH_NAME,
                SIGNPOSTED_AS_NAME,
                REVERSED_SIGNPOSTED_AS_NAME
            });
        }

        @Override
        public void writeOneRow(Pathway pathway) throws IOException {
            writeStringField(pathway.pathway_id);
            writeStringField(pathway.from_stop_id);
            writeStringField(pathway.to_stop_id);
            writeIntField(pathway.pathway_mode);
            writeIntField(pathway.is_bidirectional);
            writeOptionalDoubleField(pathway.length);
            writeIntField(pathway.traversal_time);
            writeIntField(pathway.stair_count);
            writeOptionalDoubleField(pathway.max_slope);
            writeOptionalDoubleField(pathway.min_width);
            writeStringField(pathway.signposted_as);
            writeStringField(pathway.reversed_signposted_as);
            endRecord();
        }

        @Override
        public Iterator<Pathway> iterator() {
            return this.feed.pathways.values().iterator();
        }
    }
}
