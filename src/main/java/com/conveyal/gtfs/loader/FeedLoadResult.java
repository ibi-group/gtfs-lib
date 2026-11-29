package com.conveyal.gtfs.loader;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * An instance of this class is returned by the GTFS feed loading method.
 * It provides a summary of what happened during the loading process.
 * It also provides the unique name that was assigned to this feed by the loader.
 * That unique name is the name of a database schema including all the tables loaded from this feed.
 *
 * Ignore unknown properties on deserialization to avoid conflicts with past versions. FIXME
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class FeedLoadResult implements Serializable {

    private static final long serialVersionUID = 1L;
    public String filename;
    public String uniqueIdentifier;
    public int errorCount;
    public String fatalException;

    public TableLoadResult agency;
    public TableLoadResult bookingRules;
    public TableLoadResult calendar;
    public TableLoadResult calendarDates;
    public TableLoadResult fareAttributes;
    public TableLoadResult fareRules;
    public TableLoadResult feedInfo;
    public TableLoadResult frequencies;
    public TableLoadResult locations;
    public TableLoadResult locationShapes;
    public TableLoadResult patterns;
    public TableLoadResult routes;
    public TableLoadResult shapes;
    public TableLoadResult locationGroup;
    public TableLoadResult locationGroupStops;
    public TableLoadResult stops;
    public TableLoadResult stopTimes;
    public TableLoadResult transfers;
    public TableLoadResult levels;
    public TableLoadResult pathways;
    public TableLoadResult trips;
    public TableLoadResult translations;
    public TableLoadResult attributions;

    // Fares v2.
    public TableLoadResult areas;
    public TableLoadResult stopAreas;
    public TableLoadResult fareMedias;
    public TableLoadResult fareProducts;
    public TableLoadResult timeFrames;
    public TableLoadResult fareLegRules;
    public TableLoadResult fareLegJoinRules;
    public TableLoadResult fareTransferRules;
    public TableLoadResult networks;
    public TableLoadResult routeNetworks;
    public TableLoadResult riderCategories;

    public long loadTimeMillis;
    public long completionTime;

    public FeedLoadResult () {
        this(false);
    }

    /**
     * Optional constructor to generate blank table load results on instantiation.
     */
    public FeedLoadResult (boolean constructTableResults) {
        agency = new TableLoadResult();
        bookingRules = new TableLoadResult();
        calendar = new TableLoadResult();
        calendarDates = new TableLoadResult();
        fareAttributes = new TableLoadResult();
        fareRules = new TableLoadResult();
        feedInfo = new TableLoadResult();
        frequencies = new TableLoadResult();
        locations = new TableLoadResult();
        locationShapes = new TableLoadResult();
        routes = new TableLoadResult();
        shapes = new TableLoadResult();
        locationGroup = new TableLoadResult();
        locationGroupStops = new TableLoadResult();
        stops = new TableLoadResult();
        stopTimes = new TableLoadResult();
        transfers = new TableLoadResult();
        levels = new TableLoadResult();
        pathways = new TableLoadResult();
        trips = new TableLoadResult();
        translations = new TableLoadResult();
        attributions = new TableLoadResult();

        // Fares v2.
        areas = new TableLoadResult();
        stopAreas = new TableLoadResult();
        fareMedias = new TableLoadResult();
        fareProducts = new TableLoadResult();
        timeFrames = new TableLoadResult();
        fareLegRules = new TableLoadResult();
        fareLegJoinRules = new TableLoadResult();
        fareTransferRules = new TableLoadResult();
        networks = new TableLoadResult();
        routeNetworks = new TableLoadResult();
        riderCategories = new TableLoadResult();
    }

    /**
     * Under the GTFS Flex spec, there is no value that definitively defines a flex feed. It is therefore assumed that
     * if any of these flex only tables are populated, the feed is a GTFS Flex feed.
     */
    public boolean isGTFSFlex() {
        return
            (bookingRules != null && bookingRules.rowCount > 0) ||
            (locations != null && locations.rowCount > 0) ||
            (locationGroup != null && locationGroup.rowCount > 0) ||
            (locationGroupStops != null && locationGroupStops.rowCount > 0) ||
            (locationShapes != null && locationShapes.rowCount > 0);
    }
}
