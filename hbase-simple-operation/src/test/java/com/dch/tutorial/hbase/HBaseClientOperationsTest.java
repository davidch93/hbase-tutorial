package com.dch.tutorial.hbase;

import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the whole example against an in-process HBase mini cluster.
 */
class HBaseClientOperationsTest {

    private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();
    private static final TableName USER = TableName.valueOf("user");

    @BeforeAll
    static void start() throws Exception {
        UTIL.startMiniCluster();
    }

    @AfterAll
    static void stop() throws Exception {
        UTIL.shutdownMiniCluster();
    }

    @Test
    void runsEveryStepAndDropsTheTable() throws Exception {
        PrintStream original = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (Connection connection = ConnectionFactory.createConnection(UTIL.getConfiguration())) {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            new HBaseClientOperations().run(connection);
        } finally {
            System.setOut(original);
        }
        String out = captured.toString(StandardCharsets.UTF_8);

        assertTrue(out.contains("*** GET ~fetching row 1 in name:first~ ***"), out);
        assertTrue(out.contains("Fetched value: Marcel"), out);
        assertTrue(out.contains("*** SCAN ~fetching all data in name:last~ ***"), out);
        for (String last : new String[]{"Haddad", "Holtz", "McKeeleen", "Schroeder", "Burton", "Ingram"}) {
            assertTrue(out.contains("Found row: " + last), out);
        }
        assertTrue(out.contains("contactInfo:email is equal with dwayne@fabrikam.com"), out);
        assertEquals(1, out.split("matched row: ", -1).length - 1, out);
        assertTrue(out.contains("dwayne@fabrikam.com"), out);

        try (Admin admin = UTIL.getConnection().getAdmin()) {
            assertFalse(admin.tableExists(USER));
        }
    }

    @Test
    void keepsAnExistingUserTable() throws Exception {
        byte[] family = org.apache.hadoop.hbase.util.Bytes.toBytes("name");
        byte[] row = org.apache.hadoop.hbase.util.Bytes.toBytes("keep");
        try (Connection connection = ConnectionFactory.createConnection(UTIL.getConfiguration());
             Admin admin = connection.getAdmin()) {
            UTIL.createTable(USER, new byte[][]{family, org.apache.hadoop.hbase.util.Bytes.toBytes("contactInfo")});
            try (org.apache.hadoop.hbase.client.Table table = connection.getTable(USER)) {
                table.put(new org.apache.hadoop.hbase.client.Put(row)
                        .addColumn(family, org.apache.hadoop.hbase.util.Bytes.toBytes("first"), row));
            }

            PrintStream original = System.out;
            try {
                System.setOut(new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8));
                new HBaseClientOperations().run(connection);
            } finally {
                System.setOut(original);
            }

            assertTrue(admin.tableExists(USER));
            try (org.apache.hadoop.hbase.client.Table table = connection.getTable(USER)) {
                assertTrue(table.exists(new org.apache.hadoop.hbase.client.Get(row)));
            }
            admin.disableTable(USER);
            admin.deleteTable(USER);
        }
    }

    @Test
    void failsWithinBoundedTimeWhenHBaseIsNotRunning() {
        org.apache.hadoop.conf.Configuration config = com.dch.tutorial.hbase.connection.ConnectionManager
                .createConfiguration();
        assertTrue(config.getInt("hbase.client.retries.number", 15) <= 3);
        // Point at a port nothing listens on, keeping every other setting as the example builds it.
        config.set("hbase.zookeeper.quorum", "localhost");
        config.setInt("hbase.zookeeper.property.clientPort", 1);

        long start = System.nanoTime();
        org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                () -> com.dch.tutorial.hbase.connection.ConnectionManager.getConnection(config));
        long seconds = java.util.concurrent.TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
        assertTrue(seconds < 60, "took " + seconds + " s");
    }
}
