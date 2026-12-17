package com.dch.tutorial.hbase.connection;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;

import java.io.IOException;

/**
 * Configuration to create HBase connection.
 *
 * @author David.Christianto
 */
public class ConnectionManager {

    /**
     * Build the client configuration. HBase retries 15 times by default, which takes minutes when it isn't
     * running, so the retries and the ZooKeeper recovery are limited here.
     *
     * @return The configuration.
     */
    public static Configuration createConfiguration() {
        Configuration config = HBaseConfiguration.create();
        config.setInt("hbase.client.retries.number", 3);
        config.setInt("zookeeper.recovery.retry", 1);
        return config;
    }

    /**
     * Open a connection and check that HBase answers. The caller closes the connection.
     *
     * @return An open connection.
     * @throws IOException When HBase can't be reached.
     */
    public static Connection getConnection() throws IOException {
        return getConnection(createConfiguration());
    }

    /**
     * Open a connection with the given configuration and check that HBase answers.
     *
     * @param config The configuration.
     * @return An open connection.
     * @throws IOException When HBase can't be reached.
     */
    public static Connection getConnection(Configuration config) throws IOException {
        Connection connection = ConnectionFactory.createConnection(config);
        try (Admin admin = connection.getAdmin()) {
            admin.getClusterMetrics();
            return connection;
        } catch (IOException | RuntimeException e) {
            connection.close();
            throw e;
        }
    }
}
