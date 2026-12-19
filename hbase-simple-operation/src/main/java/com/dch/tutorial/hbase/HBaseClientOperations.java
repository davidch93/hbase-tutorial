package com.dch.tutorial.hbase;

import com.dch.tutorial.hbase.connection.ConnectionManager;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.filter.BinaryComparator;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;

/**
 * Basic HBase client operations.
 *
 * @author David.Christianto
 */
public class HBaseClientOperations {

    private static final String TABLE_NAME = "user";

    public static void main(String... args) {
        try (Connection connection = ConnectionManager.getConnection()) {
            new HBaseClientOperations().run(connection);
        } catch (IOException e) {
            System.err.println("HBase can't be reached: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * Run every step of the example. Admin and tables are closed, also when a step fails.
     *
     * @param connection An open HBase connection. The caller closes it.
     * @throws IOException Error occurred in one of the steps.
     */
    public void run(Connection connection) throws IOException {
        TableName tableName = TableName.valueOf(TABLE_NAME);
        try (Admin admin = connection.getAdmin()) {
            // Only a table created by this run is deleted at the end; an existing one is left alone.
            boolean created = false;
            try {
                if (!admin.tableExists(tableName)) {
                    createTable(admin);
                    created = true;
                    try (Table table = connection.getTable(tableName)) {
                        put(table);
                    }
                }

                try (Table table = connection.getTable(tableName)) {
                    get(table, Bytes.toBytes("1"), Bytes.toBytes("name"), Bytes.toBytes("first"));
                    scan(table, Bytes.toBytes("name"), Bytes.toBytes("last"));
                    filters(table, Bytes.toBytes("contactInfo"), Bytes.toBytes("email"), "dwayne@fabrikam.com");
                }
            } finally {
                if (created) {
                    deleteTable(admin, tableName);
                }
            }
        }
    }

    /**
     * Create the table with two column families.
     *
     * @param admin {@link Admin}
     * @throws IOException Error occurred when create the table.
     */
    private void createTable(Admin admin) throws IOException {
        TableDescriptor tableDescriptor = TableDescriptorBuilder.newBuilder(TableName.valueOf(TABLE_NAME))
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of("name"))
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of("contactInfo"))
                .build();
        admin.createTable(tableDescriptor);
    }

    /**
     * Add each person to the table. <br/>
     * Use the `name` column family for the name. <br/>
     * Use the `contactInfo` column family for the email
     *
     * @param table {@link Table}
     * @throws IOException Error occurred when put data into table.
     */
    private void put(Table table) throws IOException {
        String[][] users = {{"1", "Marcel", "Haddad", "marcel@fabrikam.com"},
                {"2", "Franklin", "Holtz", "franklin@contoso.com"},
                {"3", "Dwayne", "McKeeleen", "dwayne@fabrikam.com"},
                {"4", "Raynaldi", "Schroeder", "raynaldi@contoso.com"},
                {"5", "Rosalie", "Burton", "rosalie@fabrikam.com"},
                {"6", "Gabriela", "Ingram", "gabriela@contoso.com"}};

        for (String[] user : users) {
            Put put = new Put(Bytes.toBytes(user[0]));
            put.addColumn(Bytes.toBytes("name"), Bytes.toBytes("first"), Bytes.toBytes(user[1]));
            put.addColumn(Bytes.toBytes("name"), Bytes.toBytes("last"), Bytes.toBytes(user[2]));
            put.addColumn(Bytes.toBytes("contactInfo"), Bytes.toBytes("email"), Bytes.toBytes(user[3]));
            table.put(put);
        }
    }

    /**
     * Method used to get value from the table by row, family, and qualifier.
     *
     * @param table     The table.
     * @param row       The row.
     * @param family    The family.
     * @param qualifier The qualifier.
     * @throws IOException Error occurred when get data from the table.
     */
    private void get(Table table, byte[] row, byte[] family, byte[] qualifier) throws IOException {
        System.out.println("\n*** GET ~fetching row " + Bytes.toString(row) + " in " + Bytes.toString(family) + ":"
                + Bytes.toString(qualifier) + "~ ***");

        Get get = new Get(row);
        Result result = table.get(get);

        System.out.println("Fetched value: " + Bytes.toString(result.getValue(family, qualifier)));
    }

    /**
     * Method used to scan all data in the table.
     *
     * @param table     The table.
     * @param family    The family.
     * @param qualifier The qualifier.
     * @throws IOException Error occurred when scanner from the table.
     */
    private void scan(Table table, byte[] family, byte[] qualifier) throws IOException {
        System.out.println("\n*** SCAN ~fetching all data in " + Bytes.toString(family) + ":"
                + Bytes.toString(qualifier) + "~ ***");

        Scan scan = new Scan();
        scan.addColumn(family, qualifier);

        try (ResultScanner scanner = table.getScanner(scan)) {
            for (Result result : scanner)
                System.out.println("Found row: " + Bytes.toString(result.getValue(family, qualifier)));
        }
    }

    /**
     * Method used to scan with filters to fetch a row of which key is larger than
     * the specified row.
     *
     * @param table     The table.
     * @param family    The family.
     * @param qualifier The qualifier.
     * @param value     Value to compare column values against.
     * @throws IOException Error occurred when filter from the table.
     */
    private void filters(Table table, byte[] family, byte[] qualifier, String value) throws IOException {
        System.out.println("\n*** FILTERS ~scanning with filters to fetch a row of which " + Bytes.toString(family)
                + ":" + Bytes.toString(qualifier) + " is equal with " + value + "~ ***");

        // BinaryComparator matches the whole value; a regex would also match "dwayne@fabrikamXcom".
        BinaryComparator filterValue = new BinaryComparator(Bytes.toBytes(value));
        SingleColumnValueFilter filter = new SingleColumnValueFilter(family, qualifier, CompareOperator.EQUAL, filterValue);
        // Skip rows that have no such column; by default they would pass the filter.
        filter.setFilterIfMissing(true);

        Scan scan = new Scan();
        scan.setFilter(filter);

        try (ResultScanner scanner = table.getScanner(scan)) {
            for (Result result : scanner)
                System.out.println("Filter " + scan.getFilter() + " matched row: " + result);
        }
        System.out.println();
    }

    /**
     * Method used to delete the specified table.
     *
     * @param admin     {@link Admin}
     * @param tableName Table name to delete.
     * @throws IOException Error occurred when delete the table.
     */
    private void deleteTable(Admin admin, TableName tableName) throws IOException {
        if (admin.tableExists(tableName)) {
            admin.disableTable(tableName);
            admin.deleteTable(tableName);
        }
    }
}
