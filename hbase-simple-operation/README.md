# Simple Operation
HBase simple operation CRUD tutorial.

## Basic Knowledge
Source https://hbase.apache.org/book.html

## Before You Start
1. Start server
   ```bash
   $ hadoop/sbin/start-dfs.sh
   $ hadoop/sbin/start-yarn.sh
   $ hbase/bin/start-hbase.sh
   ```

2. Run the example (needs Java 21 and Maven)
   ```bash
   $ mvn -pl hbase-simple-operation -am package
   $ mvn -pl hbase-simple-operation exec:java -Dexec.mainClass=com.dch.tutorial.hbase.HBaseClientOperations
   ```
   When HBase can't be reached, the example logs the connection errors (the log level is `DEBUG`, as before), then prints
   `HBase can't be reached: ...` and exits with code 1. It gives up after about 12 seconds.

## Check
`./check` builds and tests every module on Java 21 in a Docker container. The tests run the whole example
(create, put, get, scan, filter, delete) against an in-process HBase mini cluster, so no running HBase is needed.
It needs only Docker. GitHub Actions runs it on pushes to `master` and on pull requests.
