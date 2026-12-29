[![CI](h2/src/docsrc/images/h2m-logo-2.png)](https://github.com/h2database/h2database/actions?query=workflow%3ACI)
# Welcome to H2MDB, the Java SQL database H2 over LMDB.

## The main features of h2mdb are:

* Very fast, open source, JDBC API
* Embedded and server modes
* Disk-based, in-memory or memory-mapped databases
* Transaction support, multi-version concurrency
* Browser based Console application
* ODBC driver
* Fulltext search

MDBStore engine
* Maintenance-free, no background cleanup, compaction, cache, logs, or crash recovery
* Full ACID semantics, and deadlock-free serialized writes
* Readonly transaction
* Reader / writer transactions, readers do not block the writer, the writer do not block readers

MVStore engine
* Row level lock
* Reader / writer transactions, readers and writers do not block each other
* Encrypted databases

More information: https://h2database.com

## Example code
Enable the MDB storage engine in h2Database
```java
import java.sql.*;

class MDBEngineExample {

    public static void main(String... a) throws Exception {
        String url = "jdbc:h2:./test;MDB_STORE=true";
        try (Connection conn = DriverManager.getConnection(url, "sa", "")) {
            Statement stat = conn.createStatement();
            stat.execute("drop table if exists test");
            stat.execute("create table test(id int, name varchar)");
            stat.execute("insert into test values (2, 'a'), (1, 'a')");
            stat.execute("create index on test(name)");
            String query = "select id from test where name = 'a' order by id";
            ResultSet rs = stat.executeQuery(query);
            rs.next();
            System.out.println(rs.getInt(1)); // 1
            rs.next();
            System.out.println(rs.getInt(1)); // 2
            rs.close();
            stat.close();
        }
    }
}
```

The following code shows the basic usage of MDBStore.
```java
class MDBStoreExample {

    public static void main(String... a) {
        try (MDBStore s = MDBStore.open("test.mdb")) {
            // By default, a thread-bound transaction is initiated.
            // Create/get the map named "data"
            MDBMap<Integer, String> map = s.openMap("data");
            // Add and read some data.
            map.put(1, "Hello World");
            System.out.println(map.get(1));
            s.commit();
        }
    }
    
}
```
Using MDBStore in the multi-thread or virtual thread context by MDBSession.
```java
import org.h2.mdbstore.*;

class MDBSessionExample {

    public static void main(String... a) throws Exception {
        try (MDBStore s = MDBStore.open("test.mdb");
             MDBSession session = s.openSession()) {
            // By default, a transaction is initiated when accessing the MDBStore.
            // Create/get the map named "data"
            MDBMap<Integer, String> map = session.openMap("data");
            // Add and read some data.
            map.put(1, "Hello World");
            System.out.println(map.get(1));
            
            // A MDBSession and its transaction can be used in another thread. 
            Thread t = new Thread(() -> {
                System.out.println(map.get(1));
                map.remove(1);
                session.commit();
            }, "worker");
            t.start();
            t.join();
            System.out.println(map.get(1));
        }
    }
    
}
```

## Documentation

* [Tutorial](https://h2database.com/html/tutorial.html)
* [SQL commands](https://h2database.com/html/commands.html)
* [Functions](https://h2database.com/html/functions.html), [aggregate functions](https://h2database.com/html/functions-aggregate.html), [window functions](https://h2database.com/html/functions-window.html)
* [Data types](https://h2database.com/html/datatypes.html)

## Support

* [Issue tracker](https://github.com/h2database/h2database/issues) for bug reports and feature requests
* [Mailing list / forum](https://groups.google.com/g/h2-database) for questions about H2
* ['h2' tag on Stack Overflow](https://stackoverflow.com/questions/tagged/h2) for other questions (Hibernate with H2 etc.)

## Related projects

* LMDB more information: https://symas.com/lmdb.php
* lmdbjava more information: https://github.com/lmdbjava/lmdbjava
