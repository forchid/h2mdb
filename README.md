[![CI](h2/src/docsrc/images/h2-logo-2.png)](https://github.com/h2database/h2database/actions?query=workflow%3ACI)
# Welcome to H2MDB, the Java SQL database H2 Over LMDB.

## The main features of H2MDB are:

* Very fast, open source, JDBC API
* Embedded and server modes; disk-based, in-memory or memory-mapped databases
* Transaction support, multi-version concurrency
* Browser based Console application
* ODBC driver
* Readonly transaction (MDBStore engine)
* Encrypted databases (MVStore engine)
* Fulltext search (MVStore engine)
* Row level lock (MVStore engine)

More information: https://h2database.com

## Related projects

* LMDB more information: https://symas.com/lmdb.php
* lmdbjava more information: https://github.com/lmdbjava/lmdbjava

## Example code
The following code shows the basic usage of MDBStore.
```java
class MDBStoreExample {

    public static void main(String... a) {
        String fileName = "test.mdb";
        try (MDBStore s = MDBStore.open(fileName)) {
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
        String fileName = "test.mdb";
        try (MDBStore s = MDBStore.open(fileName);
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
