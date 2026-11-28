package kz.highload.notification.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Gives the rest of the code two {@link DataSource}s and hides how they are built:
 *
 * <pre>
 *   writer()  -> always the PRIMARY           (INSERT / UPDATE, and reads that must see our own writes)
 *   reader()  -> the REPLICA or the primary   (Dispatcher look-ups that may be a few ms stale)
 * </pre>
 *
 * A {@code DataSource} is "something you can ask for a connection". Two implementations:
 * <ul>
 *   <li>{@link PGSimpleDataSource}: every {@code getConnection()} opens a NEW TCP connection, the server
 *       forks a new backend process, authenticates, and {@code close()} really closes it. Expensive.</li>
 *   <li>{@link HikariDataSource}: keeps N connections open; {@code getConnection()} lends one,
 *       {@code close()} gives it back to the pool. Cheap.</li>
 * </ul>
 * Code that uses the DataSource does not change between the two: that is what makes the pool a pure
 * configuration change in the benchmark.
 */
public final class Databases implements AutoCloseable {

    private final DataSource writer;
    private final DataSource reader;

    private Databases(DataSource writer, DataSource reader) {
        this.writer = writer;
        this.reader = reader;
    }

    public static Databases open(DbConfig config) {
        DataSource primary = create(config, config.primaryUrl(), "primary");
        DataSource reader = config.readsOnReplica()
                ? create(config, config.replicaUrl(), "replica")
                : primary;
        return new Databases(primary, reader);
    }

    public DataSource writer() {
        return writer;
    }

    public DataSource reader() {
        return reader;
    }

    private static DataSource create(DbConfig config, String url, String name) {
        if (!config.pooled()) {
            PGSimpleDataSource simple = new PGSimpleDataSource();
            simple.setURL(url);
            simple.setUser(config.user());
            simple.setPassword(config.password());
            return simple;
        }
        HikariConfig hikari = new HikariConfig();
        hikari.setPoolName(name);
        hikari.setJdbcUrl(url);
        hikari.setUsername(config.user());
        hikari.setPassword(config.password());
        hikari.setMaximumPoolSize(config.poolSize());
        hikari.setMinimumIdle(config.poolSize());                 // fixed-size pool, as HikariCP recommends
        hikari.setConnectionTimeout(Duration.ofSeconds(2).toMillis()); // waiting longer = fail, not queue forever
        return new HikariDataSource(hikari);
    }

    @Override
    public void close() {
        if (writer instanceof HikariDataSource pool) {
            pool.close();
        }
        if (reader != writer && reader instanceof HikariDataSource pool) {
            pool.close();
        }
    }
}
