package kz.highload.notification.db;

/**
 * Where the databases are and how we connect to them.
 *
 * <p>Values come from JVM system properties, e.g. {@code -Ddb.poolSize=20}, so the benchmark can switch
 * one setting at a time without touching code. Defaults match {@code docker-compose.yml}.
 *
 * @param primaryUrl  the primary: every write goes here
 * @param replicaUrl  the streaming replica: read-only copy of the primary, a few ms behind
 * @param pooled      false = open a new physical connection for every query (the BEFORE state)
 * @param poolSize    HikariCP maximumPoolSize
 * @param readsOnReplica true = Dispatcher look-ups go to the replica, false = everything on the primary
 */
public record DbConfig(
        String primaryUrl,
        String replicaUrl,
        String user,
        String password,
        boolean pooled,
        int poolSize,
        boolean readsOnReplica) {

    public static DbConfig fromSystemProperties() {
        return new DbConfig(
                System.getProperty("db.primary", "jdbc:postgresql://localhost:5432/notifications"),
                System.getProperty("db.replica", "jdbc:postgresql://localhost:5433/notifications"),
                System.getProperty("db.user", "app"),
                System.getProperty("db.password", "app"),
                Boolean.parseBoolean(System.getProperty("db.pooled", "true")),
                Integer.getInteger("db.poolSize", 10),
                Boolean.parseBoolean(System.getProperty("db.readsOnReplica", "false")));
    }

    public DbConfig withPooled(boolean value) {
        return new DbConfig(primaryUrl, replicaUrl, user, password, value, poolSize, readsOnReplica);
    }

    public DbConfig withPoolSize(int value) {
        return new DbConfig(primaryUrl, replicaUrl, user, password, pooled, value, readsOnReplica);
    }

    public DbConfig withReadsOnReplica(boolean value) {
        return new DbConfig(primaryUrl, replicaUrl, user, password, pooled, poolSize, value);
    }

    @Override
    public String toString() {
        return "pool=" + (pooled ? "HikariCP(" + poolSize + ")" : "none (new connection per query)")
                + ", reads=" + (readsOnReplica ? "replica" : "primary");
    }
}
