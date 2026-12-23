package io.github.embeddedbench.db;

import java.io.IOException;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

public final class ZdbDatabaseAdapter extends AbstractDatabaseAdapter {
    private static Driver loadedDriver;
    private static Path loadedJar;
    private final String url = "jdbc:zdb:memory:benchmark_" + UUID.randomUUID().toString().replace("-", "")
            + ";create=true";

    public ZdbDatabaseAdapter(String profile) {
        requireDefaultProfile(profile);
    }

    static Path jarPath() throws SQLException {
        String value = System.getenv("ZDB_JAR");
        if (value == null || value.isBlank()) {
            throw new SQLException("Set ZDB_JAR to the absolute path of the zdb release jar");
        }
        Path path = Path.of(value);
        if (!path.isAbsolute() || !Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new SQLException("ZDB_JAR must be an absolute path to a readable jar: " + value);
        }
        return path.normalize();
    }

    static synchronized Driver driver() throws SQLException {
        Path jar = jarPath();
        if (loadedDriver != null) {
            if (!jar.equals(loadedJar)) throw new SQLException("zdb driver already loaded from " + loadedJar);
            return loadedDriver;
        }
        try {
            var loader = new URLClassLoader(new java.net.URL[]{jar.toUri().toURL()},
                    ClassLoader.getPlatformClassLoader());
            Driver driver = (Driver) Class.forName("airhacks.zdb.jdbc.boundary.ZdbDriver", true, loader)
                    .getDeclaredConstructor().newInstance();
            loadedDriver = driver;
            loadedJar = jar;
            return driver;
        } catch (ReflectiveOperationException | IOException | ClassCastException exception) {
            throw new SQLException("Cannot load zdb JDBC driver from " + jar, exception);
        }
    }

    @Override public String id() { return "zdb"; }
    @Override String jdbcUrl() { return url; }

    @Override
    Connection connect() throws SQLException {
        Connection connection = driver().connect(jdbcUrl(), connectionProperties());
        if (connection == null) throw new SQLException("zdb driver rejected URL " + jdbcUrl());
        return connection;
    }

    @Override
    public String version() throws SQLException {
        try {
            String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(Files.readAllBytes(jarPath())));
            return super.version() + " (jar SHA-256 " + hash + ")";
        } catch (IOException | NoSuchAlgorithmException exception) {
            throw new SQLException("Cannot identify zdb jar", exception);
        }
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, false, false, false, false, "embedded-jdbc",
                "zdb SQL/JDBC subset; binary payloads and CTEs are unsupported in the tested release. "
                        + "Concurrency and XA are not benchmark-validated.");
    }
}
