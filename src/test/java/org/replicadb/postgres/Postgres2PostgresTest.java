package org.replicadb.postgres;

import org.apache.commons.cli.ParseException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.*;
import org.replicadb.ReplicaDB;
import org.replicadb.cli.ReplicationMode;
import org.replicadb.cli.ToolOptions;
import org.replicadb.config.ReplicadbPostgresqlContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.file.Paths;
import java.sql.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class Postgres2PostgresTest {
    private static final Logger LOG = LogManager.getLogger(Postgres2PostgresTest.class);
    private static final String RESOURCE_DIR = Paths.get("src", "test", "resources").toFile().getAbsolutePath();
    private static final String REPLICADB_CONF_FILE = "/replicadb.conf";
    private static final int TOTAL_SINK_ROWS = 4097;

    private Connection postgresConn;
    private static PostgreSQLContainer<ReplicadbPostgresqlContainer> postgres;

    @BeforeAll
    static void setUp() {
        postgres = ReplicadbPostgresqlContainer.getInstance();
    }

    @BeforeEach
    void before() throws SQLException {
        this.postgresConn = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    @AfterEach
    void tearDown() throws SQLException {
        // Truncate sink table and close connections
        postgresConn.createStatement().execute("TRUNCATE TABLE t_sink");
        this.postgresConn.close();
    }

    public int countSinkRows() throws SQLException {
        Statement stmt = postgresConn.createStatement();
        ResultSet rs = stmt.executeQuery("SELECT count(*) FROM t_sink");
        rs.next();
        int count = rs.getInt(1);
        LOG.info("Sink rows: {}", count);
        return count;
    }

    @Test
    void testPostgresConnection() throws SQLException {
        Statement stmt = postgresConn.createStatement();
        ResultSet rs = stmt.executeQuery("SELECT 1");
        rs.next();
        String result = rs.getString(1);
        LOG.info(result);
        assertTrue(result.contains("1"));
    }

    @Test
    void testPostgres2PostgresComplete() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword()
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testPostgres2PostgresCompleteAtomic() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.COMPLETE_ATOMIC.getModeText()
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testPostgres2PostgresIncrementalWithWatermarkColumnFirstRunReplicatesEverything() throws ParseException, IOException, SQLException {
        long maxWatermark = queryMaxCInteger();

        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.INCREMENTAL.getModeText(),
                "--incremental-watermark-column", "c_integer"
        };
        ToolOptions options = new ToolOptions(args);

        assertEquals(0, ReplicaDB.processReplica(options));

        // Absent a value, the first run replicates everything the query returns.
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
        assertEquals(String.valueOf(maxWatermark), options.getExecutionContext().getWatermarkCandidate());
    }

    @Test
    void testPostgres2PostgresIncrementalWatermarkOnlyReplicatesRowsAboveCommittedValue() throws ParseException, IOException, SQLException {
        long maxWatermark = queryMaxCInteger();
        long committedWatermark = maxWatermark - 10;
        long expectedRows = queryCountAboveCInteger(committedWatermark);

        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.INCREMENTAL.getModeText(),
                "--incremental-watermark-column", "c_integer",
                "--incremental-watermark-value", String.valueOf(committedWatermark)
        };
        ToolOptions options = new ToolOptions(args);

        assertEquals(0, ReplicaDB.processReplica(options));

        assertEquals(expectedRows, countSinkRows());
        assertEquals(String.valueOf(maxWatermark), options.getExecutionContext().getWatermarkCandidate());
    }

    @Test
    void testPostgres2PostgresIncrementalWatermarkUnchangedOnMergeFailure() throws Exception {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "nonexistent_schema_wm_test",
                "--mode", ReplicationMode.INCREMENTAL.getModeText(),
                "--incremental-watermark-column", "c_integer"
        };
        ToolOptions options = new ToolOptions(args);

        int exitCode = ReplicaDB.processReplica(options);

        assertEquals(1, exitCode);
        assertNull(options.getExecutionContext().getWatermarkCandidate());
    }

    private long queryMaxCInteger() throws SQLException {
        try (Statement stmt = postgresConn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT MAX(c_integer) FROM t_source")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private long queryCountAboveCInteger(long threshold) throws SQLException {
        try (PreparedStatement stmt = postgresConn.prepareStatement("SELECT count(*) FROM t_source WHERE c_integer > ?")) {
            stmt.setLong(1, threshold);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    @Test
    void testPostgres2PostgresIncremental() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.INCREMENTAL.getModeText()
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testPostgres2PostgresCompleteParallel() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--jobs", "4"
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testPostgres2PostgresCompleteAtomicParallel() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.COMPLETE_ATOMIC.getModeText(),
                "--jobs", "4"
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testPostgres2PostgresIncrementalParallel() throws ParseException, IOException, SQLException {
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-staging-schema", "public",
                "--mode", ReplicationMode.INCREMENTAL.getModeText(),
                "--jobs", "4"
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
    }

    @Test
    void testBinaryTypes_AllColumnsWithPrecisionValidation() throws ParseException, IOException, SQLException {
        // Replicate all data including new binary-encoded types
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword()
        };
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());

        // Validate precision for binary-encoded types (FLOAT, DOUBLE, DATE, TIME, TIMESTAMP, NUMERIC)
        LOG.info("Validating binary type precision across source and sink...");
        
        // Select a sample row (C_INTEGER = 1000) to validate precision
        String query = "SELECT C_INTEGER, C_NUMERIC, C_DECIMAL, C_REAL, C_DOUBLE_PRECISION, C_FLOAT, " +
                      "C_DATE, C_TIME_WITHOUT_TIMEZONE, C_TIMESTAMP_WITHOUT_TIMEZONE " +
                      "FROM {} WHERE C_INTEGER = 1000";
        
        Statement sourceStmt = postgresConn.createStatement();
        Statement sinkStmt = postgresConn.createStatement();
        
        ResultSet sourceRs = sourceStmt.executeQuery(query.replace("{}", "t_source"));
        ResultSet sinkRs = sinkStmt.executeQuery(query.replace("{}", "t_sink"));
        
        assertTrue(sourceRs.next(), "Source should have row with C_INTEGER=1000");
        assertTrue(sinkRs.next(), "Sink should have row with C_INTEGER=1000");
        
        // Validate INTEGER
        assertEquals(sourceRs.getInt("C_INTEGER"), sinkRs.getInt("C_INTEGER"), 
                    "INTEGER values should match exactly");
        
        // Validate NUMERIC with BigDecimal comparison (exact precision)
        if (sourceRs.getBigDecimal("C_NUMERIC") != null && sinkRs.getBigDecimal("C_NUMERIC") != null) {
            assertEquals(0, sourceRs.getBigDecimal("C_NUMERIC").compareTo(sinkRs.getBigDecimal("C_NUMERIC")),
                        "NUMERIC precision should be preserved exactly (no rounding)");
            
            // Also validate string representation matches
            assertEquals(sourceRs.getString("C_NUMERIC"), sinkRs.getString("C_NUMERIC"),
                        "NUMERIC string representation should match");
            
            LOG.info("✓ NUMERIC precision validated: {}", sourceRs.getBigDecimal("C_NUMERIC"));
        }
        
        // Validate DECIMAL with BigDecimal comparison
        if (sourceRs.getBigDecimal("C_DECIMAL") != null && sinkRs.getBigDecimal("C_DECIMAL") != null) {
            assertEquals(0, sourceRs.getBigDecimal("C_DECIMAL").compareTo(sinkRs.getBigDecimal("C_DECIMAL")),
                        "DECIMAL precision should be preserved exactly");
            LOG.info("✓ DECIMAL precision validated: {}", sourceRs.getBigDecimal("C_DECIMAL"));
        }
        
        // Validate FLOAT (REAL) - IEEE 754 precision
        if (sourceRs.getFloat("C_REAL") != 0.0f) {
            assertEquals(sourceRs.getFloat("C_REAL"), sinkRs.getFloat("C_REAL"), 0.0001f,
                        "FLOAT values should match with IEEE 754 precision");
            LOG.info("✓ FLOAT precision validated: {}", sourceRs.getFloat("C_REAL"));
        }
        
        // Validate DOUBLE - IEEE 754 precision
        if (sourceRs.getDouble("C_DOUBLE_PRECISION") != 0.0) {
            assertEquals(sourceRs.getDouble("C_DOUBLE_PRECISION"), sinkRs.getDouble("C_DOUBLE_PRECISION"), 0.000001,
                        "DOUBLE values should match with IEEE 754 precision");
            LOG.info("✓ DOUBLE precision validated: {}", sourceRs.getDouble("C_DOUBLE_PRECISION"));
        }
        
        // Validate DATE - day-level precision
        if (sourceRs.getDate("C_DATE") != null && sinkRs.getDate("C_DATE") != null) {
            assertEquals(sourceRs.getDate("C_DATE"), sinkRs.getDate("C_DATE"),
                        "DATE values should match exactly (days since epoch)");
            LOG.info("✓ DATE precision validated: {}", sourceRs.getDate("C_DATE"));
        }
        
        // Validate TIME - microsecond precision (though JDBC Time is millisecond)
        if (sourceRs.getTime("C_TIME_WITHOUT_TIMEZONE") != null && sinkRs.getTime("C_TIME_WITHOUT_TIMEZONE") != null) {
            // Compare milliseconds (JDBC Time limitation)
            long sourceTimeMs = sourceRs.getTime("C_TIME_WITHOUT_TIMEZONE").getTime();
            long sinkTimeMs = sinkRs.getTime("C_TIME_WITHOUT_TIMEZONE").getTime();
            assertEquals(sourceTimeMs, sinkTimeMs,
                        "TIME values should match at millisecond precision");
            LOG.info("✓ TIME precision validated: {}", sourceRs.getTime("C_TIME_WITHOUT_TIMEZONE"));
        }
        
        // Validate TIMESTAMP - microsecond precision
        if (sourceRs.getTimestamp("C_TIMESTAMP_WITHOUT_TIMEZONE") != null && 
            sinkRs.getTimestamp("C_TIMESTAMP_WITHOUT_TIMEZONE") != null) {
            
            Timestamp sourceTs = sourceRs.getTimestamp("C_TIMESTAMP_WITHOUT_TIMEZONE");
            Timestamp sinkTs = sinkRs.getTimestamp("C_TIMESTAMP_WITHOUT_TIMEZONE");
            
            // Compare milliseconds
            assertEquals(sourceTs.getTime(), sinkTs.getTime(),
                        "TIMESTAMP milliseconds should match exactly");
            
            // Compare nanoseconds for microsecond precision
            assertEquals(sourceTs.getNanos(), sinkTs.getNanos(),
                        "TIMESTAMP microsecond precision should be preserved");
            
            LOG.info("✓ TIMESTAMP microsecond precision validated: {} (nanos: {})", 
                    sourceTs, sourceTs.getNanos());
        }
        
        sourceRs.close();
        sinkRs.close();
        sourceStmt.close();
        sinkStmt.close();
        
        LOG.info("✅ All binary type precision validations passed");
    }

    @Test
    void testBinaryCopy_ByteaJsonXmlTypes() throws ParseException, IOException, SQLException {
        // Test BYTEA columns with binary COPY (excluding JSON/XML/INTERVAL/ARRAY which force text mode)
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--source-columns", "c_integer,c_binary,c_binary_var,c_binary_lob",
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-columns", "c_integer,c_binary,c_binary_var,c_binary_lob"
        };
        
        LOG.info("Testing BYTEA types with binary COPY (JSON/XML excluded)...");
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
        
        // Validate BYTEA data integrity
        Statement sourceStmt = postgresConn.createStatement();
        Statement sinkStmt = postgresConn.createStatement();
        
        ResultSet sourceRs = sourceStmt.executeQuery(
            "SELECT c_integer, c_binary, c_binary_var, c_binary_lob " +
            "FROM t_source WHERE c_integer = 100"
        );
        ResultSet sinkRs = sinkStmt.executeQuery(
            "SELECT c_integer, c_binary, c_binary_var, c_binary_lob " +
            "FROM t_sink WHERE c_integer = 100"
        );
        
        assertTrue(sourceRs.next(), "Source should have row with c_integer=100");
        assertTrue(sinkRs.next(), "Sink should have row with c_integer=100");
        
        // Validate BYTEA columns (binary data)
        if (sourceRs.getBytes("c_binary") != null) {
            assertArrayEquals(sourceRs.getBytes("c_binary"), sinkRs.getBytes("c_binary"),
                            "BYTEA (c_binary) should match exactly");
            LOG.info("✓ BYTEA (c_binary) validated with BINARY COPY: {} bytes", sourceRs.getBytes("c_binary").length);
        }
        
        if (sourceRs.getBytes("c_binary_var") != null) {
            assertArrayEquals(sourceRs.getBytes("c_binary_var"), sinkRs.getBytes("c_binary_var"),
                            "BYTEA (c_binary_var) should match exactly");
            LOG.info("✓ BYTEA (c_binary_var) validated with BINARY COPY: {} bytes", sourceRs.getBytes("c_binary_var").length);
        }
        
        if (sourceRs.getBytes("c_binary_lob") != null) {
            assertArrayEquals(sourceRs.getBytes("c_binary_lob"), sinkRs.getBytes("c_binary_lob"),
                            "BYTEA (c_binary_lob) should match exactly");
            LOG.info("✓ BYTEA (c_binary_lob) validated with BINARY COPY: {} bytes", sourceRs.getBytes("c_binary_lob").length);
        }
        
        sourceRs.close();
        sinkRs.close();
        sourceStmt.close();
        sinkStmt.close();
        
        LOG.info("✅ Binary COPY validation passed for BYTEA types");
    }

    @Test
    void testTextCopy_JsonXmlTypes() throws ParseException, IOException, SQLException {
        // Test that JSON/JSONB and XML types use text COPY (not binary)
        String[] args = {
                "--options-file", RESOURCE_DIR + REPLICADB_CONF_FILE,
                "--source-connect", postgres.getJdbcUrl(),
                "--source-user", postgres.getUsername(),
                "--source-password", postgres.getPassword(),
                "--source-columns", "c_integer,c_xml,c_json",
                "--sink-connect", postgres.getJdbcUrl(),
                "--sink-user", postgres.getUsername(),
                "--sink-password", postgres.getPassword(),
                "--sink-columns", "c_integer,c_xml,c_json"
        };
        
        LOG.info("Testing JSON/JSONB and XML types with text COPY...");
        ToolOptions options = new ToolOptions(args);
        assertEquals(0, ReplicaDB.processReplica(options));
        assertEquals(TOTAL_SINK_ROWS, countSinkRows());
        
        // Validate JSON and XML data integrity
        Statement sourceStmt = postgresConn.createStatement();
        Statement sinkStmt = postgresConn.createStatement();
        
        ResultSet sourceRs = sourceStmt.executeQuery(
            "SELECT c_integer, c_xml, c_json FROM t_source WHERE c_integer = 100"
        );
        ResultSet sinkRs = sinkStmt.executeQuery(
            "SELECT c_integer, c_xml, c_json FROM t_sink WHERE c_integer = 100"
        );
        
        assertTrue(sourceRs.next(), "Source should have row with c_integer=100");
        assertTrue(sinkRs.next(), "Sink should have row with c_integer=100");
        
        // Validate XML column
        if (sourceRs.getSQLXML("c_xml") != null) {
            String sourceXml = sourceRs.getSQLXML("c_xml").getString();
            String sinkXml = sinkRs.getSQLXML("c_xml").getString();
            assertEquals(sourceXml, sinkXml, "XML content should match exactly");
            LOG.info("✓ XML validated with TEXT COPY (length: {} chars)", sourceXml.length());
        }
        
        // Validate JSON/JSONB column
        if (sourceRs.getString("c_json") != null) {
            String sourceJson = sourceRs.getString("c_json");
            String sinkJson = sinkRs.getString("c_json");
            assertEquals(sourceJson, sinkJson, "JSON/JSONB content should match exactly");
            LOG.info("✓ JSON/JSONB validated with TEXT COPY: {}", sourceJson.substring(0, Math.min(50, sourceJson.length())));
        }
        
        sourceRs.close();
        sinkRs.close();
        sourceStmt.close();
        sinkStmt.close();
        
        LOG.info("✅ Text COPY validation passed for JSON/JSONB and XML types");
    }

    @Test
    void testPostgres2PostgresTextCopyWithUnitSeparator() throws ParseException, IOException, SQLException {
        String sourceTable = "t_us_source";
        String sinkTable = "t_us_sink";

        try (Statement stmt = postgresConn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS " + sinkTable);
            stmt.execute("DROP TABLE IF EXISTS " + sourceTable);
            stmt.execute("CREATE TABLE " + sourceTable + " (id bigint PRIMARY KEY, val varchar(100), val2 text)");
            stmt.execute("CREATE TABLE " + sinkTable + " (id bigint PRIMARY KEY, val varchar(100), val2 text)");

            stmt.execute("INSERT INTO " + sourceTable + " VALUES (1, 'a' || chr(31) || 'b', 'ok')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (2, chr(31), 'single')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (3, chr(31) || 'start', 'end' || chr(31))");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (4, E'a\\\\' || chr(31) || 'b', 'slash-before-us')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (5, 'a' || chr(31) || chr(31) || 'b', 'double-us')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (6, E'line1\\nline2\\rline3\\t' || chr(31) || E'\\\\end', 'mixed')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (7, NULL, '')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (8, E'trail\\\\', 'after')");
            stmt.execute("INSERT INTO " + sourceTable + " VALUES (9, 'normal', 'last' || chr(31) || 'col')");
        }

        try {
            String[] args = {
                    "--source-connect", postgres.getJdbcUrl(),
                    "--source-user", postgres.getUsername(),
                    "--source-password", postgres.getPassword(),
                    "--source-table", sourceTable,
                    "--sink-connect", postgres.getJdbcUrl(),
                    "--sink-user", postgres.getUsername(),
                    "--sink-password", postgres.getPassword(),
                    "--sink-table", sinkTable,
                    "--mode", ReplicationMode.COMPLETE.getModeText(),
                    "--jobs", "1"
            };

            ToolOptions options = new ToolOptions(args);
            assertEquals(0, ReplicaDB.processReplica(options));

            try (Statement sourceStmt = postgresConn.createStatement();
                 Statement sinkStmt = postgresConn.createStatement();
                 ResultSet sourceRs = sourceStmt.executeQuery("SELECT id, val, val2 FROM " + sourceTable + " ORDER BY id");
                 ResultSet sinkRs = sinkStmt.executeQuery("SELECT id, val, val2 FROM " + sinkTable + " ORDER BY id")) {
                int rowCount = 0;
                while (sourceRs.next()) {
                    assertTrue(sinkRs.next(), "Sink should contain row for id=" + sourceRs.getLong("id"));
                    assertEquals(sourceRs.getLong("id"), sinkRs.getLong("id"));
                    assertEquals(sourceRs.getString("val"), sinkRs.getString("val"),
                            "val should match for id=" + sourceRs.getLong("id"));
                    assertEquals(sourceRs.getString("val2"), sinkRs.getString("val2"),
                            "val2 should match for id=" + sourceRs.getLong("id"));
                    rowCount++;
                }
                assertEquals(9, rowCount, "Should replicate all 9 rows containing 0x1F and special characters");
                assertFalse(sinkRs.next(), "Sink should not contain extra rows");
            }
        } finally {
            try (Statement stmt = postgresConn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + sinkTable);
                stmt.execute("DROP TABLE IF EXISTS " + sourceTable);
            }
        }
    }

    private void assertArrayEquals(byte[] expected, byte[] actual, String message) {
        if (expected == null && actual == null) return;
        if (expected == null || actual == null) {
            throw new AssertionError(message + " - One array is null");
        }
        if (expected.length != actual.length) {
            throw new AssertionError(message + " - Array lengths differ: " + expected.length + " vs " + actual.length);
        }
        for (int i = 0; i < expected.length; i++) {
            if (expected[i] != actual[i]) {
                throw new AssertionError(message + " - Arrays differ at index " + i);
            }
        }
    }
}
