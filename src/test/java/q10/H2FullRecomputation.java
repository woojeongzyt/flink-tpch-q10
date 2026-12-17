package q10;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/** Persistent base tables, but a complete snapshot.sql execution per observation.
 * Schema, upsert/delete semantics, SQL and row conversion follow Q10Test.snapshot.
 * Kept test-side so the production Q10 and original reference tests stay unchanged.
 */
final class H2FullRecomputation implements AutoCloseable {
    final Connection db;
    final EnumMap<Events.Table, PreparedStatement> merges = new EnumMap<>(Events.Table.class);
    final EnumMap<Events.Table, PreparedStatement> deletes = new EnumMap<>(Events.Table.class);
    final PreparedStatement query;

    H2FullRecomputation() throws Exception {
        db = DriverManager.getConnection("jdbc:h2:mem:");
        try (var s = db.createStatement()) {
            s.execute("CREATE TABLE q_nations (n_id BIGINT PRIMARY KEY, n_name VARCHAR)");
            s.execute("CREATE TABLE q_customers (c_id BIGINT PRIMARY KEY, c_nation BIGINT,"
                + " c_name VARCHAR, c_balance DECIMAL(15,2), c_address VARCHAR,"
                + " c_phone VARCHAR, c_comment VARCHAR)");
            s.execute("CREATE TABLE q_orders (o_id BIGINT PRIMARY KEY, o_customer BIGINT, order_day DATE)");
            s.execute("CREATE TABLE q_lines (l_order BIGINT, l_number BIGINT,"
                + " price DECIMAL(15,2), discount DECIMAL(3,2), return_flag VARCHAR,"
                + " PRIMARY KEY (l_order, l_number))");
        }
        db.setAutoCommit(false);
        for (var t : Events.Table.values()) {
            var keys = Arrays.stream(t.names).limit(t.primaryKeySize).collect(Collectors.joining(","));
            var predicate = Arrays.stream(t.names).limit(t.primaryKeySize)
                .map(n -> n + " = ?").collect(Collectors.joining(" AND "));
            merges.put(t, db.prepareStatement("MERGE INTO " + t.sqlName + " KEY(" + keys
                + ") VALUES (" + String.join(",", Collections.nCopies(t.names.length, "?")) + ")"));
            deletes.put(t, db.prepareStatement("DELETE FROM " + t.sqlName + " WHERE " + predicate));
        }
        try (var sql = Q10Test.class.getResourceAsStream("/snapshot.sql")) {
            query = db.prepareStatement(new String(Objects.requireNonNull(sql).readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    void apply(Events batch) throws Exception {
        for (var t : Events.Table.values()) for (var event : batch.rows(t)) {
            boolean deletion = event.getKind() == RowKind.DELETE;
            var statement = deletion ? deletes.get(t) : merges.get(t);
            int fields = deletion ? t.primaryKeySize : t.names.length;
            for (int i = 0; i < fields; i++) statement.setObject(i + 1, event.getField(i));
            // Preserve operation order; do not group deletes before inserts for a key.
            statement.executeUpdate();
        }
        db.commit();
    }

    List<Row> snapshot() throws Exception {
        var result = new ArrayList<Row>();
        try (var rows = query.executeQuery()) {
            long rank = 0;
            while (rows.next()) result.add(Row.of(rows.getLong(1), rows.getString(2),
                rows.getBigDecimal(3).setScale(4), rows.getBigDecimal(4), rows.getString(5),
                rows.getString(6), rows.getString(7), rows.getString(8), ++rank));
        }
        return result;
    }

    public void close() throws Exception { db.close(); }
}
