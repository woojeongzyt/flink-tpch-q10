package q10;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;

final class Q10 {
    private Q10() {}

    static DataStream<Row> stream(
            StreamExecutionEnvironment env, Events events, LocalDate start)
            throws IOException {
        var inputs = new java.util.EnumMap<Events.Table, DataStream<Row>>(Events.Table.class);
        for (Events.Table table : Events.Table.values())
            inputs.put(table, env.fromCollection(events.rows(table), table.rowType()).name(table.sqlName + " replay"));
        return stream(env, inputs, start);
    }

    static DataStream<Row> stream(StreamExecutionEnvironment env,
            java.util.Map<Events.Table, DataStream<Row>> inputs, LocalDate start) throws IOException {
        var tables = StreamTableEnvironment.create(env);
        tables.getConfig().set(
            "table.exec.resource.default-parallelism",
            Integer.toString(env.getParallelism())
        );

        for (Events.Table table : Events.Table.values()) {
            var input = inputs.get(table);
            var view = tables.fromChangelogStream(
                input, table.schema(), ChangelogMode.upsert()
            );
            tables.createTemporaryView(table.sqlName, view);
        }

        try (InputStream sql = Q10.class.getResourceAsStream("/q10.sql")) {
            if (sql == null) {
                throw new IOException("Missing /q10.sql on the classpath");
            }
            String query = new String(sql.readAllBytes(), StandardCharsets.UTF_8);
            return tables.toChangelogStream(tables.sqlQuery(query.formatted(start)));
        }
    }
}
