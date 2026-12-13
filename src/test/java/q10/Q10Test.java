package q10;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class Q10Test {
    private static final String DIMENSIONS = """
        N|+|1|CHINA
        C|+|1|1|Alice|12.34|Address A|Phone A|Comment A
        O|+|1|1|1993-10-01
        """;
    private static final String RETURNED = "L|+|1|1|100.01|0.07|R\n";

    static Stream<Arguments> scenarios() {
        var ranked = new StringBuilder("N|+|1|CHINA\n");
        for (int i = 1; i <= 25; i++) {
            ranked.append("C|+|%d|1|C%d|0.00|A|P|C\n".formatted(i, i));
            ranked.append("O|+|%d|%d|1993-11-01\n".formatted(i, i));
            ranked.append("L|+|%d|1|50.00|0.00|R\n".formatted(i));
        }

        return Stream.of(
            Arguments.of("inclusive lower boundary and exact discount",
                DIMENSIONS + RETURNED, 1),
            Arguments.of("exclusive upper boundary",
                DIMENSIONS.replace("1993-10-01", "1994-01-01") + RETURNED, 1),
            Arguments.of("last day of window and multiple lines",
                DIMENSIONS.replace("1993-10-01", "1993-12-31") + RETURNED
                    + "L|+|1|2|10.01|0.03|R\n", 1),
            Arguments.of("before the window",
                DIMENSIONS.replace("1993-10-01", "1993-09-30") + RETURNED, 1),
            Arguments.of("non-returned line",
                DIMENSIONS + RETURNED.replace("|R", "|N"), 1),
            Arguments.of("line listed before dimensions",
                RETURNED + DIMENSIONS, 1),
            Arguments.of("missing nation",
                DIMENSIONS.replace("|1|Alice", "|2|Alice") + RETURNED, 1),
            Arguments.of("line update revokes return",
                DIMENSIONS + RETURNED + "L|=|1|1|100.01|0.07|N\n", 2),
            Arguments.of("order update revokes date",
                DIMENSIONS + RETURNED + "O|=|1|1|1994-01-01\n", 2),
            Arguments.of("nation update rewrites grouping fields",
                DIMENSIONS + RETURNED + "N|=|1|RENAMED\n", 2),
            Arguments.of("customer deletion and reinsert",
                DIMENSIONS + RETURNED
                    + "C|-|1\nC|+|1|1|Bob|5.00|New|Phone B|Comment B\n", 2),
            Arguments.of("line deletion preserves other line",
                DIMENSIONS + RETURNED + "L|+|1|2|2.02|0.00|R\nL|-|1|1\n", 2),
            Arguments.of("initial top 20 with ties",
                ranked.toString(), 4),
            Arguments.of("top 20 after promotion and deletion",
                ranked + "L|=|25|1|60.00|0.00|R\nL|-|1|1\n", 4),
            Arguments.of("empty tables", "", 1),
            Arguments.of("order switches customer",
                DIMENSIONS + RETURNED
                    + "C|+|2|1|Bob|0.00|A|P|C\nO|=|1|2|1993-11-01\n", 4)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void comparesWithStaticSql(String description, String input, int parallelism)
            throws Exception {
        var events = Events.parse(input.replace('|', '\t'));
        var expected = snapshot(events);
        var actual = Main.run(events, LocalDate.of(1993, 10, 1), parallelism);
        assertEquals(expected, actual.rows(), description);
    }

    @org.junit.jupiter.api.Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(
            named = "q10.dbgen", matches = "true"
    )
    void comparesDbgenWithStaticSql() throws Exception {
        var events = Events.read(java.nio.file.Path.of("data/q10-sf0.01.tsv"));
        assertEquals(76_700L, events.size());

        var expected = snapshot(events);
        var actual = Main.run(events, LocalDate.of(1993, 10, 1), 1);

        assertEquals(20, expected.size());
        assertEquals(expected, actual.rows());
    }

    // Each prefix is replayed into a fresh job. This checks intermediate database
    // snapshots, not wall-clock output ordering across independent table sources.
    static Stream<Arguments> updatePrefixes() {
        var base = new StringBuilder("N|+|1|CHINA\nN|+|2|FRANCE\n");
        for (int i = 1; i <= 22; i++) {
            base.append("C|+|%d|1|C%d|0.00|A|P|C\n".formatted(i, i));
            base.append("O|+|%d|%d|1993-11-01\n".formatted(i, i));
            base.append("L|+|%d|1|50.00|0.00|R\n".formatted(i));
        }
        String[][] steps = {
            {"initial ties", ""},
            {"promote customer 22", "L|=|22|1|100.01|0.07|R\n"},
            {"discount changes revenue", "L|=|22|1|100.01|0.50|R\n"},
            {"remove return flag", "L|=|22|1|100.01|0.50|N\n"},
            {"restore return flag", "L|=|22|1|100.01|0.07|R\n"},
            {"delete leading line", "L|-|22|1\n"},
            {"reinsert leading line", "L|+|22|1|120.00|0.00|R\n"},
            {"order exits date window", "O|=|22|22|1994-01-01\n"},
            {"order reenters date window", "O|=|22|22|1993-12-31\n"},
            {"move order to customer 21", "O|=|22|21|1993-12-31\n"},
            {"change customer nation and fields", "C|=|21|2|Renamed|12.34|New|Phone|Comment\n"},
            {"nation rename", "N|=|2|RENAMED\n"},
            {"delete nation", "N|-|2\n"},
            {"restore nation", "N|+|2|FRANCE\n"},
            {"delete customer", "C|-|21\n"},
            {"restore customer", "C|+|21|2|Restored|0.00|A|P|C\n"},
            {"delete order", "O|-|22\n"},
            {"restore order", "O|+|22|21|1993-11-01\n"}
        };
        var cases = new ArrayList<Arguments>();
        for (int i = 0; i < steps.length; i++) {
            base.append(steps[i][1]);
            for (int parallelism : new int[] {1, 4}) {
                cases.add(Arguments.of("stage " + i + ": " + steps[i][0],
                    base.toString(), parallelism));
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "{0}, parallelism={2}")
    @MethodSource("updatePrefixes")
    void comparesEveryUpdateStage(String stage, String input, int parallelism) throws Exception {
        var events = Events.parse(input.replace('|', '\t'));
        var expected = snapshot(events);
        var actual = Main.run(events, LocalDate.of(1993, 10, 1), parallelism);
        assertEquals(expected, actual.rows(), stage + ", parallelism=" + parallelism);
    }

    static Stream<Arguments> randomizedUpdates() {
        var cases = new ArrayList<Arguments>();
        for (long seed : new long[] {17, 103, 2026}) {
            var random = new java.util.Random(seed);
            var history = new StringBuilder("N|+|1|CHINA\nN|+|2|FRANCE\n");
            int customers = 30;
            boolean[] present = new boolean[customers + 1];
            for (int k = 1; k <= customers; k++) {
                history.append("C|+|%d|1|C%d|0.00|A|P|C\n".formatted(k, k));
                history.append("O|+|%d|%d|1993-11-01\n".formatted(k, k));
                history.append("L|+|%d|1|50.00|0.00|R\n".formatted(k));
                present[k] = true;
            }
            for (int step = 1; step <= 120; step++) {
                int k = 1 + random.nextInt(customers);
                switch (random.nextInt(5)) {
                    case 0 -> {
                        if (present[k]) {
                            history.append("L|-|%d|1\n".formatted(k));
                            present[k] = false;
                        } else {
                            history.append("L|+|%d|1|123.45|0.06|R\n".formatted(k));
                            present[k] = true;
                        }
                    }
                    case 1 -> {
                        if (present[k]) history.append("L|=|%d|1|%d.%02d|0.%02d|%s\n".formatted(
                            k, random.nextInt(500), random.nextInt(100), random.nextInt(11),
                            random.nextBoolean() ? "R" : "N"));
                    }
                    case 2 -> history.append("O|=|%d|%d|%s\n".formatted(k,
                        1 + random.nextInt(customers), random.nextBoolean() ? "1993-10-01" : "1994-01-01"));
                    case 3 -> history.append("C|=|%d|%d|C%d|1.23|Changed|P|C\n".formatted(
                        k, 1 + random.nextInt(2), k));
                    case 4 -> history.append("N|=|%d|N%d\n".formatted(1 + random.nextInt(2), step));
                }
                if (step % 40 == 0) {
                    for (int parallelism : new int[] {1, 4})
                        cases.add(Arguments.of(seed, step, history.toString(), parallelism));
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "seed={0}, step={1}, parallelism={3}")
    @MethodSource("randomizedUpdates")
    void comparesRandomizedUpdatePrefixes(long seed, int step, String input, int parallelism) throws Exception {
        var events = Events.parse(input.replace('|', '\t'));
        assertEquals(snapshot(events), Main.run(events, LocalDate.of(1993, 10, 1), parallelism).rows(),
            "seed=" + seed + ", step=" + step + ", p=" + parallelism);
    }

    List<Row> snapshot(Events events) throws Exception {
        var result = new ArrayList<Row>();
        try (var db = DriverManager.getConnection("jdbc:h2:mem:");
             var statement = db.createStatement()) {
            statement.execute("CREATE TABLE q_nations (n_id BIGINT PRIMARY KEY, n_name VARCHAR)");
            statement.execute("CREATE TABLE q_customers (c_id BIGINT PRIMARY KEY, c_nation BIGINT,"
                + " c_name VARCHAR, c_balance DECIMAL(15,2), c_address VARCHAR,"
                + " c_phone VARCHAR, c_comment VARCHAR)");
            statement.execute("CREATE TABLE q_orders (o_id BIGINT PRIMARY KEY,"
                + " o_customer BIGINT, order_day DATE)");
            statement.execute("CREATE TABLE q_lines (l_order BIGINT, l_number BIGINT,"
                + " price DECIMAL(15,2), discount DECIMAL(3,2), return_flag VARCHAR,"
                + " PRIMARY KEY (l_order, l_number))");

            for (Events.Table table : Events.Table.values()) {
                String key = Arrays.stream(table.names).limit(table.primaryKeySize)
                    .collect(Collectors.joining(","));
                String predicate = Arrays.stream(table.names).limit(table.primaryKeySize)
                    .map(name -> name + " = ?").collect(Collectors.joining(" AND "));
                String values = String.join(",", Collections.nCopies(table.names.length, "?"));
                try (var merge = db.prepareStatement(
                         "MERGE INTO " + table.sqlName + " KEY(" + key + ") VALUES (" + values + ")");
                     var delete = db.prepareStatement(
                         "DELETE FROM " + table.sqlName + " WHERE " + predicate)) {
                    for (Row event : events.rows(table)) {
                        if (event.getKind() == RowKind.DELETE) {
                            for (int i = 0; i < table.primaryKeySize; i++) {
                                delete.setObject(i + 1, event.getField(i));
                            }
                            delete.executeUpdate();
                        } else {
                            for (int i = 0; i < table.names.length; i++) {
                                merge.setObject(i + 1, event.getField(i));
                            }
                            merge.executeUpdate();
                        }
                    }
                }
            }

            try (var sql = getClass().getResourceAsStream("/snapshot.sql");
                 var rows = statement.executeQuery(new String(sql.readAllBytes(), StandardCharsets.UTF_8))) {
                long rank = 0;
                while (rows.next()) {
                    result.add(Row.of(
                        rows.getLong(1), rows.getString(2), rows.getBigDecimal(3).setScale(4),
                        rows.getBigDecimal(4), rows.getString(5), rows.getString(6),
                        rows.getString(7), rows.getString(8), ++rank));
                }
            }
        }
        return result;
    }
}
