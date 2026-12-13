package q10;

import java.io.BufferedReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

final class Events {
    enum Table {
        N("q_nations", 1, "n_id,n_name",
            id(), DataTypes.STRING()),
        C("q_customers", 1, "c_id,c_nation,c_name,c_balance,c_address,c_phone,c_comment",
            id(), id(), DataTypes.STRING(), DataTypes.DECIMAL(15, 2),
            DataTypes.STRING(), DataTypes.STRING(), DataTypes.STRING()),
        O("q_orders", 1, "o_id,o_customer,order_day",
            id(), id(), DataTypes.DATE()),
        L("q_lines", 2, "l_order,l_number,price,discount,return_flag",
            id(), id(), DataTypes.DECIMAL(15, 2), DataTypes.DECIMAL(3, 2),
            DataTypes.STRING());

        final String sqlName;
        final int primaryKeySize;
        final String[] names;
        final DataType[] types;

        Table(String sqlName, int primaryKeySize, String names, DataType... types) {
            this.sqlName = sqlName;
            this.primaryKeySize = primaryKeySize;
            this.names = names.split(",");
            this.types = types;
        }

        Schema schema() {
            var schema = Schema.newBuilder();
            for (int i = 0; i < names.length; i++) {
                schema.column(names[i], types[i].notNull());
            }
            return schema.primaryKey(Arrays.copyOf(names, primaryKeySize)).build();
        }

        TypeInformation<Row> rowType() {
            var columns = Arrays.stream(types)
                .map(type -> TypeInformation.of(type.getConversionClass()))
                .toArray(TypeInformation<?>[]::new);
            return Types.ROW_NAMED(names, columns);
        }

        private static DataType id() {
            return DataTypes.BIGINT();
        }
    }

    private final EnumMap<Table, List<Row>> rows = new EnumMap<>(Table.class);

    Events() {
        for (Table table : Table.values()) {
            rows.put(table, new ArrayList<>());
        }
    }

    List<Row> rows(Table table) {
        return rows.get(table);
    }

    long size() {
        return rows.values().stream().mapToLong(List::size).sum();
    }

    static Events parse(String input) {
        var events = new Events();
        input.lines().forEach(events::add);
        return events;
    }

    static Events read(Path path) throws IOException {
        var events = new Events();
        try (BufferedReader reader = Files.newBufferedReader(path)) {
            String line;
            for (long number = 1; (line = reader.readLine()) != null; number++) {
                try {
                    events.add(line);
                } catch (IllegalArgumentException | java.time.DateTimeException | ArithmeticException e) {
                    throw new IllegalArgumentException(path + " line " + number + ": " + e.getMessage(), e);
                }
            }
        }
        return events;
    }

    private void add(String line) {
        if (line.isBlank() || line.startsWith("#")) {
            return;
        }
        String[] parts = line.split("\t", -1);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Expected tab-separated table, operation and fields");
        }

        Table table = Table.valueOf(parts[0]);
        RowKind kind = switch (parts[1]) {
            case "+" -> RowKind.INSERT;
            case "=" -> RowKind.UPDATE_AFTER;
            case "-" -> RowKind.DELETE;
            default -> throw new IllegalArgumentException("Unknown operation " + parts[1]);
        };

        int fieldCount = kind == RowKind.DELETE ? table.primaryKeySize : table.types.length;
        if (parts.length != fieldCount + 2) {
            throw new IllegalArgumentException("Expected " + fieldCount + " fields for " + table);
        }

        Row row = Row.withPositions(kind, table.types.length);
        for (int i = 0; i < fieldCount; i++) {
            String value = parts[i + 2];
            Object field = switch (table.types[i].getLogicalType().getTypeRoot()) {
                case BIGINT -> Long.valueOf(value);
                case DATE -> LocalDate.parse(value);
                case DECIMAL -> parseDecimal(table.types[i], value);
                default -> value;
            };
            row.setField(i, field);
        }

        // DELETE uses the primary key. These placeholders satisfy the non-null schema.
        for (int i = fieldCount; i < table.types.length; i++) {
            Object placeholder = switch (table.types[i].getLogicalType().getTypeRoot()) {
                case BIGINT -> 0L;
                case DATE -> LocalDate.EPOCH;
                case DECIMAL -> BigDecimal.ZERO.setScale(2);
                default -> "";
            };
            row.setField(i, placeholder);
        }
        rows(table).add(row);
    }

    private static BigDecimal parseDecimal(DataType type, String value) {
        var decimal = (DecimalType) type.getLogicalType();
        BigDecimal parsed = new BigDecimal(value).setScale(decimal.getScale());
        if (parsed.precision() > decimal.getPrecision()) {
            throw new IllegalArgumentException("Decimal out of range: " + value);
        }
        return parsed;
    }
}
