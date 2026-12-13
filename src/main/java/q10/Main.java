package q10;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

public final class Main {
    private Main() {}

    record Result(List<Row> rows, long changes, double seconds) {}

    static Result run(Events events, LocalDate start, int parallelism) throws Exception {
        return run(events, start, parallelism, event -> {});
    }

    private static Result run(
            Events events, LocalDate start, int parallelism, Consumer<Row> changelog)
            throws Exception {
        long begin = System.nanoTime();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        var current = new HashMap<Row, Integer>();
        long changes = 0;
        try (var iterator = Q10.stream(env, events, start).executeAndCollect()) {
            while (iterator.hasNext()) {
                Row event = iterator.next();
                changelog.accept(event);
                int difference = switch (event.getKind()) {
                    case INSERT, UPDATE_AFTER -> 1;
                    case DELETE, UPDATE_BEFORE -> -1;
                };

                Row row = Row.copy(event);
                row.setKind(RowKind.INSERT);
                int count = current.merge(row, difference, Integer::sum);
                if (count == 0) {
                    current.remove(row);
                }
                changes++;
            }
        }

        for (var entry : current.entrySet()) {
            if (entry.getValue() != 1) {
                throw new IllegalStateException("Unexpected final changelog multiplicity: " + entry);
            }
        }

        var rows = current.keySet().stream()
            .sorted(Comparator.comparingLong(row -> (Long) row.getField(8)))
            .toList();
        return new Result(rows, changes, (System.nanoTime() - begin) / 1e9);
    }

    public static void main(String[] args) throws Exception {
        boolean showChanges = args.length == 4 && args[3].equals("--changes");
        if (args.length != 3 && !showChanges) {
            throw new IllegalArgumentException(
                "Usage: q10.Main <events.tsv> <start-date YYYY-MM-DD> <parallelism> [--changes]"
            );
        }

        int parallelism = Integer.parseInt(args[2]);
        if (parallelism < 1) {
            throw new IllegalArgumentException("Parallelism must be positive");
        }

        var events = Events.read(Path.of(args[0]));
        var start = LocalDate.parse(args[1]);
        var result = run(events, start, parallelism, event -> {
            if (showChanges) {
                System.out.println("change " + event);
            }
        });

        result.rows().forEach(System.out::println);
        System.out.printf(Locale.ROOT,
            "parallelism=%d input=%d output_changes=%d seconds=%.3f events_per_second=%.1f%n",
            parallelism, events.size(), result.changes(), result.seconds(),
            events.size() / result.seconds());
    }
}
