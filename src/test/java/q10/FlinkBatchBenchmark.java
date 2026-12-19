package q10;

import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import static q10.FullRecomputationBenchmark.*;

/** Three-way comparison. Only base rows survive between bounded batch jobs. */
public final class FlinkBatchBenchmark {
    private final EnumMap<Events.Table, Map<Row,Row>> tables = new EnumMap<>(Events.Table.class);

    private void apply(Events changes) {
        for (var t : Events.Table.values()) {
            var state = tables.computeIfAbsent(t, ignored -> new LinkedHashMap<>());
            for (Row change : changes.rows(t)) {
                Row key = Row.withPositions(t.primaryKeySize);
                for (int j = 0; j < t.primaryKeySize; j++) key.setField(j, change.getField(j));
                if (change.getKind() == RowKind.DELETE) {
                    if (state.remove(key) == null) throw new IllegalStateException("Missing key " + key);
                } else {
                    Row row = Row.copy(change);
                    row.setKind(RowKind.INSERT);
                    state.put(key, row);
                }
            }
        }
    }

    // One local JVM, one batch job at a time, one sink subtask.
    private static final List<Row> OUTPUT = Collections.synchronizedList(new ArrayList<>());
    public static final class LocalSink extends org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction<Row> {
        @Override public void invoke(Row row, Context ctx) {
            OUTPUT.add(Row.copy(row));
        }
    }

    private List<Row> query(String sql) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);
        var db = StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
        db.getConfig().set("table.exec.resource.default-parallelism", "1");
        for (var t : Events.Table.values()) {
            var input = env.fromCollection(new ArrayList<>(tables.get(t).values()), t.rowType());
            db.createTemporaryView(t.sqlName, db.fromDataStream(input, t.schema()));
        }
        OUTPUT.clear();
        db.toDataStream(db.sqlQuery(sql)).addSink(new LocalSink()).setParallelism(1);
        env.execute("Q10 bounded full recomputation");
        var rows = new ArrayList<>(OUTPUT);
        rows.sort(Comparator.comparingLong(r -> (Long) r.getField(8)));
        return rows;
    }

    private List<Observation> batch(Workload w) throws Exception {
        String sql;
        try (var in = Objects.requireNonNull(Q10.class.getResourceAsStream("/q10.sql"))) {
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8).formatted("1993-10-01");
        }
        var result = new ArrayList<Observation>();
        for (var changes : w.batches()) {
            long start = System.nanoTime();
            apply(changes);
            long applied = System.nanoTime();
            var rows = query(sql);
            long end = System.nanoTime();
            result.add(new Observation(rows, seconds(applied-start), seconds(end-applied), seconds(end-start), -1));
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        Path dir = Files.createDirectory(Path.of(args[0]));
        int customers = Integer.parseInt(args[1]), size = Integer.parseInt(args[2]);
        int rep = Integer.parseInt(args[3]), count = Integer.parseInt(args[4]);
        var w = workload(customers, size, count, dir.resolve("input.tsv"));
        var runs = new LinkedHashMap<String,List<Observation>>();
        var order = new ArrayList<>(List.of("batch","flink","h2"));
        Collections.rotate(order, rep-1);
        for (String name : order) {
            System.out.println("Starting " + name);
            runs.put(name, switch (name) {
                case "batch" -> new FlinkBatchBenchmark().batch(w);
                case "flink" -> flink(w, 1, 250, dir.resolve("checkpoints"));
                default -> h2(w);
            });
        }
        try (var out = Files.newBufferedWriter(dir.resolve("metrics.csv"))) {
            out.write("customers,batch_size,repetition,stage,phase,updates,engine,elapsed_seconds,apply_seconds,query_seconds,checkpoint,rows,sha256,input_sha256\n");
            for (int i=0; i<count+2; i++) {
                var expected = runs.get("h2").get(i).rows();
                String phase = i==0 ? "initial" : i==1 ? "warmup" : "measured";
                for (var name : order) {
                    var o = runs.get(name).get(i);
                    if (!expected.equals(o.rows()) || expected.size()!=20)
                        throw new AssertionError(name+" stage "+i+" expected "+expected+" actual "+o.rows());
                    out.write(String.format(Locale.ROOT,"%d,%d,%d,%d,%s,%d,%s,%.9f,%.9f,%.9f,%d,%d,%s,%s%n",
                        customers,size,rep,i,phase,w.batches().get(i).size(),name,o.elapsed(),o.apply(),
                        o.query(),o.checkpoint(),expected.size(),digest(o.rows()),w.sha256()));
                }
            }
        }
    }
}

