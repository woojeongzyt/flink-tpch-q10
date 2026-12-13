package q10;

import java.io.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.types.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

/** Local MiniCluster harness. Static controls are test-only, not a distributed connector. */
class ContinuousRecoveryTest {
    static final ConcurrentMap<String, Control> CONTROLS = new ConcurrentHashMap<>();
    static class Control {
        volatile int stage;
        final AtomicBoolean fail = new AtomicBoolean();
        final AtomicInteger failures = new AtomicInteger();
        final AtomicInteger sourceRestores = new AtomicInteger();
        final AtomicInteger sinkRestores = new AtomicInteger();
        final ConcurrentMap<Long, Map<String,Integer>> offsets = new ConcurrentHashMap<>();
        final ConcurrentMap<Long, List<Row>> snapshots = new ConcurrentHashMap<>();
        final Set<Long> completed = ConcurrentHashMap.newKeySet();
    }
    record Cursor(int offset) implements SourceSplit, Serializable {
        public String splitId() { return "only-split"; }
    }
    static class Codec<T extends Serializable> implements SimpleVersionedSerializer<T> {
        public int getVersion() { return 1; }
        public byte[] serialize(T value) throws IOException {
            var b = new ByteArrayOutputStream();
            try(var out = new ObjectOutputStream(b)) { out.writeObject(value); }
            return b.toByteArray();
        }
        @SuppressWarnings("unchecked") public T deserialize(int version, byte[] bytes) throws IOException {
            if(version != 1) throw new IOException("Unknown version");
            try(var in = new ObjectInputStream(new ByteArrayInputStream(bytes))) { return (T)in.readObject(); }
            catch(ClassNotFoundException e) { throw new IOException(e); }
        }
    }
    static class GatedSource implements Source<Row, Cursor, Boolean> {
        final String id, table;
        final List<Row> rows;
        final int[] limits;
        GatedSource(String id, String table, List<Row> rows, int[] limits) {
            this.id=id; this.table=table; this.rows=rows; this.limits=limits;
        }
        public Boundedness getBoundedness(){ return Boundedness.CONTINUOUS_UNBOUNDED; }
        public SimpleVersionedSerializer<Cursor> getSplitSerializer(){ return new Codec<>(); }
        public SimpleVersionedSerializer<Boolean> getEnumeratorCheckpointSerializer(){ return new Codec<>(); }
        public SplitEnumerator<Cursor,Boolean> createEnumerator(SplitEnumeratorContext<Cursor> c){ return enumerator(c,false); }
        public SplitEnumerator<Cursor,Boolean> restoreEnumerator(SplitEnumeratorContext<Cursor> c, Boolean assigned){ return enumerator(c,assigned); }
        SplitEnumerator<Cursor,Boolean> enumerator(SplitEnumeratorContext<Cursor> c, boolean assigned) {
            return new SplitEnumerator<>() {
                boolean sent=assigned;
                public void start(){}
                public void addReader(int subtask){ if(!sent){ c.assignSplit(new Cursor(0),subtask);sent=true; } }
                public void handleSplitRequest(int subtask,String host){}
                public void addSplitsBack(List<Cursor> splits,int subtask){ sent=false; }
                public Boolean snapshotState(long checkpoint){return sent;}
                public void close(){}
            };
        }
        public SourceReader<Row,Cursor> createReader(SourceReaderContext context) {
            return new SourceReader<>() {
                int offset; boolean assigned;
                private Control control(){return CONTROLS.get(id);}
                public void start(){}
                public InputStatus pollNext(ReaderOutput<Row> out) {
                    if(!assigned) return InputStatus.NOTHING_AVAILABLE;
                    if(table.equals("L") && control().fail.compareAndSet(true,false)) {
                        control().failures.incrementAndGet();
                        throw new RuntimeException("INTENTIONAL_Q10_CHECKPOINT_FAILURE");
                    }
                    if(offset < limits[control().stage]) { out.collect(Row.copy(rows.get(offset++))); return InputStatus.MORE_AVAILABLE; }
                    return InputStatus.NOTHING_AVAILABLE;
                }
                public CompletableFuture<Void> isAvailable(){
                    return CompletableFuture.runAsync(()->{}, CompletableFuture.delayedExecutor(20,TimeUnit.MILLISECONDS));
                }
                public List<Cursor> snapshotState(long checkpoint){
                    control().offsets.computeIfAbsent(checkpoint,k->new ConcurrentHashMap<>()).put(table,offset);
                    return assigned ? List.of(new Cursor(offset)) : List.of();
                }
                public void addSplits(List<Cursor> splits){
                    if(!splits.isEmpty()) {offset=splits.get(0).offset();assigned=true;
                        if(offset>0)control().sourceRestores.incrementAndGet();}
                }
                public void notifyNoMoreSplits(){}
                public void close(){}
            };
        }
    }
    static class SnapshotSink extends RichSinkFunction<Row> implements CheckpointedFunction, CheckpointListener {
        final String id;
        transient ListState<Row> state;
        final Map<Row,Integer> current=new HashMap<>();
        SnapshotSink(String id){this.id=id;}
        public void invoke(Row row, Context context){
            int delta=(row.getKind()==RowKind.INSERT || row.getKind()==RowKind.UPDATE_AFTER)?1:-1;
            Row copy=Row.copy(row);copy.setKind(RowKind.INSERT);
            if(current.merge(copy,delta,Integer::sum)==0) current.remove(copy);
        }
        public void initializeState(FunctionInitializationContext context) throws Exception {
            state=context.getOperatorStateStore().getListState(new ListStateDescriptor<>("materialized-rows", Row.class));
            if(context.isRestored()) {for(Row row:state.get())current.put(row,1); CONTROLS.get(id).sinkRestores.incrementAndGet();}
        }
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            for(int count:current.values()) if(count!=1)throw new IllegalStateException("Invalid row multiplicity "+count);
            var rows=current.keySet().stream().sorted(Comparator.comparingLong(x->(Long)x.getField(8))).toList();
            state.update(rows);
            CONTROLS.get(id).snapshots.put(context.getCheckpointId(),rows);
        }
        public void notifyCheckpointComplete(long checkpoint){ CONTROLS.get(id).completed.add(checkpoint); }
    }
    @ParameterizedTest(name="continuous p={0}, failure={1}")
    @CsvSource({"1,false","4,false","1,true","4,true"})
    @org.junit.jupiter.api.Timeout(180)
    void validatesStagesAndRecovery(int parallelism, boolean injectFailure) throws Exception {
        var initial=new StringBuilder("N|+|1|CHINA\nN|+|2|FRANCE\n");
        for(int k=1;k<=22;k++) initial.append("C|+|%d|1|C%d|0.00|A|P|C\nO|+|%d|%d|1993-11-01\nL|+|%d|1|50.00|0.00|R\n".formatted(k,k,k,k,k));
        String[] updates={initial.toString(),"L|=|22|1|120.00|0.00|R\n", "L|-|22|1\nO|=|1|1|1994-01-01\n", "L|+|22|1|100.01|0.07|R\nC|=|22|2|Changed|1.23|A|P|C\nN|=|2|RENAMED\n"};
        var prefixes=new ArrayList<Events>();String history="";
        for(String update:updates){ history+=update;prefixes.add(Events.parse(history.replace('|','\t'))); }
        String id=UUID.randomUUID().toString();var control=new Control();CONTROLS.put(id,control);
        var env=StreamExecutionEnvironment.getExecutionEnvironment();env.setParallelism(parallelism);
        env.enableCheckpointing(250);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        var cfg=new org.apache.flink.configuration.Configuration();
        cfg.setString("restart-strategy.type","fixed-delay");
        cfg.setString("restart-strategy.fixed-delay.attempts","1");
        cfg.setString("restart-strategy.fixed-delay.delay","100 ms");env.configure(cfg);
        var inputs=new EnumMap<Events.Table,DataStream<Row>>(Events.Table.class);
        for(var table:Events.Table.values()){
            int[] limits=prefixes.stream().mapToInt(e->e.rows(table).size()).toArray();
            inputs.put(table,env.fromSource(new GatedSource(id,table.name(),prefixes.get(3).rows(table),limits),WatermarkStrategy.noWatermarks(),table.name(),table.rowType()).setParallelism(1));
        }
        Q10.stream(env,inputs,LocalDate.of(1993,10,1)).addSink(new SnapshotSink(id)).setParallelism(1);
        var job=env.executeAsync("Q10 continuous stage/recovery test");
        try {
            for(int stage=0;stage<4;stage++) {
                control.stage=stage;
                awaitStage(control,prefixes.get(stage),job);
                if(stage==0 && injectFailure) {
                    int before=control.sinkRestores.get();control.fail.set(true);
                    long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);
                    while(control.sinkRestores.get()==before && System.nanoTime()<until)Thread.sleep(20);
                    assertEquals(1,control.failures.get(),"Injected fault must execute exactly once");
                    assertTrue(control.sinkRestores.get()>before,"Sink must restore checkpoint state");
                    assertTrue(control.sourceRestores.get()>0,"Source must restore a nonzero checkpoint cursor");
                    control.completed.clear(); // Require a new completed checkpoint after restoration.
                    awaitStage(control,prefixes.get(stage),job);
                }
            }
            assertEquals(injectFailure?1:0,control.failures.get());
        } finally {job.cancel().get(30,TimeUnit.SECONDS);CONTROLS.remove(id);}
    }
    void awaitStage(Control c, Events events, org.apache.flink.core.execution.JobClient job) throws Exception {
        var expected=new Q10Test().snapshot(events);
        long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);
        while(System.nanoTime()<until) {
            for(long checkpoint:c.completed) {
                var offsets=c.offsets.get(checkpoint);
                boolean boundary=offsets!=null && Arrays.stream(Events.Table.values()).allMatch(t->Objects.equals(offsets.get(t.name()),events.rows(t).size()));
                if(boundary && c.snapshots.containsKey(checkpoint)) {
                    assertEquals(expected,c.snapshots.get(checkpoint),"Completed checkpoint "+checkpoint);
                    System.out.printf("Q10_STAGE_VERIFIED job=%s stage=%d checkpoint=%d rows=%d failures=%d sourceRestores=%d sinkRestores=%d%n",
                        job.getJobID(),c.stage,checkpoint,expected.size(),c.failures.get(),c.sourceRestores.get(),c.sinkRestores.get());
                    return;
                }
            }
            if(job.getJobStatus().get().isGloballyTerminalState()) fail("Job terminated before stage validation");
            Thread.sleep(20);
        }
        fail("Timed out waiting for a completed checkpoint at stage "+c.stage);
    }
}
