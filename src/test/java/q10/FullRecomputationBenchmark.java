package q10;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;

/** Opt-in performance main, deliberately not a JUnit test. Original 75 tests unchanged. */
public final class FullRecomputationBenchmark {
    record Workload(List<Events> batches, Events all, Map<Events.Table,int[]> limits, String sha256) {}
    record Observation(List<Row> rows, double apply, double query, double elapsed, long checkpoint) {}

    static Workload workload(int customers, int batchSize, int measuredBatches, Path input) throws Exception {
        if(customers < 25 || batchSize < 1 || batchSize > customers || measuredBatches < 1) throw new IllegalArgumentException("Invalid workload size");
        var base = new StringBuilder();
        for(int n=1;n<=25;n++) base.append("N|+|%d|Nation %d\n".formatted(n,n));
        for(int c=1;c<=customers;c++) {
            base.append("C|+|%d|%d|Customer %d|0.00|Address|Phone|Comment\n".formatted(c,c%25+1,c));
            for(int j=0;j<4;j++) {
                int order=c*4+j;
                base.append("O|+|%d|%d|%s\n".formatted(order,c,j==3?"1994-01-01":"1993-11-01"));
                base.append("L|+|%d|1|%d.01|0.03|R\n".formatted(order,100+order%250));
                base.append("L|+|%d|2|25.00|0.05|N\n".formatted(order));
            }
        }
        var text = new ArrayList<String>(); text.add(base.toString());
        // Each cycle has an upsert, a legal deletion, a reinsertion, then a date update.
        // Four batches target the same keys; next cycle advances to another key range.
        for(int b=0;b<=measuredBatches;b++) {
            var updates=new StringBuilder();
            for(int k=0;k<batchSize;k++) {
                int c=((b/4)*batchSize+k)%customers+1, order=c*4;
                switch(b%4) {
                    case 0 -> updates.append("L|=|%d|1|%d.01|0.07|R\n".formatted(order,300+(b+k)%250));
                    case 1 -> updates.append("L|-|%d|2\n".formatted(order));
                    case 2 -> updates.append("L|+|%d|2|50.00|0.05|R\n".formatted(order));
                    case 3 -> updates.append("O|=|%d|%d|%s\n".formatted(order,c,(b/4)%2==0?"1994-01-01":"1993-11-01"));
                }
            }
            text.add(updates.toString());
        }
        var all=new Events(); var batches=new ArrayList<Events>();
        var limits=new EnumMap<Events.Table,int[]>(Events.Table.class);
        for(var t:Events.Table.values()) limits.put(t,new int[text.size()]);
        try(var out=Files.newBufferedWriter(input,StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW)) {
            for(int i=0;i<text.size();i++) {
                String block=text.get(i).replace('|','\t');
                out.write("# stage="+i+(i==0?" initial":i==1?" warmup":" measured")+"\n");out.write(block);
                var batch=Events.parse(block);batches.add(batch);
                for(var t:Events.Table.values()) {
                    all.rows(t).addAll(batch.rows(t));limits.get(t)[i]=all.rows(t).size();
                }
            }
        }
        return new Workload(batches,all,limits,HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(input))));
    }

    static List<Observation> h2(Workload w) throws Exception {
        var result=new ArrayList<Observation>();
        long setup=System.nanoTime();
        try(var reference=new H2FullRecomputation()) {
            for(int i=0;i<w.batches.size();i++) {
                long start=i==0?setup:System.nanoTime();
                long applyStart=System.nanoTime();reference.apply(w.batches.get(i));long applied=System.nanoTime();
                var rows=reference.snapshot();long end=System.nanoTime();
                result.add(new Observation(rows,seconds(applied-applyStart),seconds(end-applied),seconds(end-start),-1));
            }
        }
        return result;
    }

    static List<Observation> flink(Workload w,int parallelism,int interval,Path checkpoints) throws Exception {
        long setup=System.nanoTime();
        String id=UUID.randomUUID().toString();
        var control=new ContinuousRecoveryTest.Control();
        ContinuousRecoveryTest.CONTROLS.put(id,control);
        JobClient job=null;
        try {
            var env=StreamExecutionEnvironment.getExecutionEnvironment();env.setParallelism(parallelism);
            var config=new org.apache.flink.configuration.Configuration();
            config.set(org.apache.flink.configuration.CheckpointingOptions.CHECKPOINT_STORAGE,"filesystem");
            config.set(org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTS_DIRECTORY,checkpoints.toUri().toString());
            config.setString("restart-strategy.type","none");
            env.configure(config);
            env.enableCheckpointing(interval);env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
            var inputs=new EnumMap<Events.Table,DataStream<Row>>(Events.Table.class);
            for(var t:Events.Table.values()) inputs.put(t,env.fromSource(
                new ContinuousRecoveryTest.GatedSource(id,t.name(),w.all.rows(t),w.limits.get(t)),
                WatermarkStrategy.noWatermarks(),t.name(),t.rowType()).setParallelism(1));
            Q10.stream(env,inputs,LocalDate.of(1993,10,1))
                .addSink(new ContinuousRecoveryTest.SnapshotSink(id)).setParallelism(1);
            job=env.executeAsync("Q10 full recomputation comparison");
            var result=new ArrayList<Observation>();
            for(int stage=0;stage<w.batches.size();stage++) {
                long start=stage==0?setup:System.nanoTime();
                control.stage=stage;
                long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
                long lastStatus=0;boolean found=false;
                while(System.nanoTime()<deadline) {
                    for(long cp:new TreeSet<>(control.completed)) {
                        var offsets=control.offsets.get(cp);final int s=stage;
                        boolean boundary=offsets!=null && Arrays.stream(Events.Table.values())
                            .allMatch(t->Objects.equals(offsets.get(t.name()),w.limits.get(t)[s]));
                        var rows=control.snapshots.get(cp);
                        if(boundary && rows!=null) {
                            long end=System.nanoTime();
                            result.add(new Observation(List.copyOf(rows),Double.NaN,Double.NaN,seconds(end-start),cp));
                            found=true;break;
                        }
                    }
                    if(found) break;
                    if(System.nanoTime()-lastStatus>TimeUnit.SECONDS.toNanos(1)) {
                        if(job.getJobStatus().get(10,TimeUnit.SECONDS).isGloballyTerminalState())
                            throw new IllegalStateException("Flink job terminated at stage "+stage);
                        lastStatus=System.nanoTime();
                    }
                    Thread.sleep(2);
                }
                if(!found) throw new IllegalStateException("Stage timeout: "+stage);
                // Keep only this boundary; an older boundary has fewer events and cannot match a later one.
                long accepted=result.get(result.size()-1).checkpoint;
                control.completed.removeIf(cp->cp<accepted);
                control.offsets.keySet().removeIf(cp->cp<accepted);
                control.snapshots.keySet().removeIf(cp->cp<accepted);
            }
            return result;
        } finally {
            if(job!=null) job.cancel().get(30,TimeUnit.SECONDS);
            ContinuousRecoveryTest.CONTROLS.remove(id);
        }
    }

    static double seconds(long ns){return ns/1e9;}
    static String digest(List<Row> rows) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
            .digest(rows.toString().getBytes(StandardCharsets.UTF_8)));
    }
    public static void main(String[] args) throws Exception {
        if(args.length!=7) throw new IllegalArgumentException("output-dir customers batch-size measured-batches p repetition checkpoint-ms");
        var dir=Path.of(args[0]);Files.createDirectories(dir);
        int customers=Integer.parseInt(args[1]),batch=Integer.parseInt(args[2]),count=Integer.parseInt(args[3]);
        int p=Integer.parseInt(args[4]),rep=Integer.parseInt(args[5]),interval=Integer.parseInt(args[6]);
        var w=workload(customers,batch,count,dir.resolve("input.tsv"));
        List<Observation> full,incremental;
        // Rotate engine order; a fresh JVM is used for each paired repetition.
        if(rep%2==1) {full=h2(w);incremental=flink(w,p,interval,dir.resolve("checkpoints"));}
        else {incremental=flink(w,p,interval,dir.resolve("checkpoints"));full=h2(w);}
        for(int i=0;i<w.batches.size();i++)
            if(!full.get(i).rows.equals(incremental.get(i).rows))
                throw new AssertionError("Different full rows at stage "+i+" H2="+full.get(i).rows+" Flink="+incremental.get(i).rows);
        // Anchor the persistent reference to the original fresh-database oracle, outside all timers.
        for(int stage:new int[]{0,w.batches.size()-1}) {
            var prefix=new Events();
            for(int i=0;i<=stage;i++) for(var t:Events.Table.values()) prefix.rows(t).addAll(w.batches.get(i).rows(t));
            if(!new Q10Test().snapshot(prefix).equals(full.get(stage).rows)) throw new AssertionError("Reference drift");
        }
        try(var csv=Files.newBufferedWriter(dir.resolve("metrics.csv"),StandardOpenOption.CREATE_NEW);
            var evidence=Files.newBufferedWriter(dir.resolve("observations.txt"),StandardOpenOption.CREATE_NEW)) {
            csv.write("customers,batch_size,parallelism,repetition,stage,phase,updates,cumulative_input,engine,elapsed_seconds,apply_seconds,query_seconds,checkpoint,rows,sha256\n");
            long cumulative=0;
            for(int i=0;i<w.batches.size();i++) {
                cumulative+=w.batches.get(i).size();String phase=i==0?"initial":i==1?"warmup":"measured";
                evidence.write("stage="+i+" phase="+phase+" full_rows_equal=true\n"+full.get(i).rows+"\n");
                for(String engine:List.of("h2","flink")) {
                    var o=(engine.equals("h2")?full:incremental).get(i);
                    csv.write(String.format(Locale.ROOT,"%d,%d,%d,%d,%d,%s,%d,%d,%s,%.9f,%.9f,%.9f,%d,%d,%s%n",
                        customers,batch,p,rep,i,phase,w.batches.get(i).size(),cumulative,engine,
                        o.elapsed,o.apply,o.query,o.checkpoint,o.rows.size(),digest(o.rows)));
                }
            }
        }
        Files.writeString(dir.resolve("manifest.txt"),"input_sha256="+w.sha256+"\ncustomers="+customers
            +"\nbatch_size="+batch+"\nmeasured_batches="+count+"\ncheckpoint_ms="+interval
            +"\ncheckpoint_storage=filesystem\nrestart_strategy=none\nengine_order="+(rep%2==1?"h2,flink":"flink,h2")+"\nobservations_equal="+w.batches.size()+"\n");
        System.out.println("BASELINE_VERIFIED observations="+w.batches.size()+" input_sha256="+w.sha256);
    }
}
