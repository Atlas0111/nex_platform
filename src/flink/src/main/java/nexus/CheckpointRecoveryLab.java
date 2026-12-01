package nexus;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

/** Local task failure after a completed checkpoint; no external sink guarantee. */
public final class CheckpointRecoveryLab {
    private static final int PREFIX = 4;
    private static final int TOTAL = 8;

    public static final class FixtureSource extends RichParallelSourceFunction<Tuple3<String, Long, Long>>
            implements CheckpointedFunction, CheckpointListener {
        private transient ListState<Integer> offsetState;
        private int offset;
        private boolean restored;
        private volatile boolean running = true;
        private volatile long firstBoundaryCheckpoint = -1;
        private volatile long completedBoundaryCheckpoint = -1;

        @Override public void initializeState(FunctionInitializationContext ctx) throws Exception {
            offsetState = ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("source-offset", Types.INT));
            restored = ctx.isRestored();
            offset = 0;
            if (restored) {
                int entries = 0;
                for (int x : offsetState.get()) { offset = x; entries++; }
                if (entries != 1 || offset != PREFIX) throw new IllegalStateException("wrong restored offset");
            }
        }

        @Override public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            offsetState.clear();
            offsetState.add(offset);
            if (!restored && offset == PREFIX && firstBoundaryCheckpoint < 0) {
                firstBoundaryCheckpoint = ctx.getCheckpointId();
            }
        }

        @Override public void notifyCheckpointComplete(long checkpointId) {
            if (!restored && firstBoundaryCheckpoint >= 0 && checkpointId >= firstBoundaryCheckpoint) {
                completedBoundaryCheckpoint = checkpointId;
            }
        }

        @Override public void run(SourceContext<Tuple3<String, Long, Long>> ctx) throws Exception {
            int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
            if (restored) {
                if (attempt != 1 || offset != PREFIX) throw new IllegalStateException("unexpected restart attempt");
                System.out.println("NEXUS_RECOVERY_RESTORED|" + offset + "|" + attempt);
            } else if (attempt != 0) {
                throw new IllegalStateException("restart without checkpoint state");
            }
            int limit = restored ? TOTAL : PREFIX;
            while (running && offset < limit) {
                synchronized (ctx.getCheckpointLock()) {
                    long id = offset + 1L;
                    String key = id % 2 == 1 ? "A" : "B";
                    ctx.collect(Tuple3.of(key, id, id + 1));
                    offset++;
                }
            }
            if (!restored && running) {
                long deadline = System.nanoTime() + 60_000_000_000L;
                while (running && completedBoundaryCheckpoint < 0 && System.nanoTime() < deadline) {
                    Thread.sleep(20);
                }
                if (!running) return;
                if (completedBoundaryCheckpoint < 0) throw new IllegalStateException("no completed prefix checkpoint");
                System.out.println("NEXUS_RECOVERY_INJECTED|" + completedBoundaryCheckpoint + "|" + offset + "|" + attempt);
                throw new IllegalStateException("NEXUS intentional source failure after completed checkpoint");
            }
        }

        @Override public void cancel() { running = false; }
    }

    public static final class RunningTotal extends KeyedProcessFunction<String, Tuple3<String, Long, Long>, String> {
        private transient ValueState<Long> count;
        private transient ValueState<Long> total;
        private transient ValueState<Long> lastId;

        @Override public void open(Configuration configuration) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("quantity", Types.LONG));
            lastId = getRuntimeContext().getState(new ValueStateDescriptor<>("last-id", Types.LONG));
        }

        private static long zero(Long v) { return v == null ? 0L : v; }

        @Override public void processElement(Tuple3<String, Long, Long> event, Context ctx, Collector<String> out)
                throws Exception {
            long previous = zero(lastId.value());
            long expected = previous == 0 ? (event.f0.equals("A") ? 1 : 2) : previous + 2;
            if (event.f1 != expected) throw new IllegalStateException("missing or duplicate event in keyed state");
            long n = Math.addExact(zero(count.value()), 1);
            long q = Math.addExact(zero(total.value()), event.f2);
            count.update(n);
            total.update(q);
            lastId.update(event.f1);
            // Emit only after the last event for each key, so these records
            // validate restored state, not transactional external sink behavior.
            if (event.f1 >= 7) {
                int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
                out.collect("R|" + event.f0 + "|" + n + "|" + q + "|" + event.f1 + "|" + attempt);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("checkpoint directory required");
        Path path = Path.of(args[0]).toAbsolutePath();
        Files.createDirectory(path);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        env.enableCheckpointing(200L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(path.toUri().toString());
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(100L);
        env.getCheckpointConfig().setCheckpointTimeout(30000L);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, Time.milliseconds(100)));
        var source = env.addSource(new FixtureSource(), Types.TUPLE(Types.STRING, Types.LONG, Types.LONG))
                .name("checkpointed fixture offset").uid("nexus-recovery-source");
        var result = source.keyBy(e -> e.f0).process(new RunningTotal())
                .name("checkpointed keyed totals").uid("nexus-recovery-keyed");
        List<String> output = new ArrayList<>();
        try (CloseableIterator<String> it = result.executeAndCollect("NEXUS checkpoint recovery")) {
            while (it.hasNext()) {
                if (output.size() >= 8) throw new IllegalStateException("recovery output budget");
                output.add(it.next());
            }
        }
        Collections.sort(output);
        System.out.println("NEXUS_RECOVERY_RAW_BEGIN");
        System.out.println("VERSION|" + EnvironmentInformation.getVersion());
        for (String row : output) System.out.println(row);
        System.out.println("NEXUS_RECOVERY_RAW_END");
    }
}
