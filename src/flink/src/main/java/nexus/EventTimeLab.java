package nexus;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Real bounded DataStream job. Fixed-point quantity units; no floating arithmetic. */
public final class EventTimeLab {
    private static Tuple4<String, Long, Long, Long> event(String key, long id, long ms, long qty) {
        return Tuple4.of(key, id, ms, qty);
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        // Field order: key, unique fixture ID, event timestamp (ms), integer quantity.
        var input = List.of(event("A",1,1000,2), event("A",2,8000,3),
                event("B",3,4000,7), event("A",4,12000,4),
                event("A",5,9000,5), event("B",6,18000,6),
                event("A",7,2000,9), event("A",8,22000,8));
        var source = env.fromCollection(input, Types.TUPLE(Types.STRING, Types.LONG, Types.LONG, Types.LONG));
        WatermarkStrategy<Tuple4<String, Long, Long, Long>> strategy =
            WatermarkStrategy.<Tuple4<String, Long, Long, Long>>forGenerator(ctx ->
                new WatermarkGenerator<Tuple4<String, Long, Long, Long>>() {
                    private long maximum = Long.MIN_VALUE + 1001L;
                    @Override public void onEvent(Tuple4<String, Long, Long, Long> e, long ts, WatermarkOutput out) {
                        maximum = Math.max(maximum, ts);
                        out.emitWatermark(new Watermark(maximum - 1000L - 1L));
                    }
                    @Override public void onPeriodicEmit(WatermarkOutput out) { }
                }).withTimestampAssigner((e, previous) -> e.f2);
        var lateTag = new OutputTag<Tuple4<String, Long, Long, Long>>("expired-late",
                Types.TUPLE(Types.STRING, Types.LONG, Types.LONG, Types.LONG));
        SingleOutputStreamOperator<String> windows = source.assignTimestampsAndWatermarks(strategy)
                .keyBy(e -> e.f0)
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .allowedLateness(Time.seconds(5))
                .sideOutputLateData(lateTag)
                .process(new ProcessWindowFunction<Tuple4<String, Long, Long, Long>, String, String, TimeWindow>() {
                    @Override public void process(String key, Context ctx,
                            Iterable<Tuple4<String, Long, Long, Long>> events, Collector<String> out) {
                        long count = 0, total = 0;
                        for (var e : events) {
                            count = Math.addExact(count, 1);
                            total = Math.addExact(total, e.f3);
                        }
                        out.collect("W|" + key + "|" + ctx.window().getStart() + "|" + count + "|" + total);
                    }
                });
        DataStream<String> late = windows.getSideOutput(lateTag)
                .map(e -> "L|" + e.f0 + "|" + e.f1 + "|" + e.f2 + "|" + e.f3)
                .returns(Types.STRING);
        List<String> output = new ArrayList<>();
        try (CloseableIterator<String> it = windows.union(late).executeAndCollect("NEXUS event-time windows")) {
            while (it.hasNext()) {
                if (output.size() >= 32) throw new IllegalStateException("output budget");
                output.add(it.next());
            }
        }
        Collections.sort(output);
        System.out.println("NEXUS_FLINK_RAW_BEGIN");
        System.out.println("VERSION|" + EnvironmentInformation.getVersion());
        for (String row : output) System.out.println(row);
        System.out.println("NEXUS_FLINK_RAW_END");
    }
}
