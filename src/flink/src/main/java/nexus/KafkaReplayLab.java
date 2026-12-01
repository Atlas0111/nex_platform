package nexus;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.AppInfoParser;

/** Real KafkaSource explicit start/stop offsets; two bounded streaming executions. */
public final class KafkaReplayLab {
    private static final String BROKER = "127.0.0.1:9092";
    private static final int PER_PARTITION = 6;

    private static final class WithOffset implements KafkaRecordDeserializationSchema<String> {
        @Override public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<String> out) {
            out.collect(r.partition()+"|"+r.offset()+"|"+
                new String(r.key(),StandardCharsets.UTF_8)+"|"+
                new String(r.value(),StandardCharsets.UTF_8));
        }
        @Override public TypeInformation<String> getProducedType() { return Types.STRING; }
    }

    private static List<String> read(String topic, int start, String group) throws Exception {
        Map<TopicPartition,Long> starts = new HashMap<>(), stops = new HashMap<>();
        for (int p=0;p<2;p++) {
            starts.put(new TopicPartition(topic,p),(long)start);
            stops.put(new TopicPartition(topic,p),(long)PER_PARTITION);
        }
        var source = KafkaSource.<String>builder()
            .setBootstrapServers(BROKER).setTopics(topic).setGroupId(group)
            .setStartingOffsets(OffsetsInitializer.offsets(starts))
            .setBounded(OffsetsInitializer.offsets(stops))
            .setDeserializer(new WithOffset()).build();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        List<String> result = new ArrayList<>();
        try (CloseableIterator<String> it = env.fromSource(source,WatermarkStrategy.noWatermarks(),
                "explicit Kafka offset range").executeAndCollect("NEXUS "+group)) {
            while (it.hasNext()) {
                if (result.size() >= 24) throw new IllegalStateException("Kafka replay output bound");
                result.add(it.next());
            }
        }
        Collections.sort(result);
        return result;
    }

    public static void main(String[] args) throws Exception {
        String topic="nexus-flink-"+UUID.randomUUID();
        try (AdminClient admin=AdminClient.create(Map.of("bootstrap.servers",BROKER))) {
            admin.createTopics(List.of(new NewTopic(topic,2,(short)1))).all().get(30,TimeUnit.SECONDS);
            Properties props=new Properties();
            props.put("bootstrap.servers",BROKER);
            props.put("key.serializer",StringSerializer.class.getName());
            props.put("value.serializer",StringSerializer.class.getName());
            props.put("acks","all");
            props.put("enable.idempotence","true");
            try (KafkaProducer<String,String> producer=new KafkaProducer<>(props)) {
                for(int p=0;p<2;p++) for(int i=0;i<PER_PARTITION;i++) {
                    var m=producer.send(new ProducerRecord<>(topic,p,"K"+p,
                            String.valueOf(100*p+i+1))).get(15,TimeUnit.SECONDS);
                    if(m.partition()!=p||m.offset()!=i) throw new IllegalStateException("unexpected produced offset");
                }
            }
            Map<TopicPartition,OffsetSpec> spec=new HashMap<>();
            for(int p=0;p<2;p++) spec.put(new TopicPartition(topic,p),OffsetSpec.latest());
            var ends=admin.listOffsets(spec).all().get(15,TimeUnit.SECONDS);
            for(var v:ends.values()) if(v.offset()!=PER_PARTITION) throw new IllegalStateException("broker end offset");
            List<String> full=read(topic,0,topic+"-full");
            List<String> suffix=read(topic,3,topic+"-suffix");
            System.out.println("NEXUS_KAFKA_RAW_BEGIN");
            System.out.println("VERSION|"+EnvironmentInformation.getVersion());
            System.out.println("KAFKA_CLIENT|"+AppInfoParser.getVersion());
            System.out.println("END|0|"+ends.get(new TopicPartition(topic,0)).offset());
            System.out.println("END|1|"+ends.get(new TopicPartition(topic,1)).offset());
            for(String row:full) System.out.println("FULL|"+row);
            for(String row:suffix) System.out.println("SUFFIX|"+row);
            System.out.println("NEXUS_KAFKA_RAW_END");
        }
    }
}
