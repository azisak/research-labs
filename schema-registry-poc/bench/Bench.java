import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.serialization.*;

/**
 * Producer compression benchmark using the same Kafka client and codec libraries as Debezium's Connect worker.
 *
 *   export  <bootstrap> <topic> <since_ms> <file>           dump real CDC records (key, value) to a file
 *   produce <bootstrap> <file> <topic> <codec> <level|-> <batch.size> <linger.ms> <repeat>
 *   consume <bootstrap> <topic> <expected_records>
 *
 * produce/consume print one line "RESULT {json}". Producer settings match Kafka Connect's defaults
 * (acks=all, max.in.flight=1, idempotence off) except the ones passed in.
 */
public class Bench {
    static final com.sun.management.OperatingSystemMXBean OS =
        (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "export" -> export(a[1], a[2], Long.parseLong(a[3]), a[4]);
            case "produce" -> produce(a[1], a[2], a[3], a[4], a[5], Integer.parseInt(a[6]), Integer.parseInt(a[7]), Integer.parseInt(a[8]));
            case "consume" -> consume(a[1], a[2], Long.parseLong(a[3]));
            default -> throw new IllegalArgumentException(a[0]);
        }
    }

    static Properties consumerProps(String bootstrap) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return p;
    }

    static void export(String bootstrap, String topic, long since, String file) throws Exception {
        try (var c = new KafkaConsumer<byte[], byte[]>(consumerProps(bootstrap));
             var out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(file)))) {
            List<TopicPartition> tps = c.partitionsFor(topic).stream().map(pi -> new TopicPartition(topic, pi.partition())).toList();
            c.assign(tps);
            Map<TopicPartition, Long> q = new HashMap<>();
            tps.forEach(tp -> q.put(tp, since));
            var offs = c.offsetsForTimes(q);
            var end = c.endOffsets(tps);
            long remaining = 0;
            for (var tp : tps) {
                var o = offs.get(tp);
                long start = o == null ? end.get(tp) : o.offset();
                c.seek(tp, start);
                remaining += end.get(tp) - start;
            }
            long n = 0;
            while (remaining > 0) {
                for (var r : c.poll(Duration.ofSeconds(2))) {
                    if (r.value() == null) { remaining--; continue; }   // skip tombstones
                    byte[] k = r.key() == null ? new byte[0] : r.key();
                    out.writeInt(k.length); out.write(k);
                    out.writeInt(r.value().length); out.write(r.value());
                    n++; remaining--;
                }
            }
            System.out.println("exported " + n + " records from " + topic);
        }
    }

    static List<byte[][]> load(String file) throws IOException {
        List<byte[][]> recs = new ArrayList<>();
        try (var in = new DataInputStream(new BufferedInputStream(new FileInputStream(file)))) {
            while (in.available() > 0) {
                byte[] k = in.readNBytes(in.readInt());
                byte[] v = in.readNBytes(in.readInt());
                recs.add(new byte[][]{k, v});
            }
        }
        return recs;
    }

    static double metric(Map<MetricName, ? extends Metric> m, String name) {
        for (var e : m.entrySet())
            if (e.getKey().name().equals(name) && e.getKey().group().equals("producer-metrics"))
                return ((Number) e.getValue().metricValue()).doubleValue();
        return Double.NaN;
    }

    static long sendAll(KafkaProducer<byte[], byte[]> p, String topic, List<byte[][]> recs, int repeat) {
        long bytes = 0;
        for (int i = 0; i < repeat; i++)
            for (var r : recs) {
                p.send(new ProducerRecord<>(topic, r[0], r[1]));
                bytes += r[0].length + r[1].length;
            }
        p.flush();
        return bytes;
    }

    static long diskBytes(String bootstrap, String topic) throws Exception {
        Properties ap = new Properties();
        ap.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (var admin = Admin.create(ap)) {
            var nodes = admin.describeCluster().nodes().get().stream().map(Node::id).toList();
            long total = 0;
            for (var byBroker : admin.describeLogDirs(nodes).allDescriptions().get().values())
                for (var dir : byBroker.values())
                    for (var e : dir.replicaInfos().entrySet())
                        if (e.getKey().topic().equals(topic)) total += e.getValue().size();
            return total;
        }
    }

    static void produce(String bootstrap, String file, String topic, String codec, String level,
                        int batchSize, int linger, int repeat) throws Exception {
        var recs = load(file);
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");                       // Connect defaults
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, codec);
        if (!level.equals("-")) p.put("compression." + codec + ".level", level);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(batchSize));
        p.put(ProducerConfig.LINGER_MS_CONFIG, String.valueOf(linger));
        try (var prod = new KafkaProducer<byte[], byte[]>(p)) {
            // warm-up: JIT, native codec init, connections, metadata (separate topic, deleted by the caller)
            sendAll(prod, topic + ".warm", recs.subList(0, Math.min(recs.size(), 30000)), 1);
            Thread.sleep(500);
            long cpu0 = OS.getProcessCpuTime(), t0 = System.nanoTime();
            long bytes = sendAll(prod, topic, recs, repeat);
            long t1 = System.nanoTime(), cpu1 = OS.getProcessCpuTime();
            var m = prod.metrics();
            double secs = (t1 - t0) / 1e9;
            long n = (long) recs.size() * repeat;
            Thread.sleep(1500);
            long disk = diskBytes(bootstrap, topic);
            System.out.printf(Locale.ROOT,
                "RESULT {\"records\":%d,\"raw_bytes\":%d,\"seconds\":%.4f,\"cpu_seconds\":%.4f,\"disk_bytes\":%d," +
                "\"batch_size_avg\":%.1f,\"compression_rate_avg\":%.4f,\"requests\":%.0f}%n",
                n, bytes, secs, (cpu1 - cpu0) / 1e9, disk,
                metric(m, "batch-size-avg"), metric(m, "compression-rate-avg"), metric(m, "request-total"));
        }
    }

    static void drain(KafkaConsumer<byte[], byte[]> c, String topic, long expected) {
        var tps = c.partitionsFor(topic).stream().map(pi -> new TopicPartition(topic, pi.partition())).toList();
        c.assign(tps);
        c.seekToBeginning(tps);
        long n = 0;
        while (n < expected) n += c.poll(Duration.ofSeconds(2)).count();
    }

    static void consume(String bootstrap, String topic, long expected) throws Exception {
        try (var c = new KafkaConsumer<byte[], byte[]>(consumerProps(bootstrap))) {
            drain(c, topic + ".warm", 1);      // warm-up: JIT, connections, codec init
            long cpu0 = OS.getProcessCpuTime(), t0 = System.nanoTime();
            drain(c, topic, expected);
            long t1 = System.nanoTime(), cpu1 = OS.getProcessCpuTime();
            System.out.printf(Locale.ROOT, "RESULT {\"records\":%d,\"seconds\":%.4f,\"cpu_seconds\":%.4f}%n",
                expected, (t1 - t0) / 1e9, (cpu1 - cpu0) / 1e9);
        }
    }
}
