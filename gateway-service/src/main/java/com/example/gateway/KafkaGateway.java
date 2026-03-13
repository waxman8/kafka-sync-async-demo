package com.example.gateway;

import com.example.common.WorkRequest;
import com.example.common.WorkResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaGateway {
    private static final Logger log = LoggerFactory.getLogger(KafkaGateway.class);
    private final String bootstrapServers;
    private final String replyTopic;
    private final RequestTracker requestTracker;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper = new ObjectMapper();
    private final ExecutorService consumerExecutor = Executors.newSingleThreadExecutor(Thread.ofVirtual().factory());

    public KafkaGateway(String bootstrapServers, RequestTracker requestTracker) {
        this.bootstrapServers = bootstrapServers;
        this.requestTracker = requestTracker;
        this.replyTopic = "responses-" + UUID.randomUUID().toString().substring(0, 8);
        this.producer = createProducer();
        startResponseListener();
        log.info("Kafka Gateway initialized with reply topic: {}", replyTopic);
    }

    private KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    public void sendRequest(String topic, WorkRequest request, String correlationId) {
        try {
            String json = mapper.writeValueAsString(request);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, correlationId, json);
            
            // Add custom headers for correlation
            record.headers().add(new RecordHeader("correlationId", correlationId.getBytes()));
            record.headers().add(new RecordHeader("replyTopic", replyTopic.getBytes()));

            log.info("Producing request to {} with correlationId: {}", topic, correlationId);
            long start = System.currentTimeMillis();
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to produce message", exception);
                    requestTracker.fail(correlationId, exception);
                } else {
                    log.info("Message sent to partition {} at offset {} in {}ms", 
                        metadata.partition(), metadata.offset(), System.currentTimeMillis() - start);
                }
            });
        } catch (Exception e) {
            log.error("Error serializing request", e);
            requestTracker.fail(correlationId, e);
        }
    }

    private void startResponseListener() {
        consumerExecutor.submit(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "gateway-" + replyTopic);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(Collections.singletonList(replyTopic));
                log.info("Subscribed to reply topic: {}", replyTopic);

                while (!Thread.currentThread().isInterrupted()) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> record : records) {
                        processResponse(record);
                    }
                }
            } catch (Exception e) {
                log.error("Error in response listener", e);
            }
        });
    }

    private void processResponse(ConsumerRecord<String, String> record) {
        try {
            String correlationId = null;
            var header = record.headers().lastHeader("correlationId");
            if (header != null) {
                correlationId = new String(header.value());
            }

            if (correlationId == null) {
                log.warn("Received response without correlationId header");
                return;
            }

            WorkResponse response = mapper.readValue(record.value(), WorkResponse.class);
            requestTracker.complete(correlationId, response);
        } catch (Exception e) {
            log.error("Error processing response", e);
        }
    }

    public void close() {
        producer.close();
        consumerExecutor.shutdownNow();
    }
}
