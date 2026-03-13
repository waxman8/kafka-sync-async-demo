package com.example.processor;

import com.example.common.WorkRequest;
import com.example.common.WorkResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProcessorApp {
    private static final Logger log = LoggerFactory.getLogger(ProcessorApp.class);
    private static final String TOPIC_A = "topic-A";
    private static final String TOPIC_B = "topic-B";
    private static final String BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094");
    private static final String PROCESSOR_ID = "processor-" + System.getenv().getOrDefault("HOSTNAME", "local");
    private static final java.util.Random random = new java.util.Random();

    private final ObjectMapper mapper = new ObjectMapper();
    private final KafkaProducer<String, String> producer;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final java.util.concurrent.Semaphore semaphore = new java.util.concurrent.Semaphore(100);

    public ProcessorApp() {
        this.producer = createProducer();
    }

    public static void main(String[] args) {
        ProcessorApp app = new ProcessorApp();
        app.start();

        // Keep main thread alive since virtual threads are daemon
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Processor shutting down...");
        }
    }

    private void start() {
        // Step 1: A -> B
        executor.submit(() -> runConsumer(TOPIC_A, this::processStep1));
        // Step 2: B -> Reply
        executor.submit(() -> runConsumer(TOPIC_B, this::processStep2));
        
        log.info("Processor {} started", PROCESSOR_ID);
    }

    private KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    private void runConsumer(String topic, java.util.function.Consumer<ConsumerRecord<String, String>> processor) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "processor-group-" + topic);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    // Block the consumer poll loop if 100 tasks are already in flight
                    semaphore.acquire();

                    executor.submit(() -> {
                        try {
                            processor.accept(record);
                        } finally {
                            // Release when the work is complete to allow the next poll() to proceed
                            semaphore.release();
                        }
                    });
                }
            }
        } catch (Exception e) {
            log.error("Error in consumer for topic " + topic, e);
        }
    }

    private void processStep1(ConsumerRecord<String, String> record) {
        try {
            WorkRequest request = mapper.readValue(record.value(), WorkRequest.class);
            log.info("Step 1: Processing request {} from topic A", request.getId());
            
            // Random sleep up to 1 second
            int sleepTime = random.nextInt(1000);
            log.debug("Simulating work: sleeping for {}ms", sleepTime);
            Thread.sleep(sleepTime);
            
            ProducerRecord<String, String> nextRecord = new ProducerRecord<>(TOPIC_B, record.key(), record.value());
            // Forward headers
            for (Header header : record.headers()) {
                nextRecord.headers().add(header);
            }
            
            producer.send(nextRecord);
        } catch (Exception e) {
            log.error("Error in Step 1", e);
        }
    }

    private void processStep2(ConsumerRecord<String, String> record) {
        try {
            WorkRequest request = mapper.readValue(record.value(), WorkRequest.class);
            log.info("Step 2: Processing request {} from topic B", request.getId());
            
            // Extract reply topic
            String replyTopic = null;
            Header replyTopicHeader = record.headers().lastHeader("replyTopic");
            if (replyTopicHeader != null) {
                replyTopic = new String(replyTopicHeader.value());
            }

            if (replyTopic == null) {
                log.error("No replyTopic header found for request {}", request.getId());
                return;
            }

            // Dummy processing
            Thread.sleep(500);
            
            WorkResponse response = WorkResponse.builder()
                .id(request.getId())
                .result("Processed: " + request.getPayload().toUpperCase())
                .processedBy(PROCESSOR_ID)
                .durationMs(System.currentTimeMillis() - request.getTimestamp())
                .build();

            String json = mapper.writeValueAsString(response);
            ProducerRecord<String, String> finalRecord = new ProducerRecord<>(replyTopic, record.key(), json);
            // Forward correlationId header
            for (Header header : record.headers()) {
                if (header.key().equals("correlationId")) {
                    finalRecord.headers().add(header);
                }
            }

            final String finalReplyTopic = replyTopic;
            log.info("Step 2: Sending response to {} with correlationId: {}", finalReplyTopic, request.getId());
            long start = System.currentTimeMillis();
            producer.send(finalRecord, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send response", exception);
                } else {
                    log.info("Response sent to {} in {}ms", finalReplyTopic, System.currentTimeMillis() - start);
                }
            });
        } catch (Exception e) {
            log.error("Error in Step 2", e);
        }
    }
}
