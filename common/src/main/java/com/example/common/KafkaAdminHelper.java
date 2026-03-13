package com.example.common;

import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaAdminHelper {
    private static final Logger log = LoggerFactory.getLogger(KafkaAdminHelper.class);

    public static void ensureTopicsExist(String bootstrapServers, String... topics) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient adminClient = AdminClient.create(props)) {
            log.info("Checking/creating Kafka topics: {}", Arrays.toString(topics));
            
            Set<String> existingTopics = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);
            
            for (String topic : topics) {
                if (!existingTopics.contains(topic)) {
                    log.info("Topic '{}' does not exist. Creating...", topic);
                    NewTopic newTopic = new NewTopic(topic, 1, (short) 1);
                    adminClient.createTopics(Arrays.asList(newTopic)).all().get(10, TimeUnit.SECONDS);
                    log.info("Topic '{}' created successfully.", topic);
                } else {
                    log.debug("Topic '{}' already exists.", topic);
                }
            }
        } catch (Exception e) {
            log.error("Error ensuring Kafka topics exist", e);
            // In a real production app, we might want to exit here if topics are mandatory
        }
    }
}
