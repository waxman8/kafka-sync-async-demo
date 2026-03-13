package com.example.gateway;

import com.example.common.WorkRequest;
import com.example.common.WorkResponse;
import com.example.common.KafkaAdminHelper;
import io.javalin.Javalin;
import io.javalin.http.HttpStatus;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GatewayApp {
    private static final Logger log = LoggerFactory.getLogger(GatewayApp.class);
    private static final String TOPIC_A = "topic-A";
    private static final String BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094");

    public static void main(String[] args) {
        // Ensure topics exist before starting
        KafkaAdminHelper.ensureTopicsExist(BOOTSTRAP_SERVERS, TOPIC_A, "topic-B");

        RequestTracker tracker = new RequestTracker();
        KafkaGateway kafkaGateway = new KafkaGateway(BOOTSTRAP_SERVERS, tracker);

        Javalin app = Javalin.create(config -> {
            // Configure Jetty to use Virtual Threads
            config.jetty.threadPool = new QueuedThreadPool(200, 8, 60000) {
                @Override
                public Thread newThread(Runnable runnable) {
                    return Thread.ofVirtual().unstarted(runnable);
                }
            };
            
            config.router.mount(router -> {
                router.before(ctx -> {
                    log.debug("Handling request on thread: {} (Virtual: {})", 
                        Thread.currentThread().getName(), 
                        Thread.currentThread().isVirtual());
                });
            });
        }).start(8080);

        app.post("/process", ctx -> {
            String payload = ctx.body();
            String correlationId = UUID.randomUUID().toString();
            
            WorkRequest request = WorkRequest.builder()
                .id(correlationId)
                .payload(payload)
                .timestamp(System.currentTimeMillis())
                .build();

            // 1. Track the request
            var future = tracker.track(correlationId);

            // 2. Send to Kafka
            kafkaGateway.sendRequest(TOPIC_A, request, correlationId);

            // 3. Block the virtual thread and wait for the response
            try {
                log.info("Blocking virtual thread for correlationId: {}", correlationId);
                WorkResponse response = future.get(10, TimeUnit.SECONDS);
                ctx.json(response);
            } catch (TimeoutException e) {
                tracker.fail(correlationId, e);
                ctx.status(HttpStatus.GATEWAY_TIMEOUT).result("Processing timed out");
            } catch (Exception e) {
                log.error("Error waiting for response", e);
                ctx.status(HttpStatus.INTERNAL_SERVER_ERROR).result(e.getMessage());
            }
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down...");
            kafkaGateway.close();
            app.stop();
        }));
    }
}
