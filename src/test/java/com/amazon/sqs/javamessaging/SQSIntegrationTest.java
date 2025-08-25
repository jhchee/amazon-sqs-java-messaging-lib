package com.amazon.sqs.javamessaging;

import jakarta.jms.*;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;


import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
public class SQSIntegrationTest {
    @Container
    public static LocalStackContainer localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.4.0"))
            .withServices(LocalStackContainer.Service.SQS);

    private static SqsClient sqsClient;
    private static String queueName = "test-queue";
    private static String queueUrl;
    private static final Logger LOG = LoggerFactory.getLogger(SQSIntegrationTest.class);

    @BeforeAll
    static void setup() {
        LOG.info("Starting SQSIntegrationTest setup");
        sqsClient = SqsClient.builder()
                .endpointOverride(localstack.getEndpointOverride(LocalStackContainer.Service.SQS))
                .region(Region.of(localstack.getRegion()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey())
                ))
                .build();
        sqsClient.createQueue(CreateQueueRequest.builder().queueName(queueName).build());
        queueUrl = sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build()).queueUrl();
    }

    @Test
    void testAsyncReceiveMessage() throws Exception {
        SQSConnectionFactory connectionFactory = new SQSConnectionFactory(
                new ProviderConfiguration(),
                sqsClient
        );
        try (SQSConnection connection = (SQSConnection) connectionFactory.createConnection();
             Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue(queueName);
            MessageProducer producer = session.createProducer(queue);
            String text = "Hello, Async SQS!";
            TextMessage message = session.createTextMessage(text);

            java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(1);
            final String[] receivedText = new String[1];

            MessageConsumer consumer = session.createConsumer(queue);
            consumer.setMessageListener(msg -> {
                try {
                    if (msg instanceof TextMessage) {
                        receivedText[0] = ((TextMessage) msg).getText();
                    }
                } catch (JMSException e) {
                    // ignore for test
                } finally {
                    latch.countDown();
                }
            });
            connection.start();
            producer.send(message);

            boolean received = latch.await(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(received).isTrue();
            assertThat(receivedText[0]).isEqualTo(text);
        }
    }

    @Test
    void testPrefetchedMessagesNotProcessedAfterShutdown() throws Exception {
        int batchSize = 50;
        String baseText = "BatchMessage-";
        ProviderConfiguration providerConfig = new ProviderConfiguration().withNumberOfMessagesToPrefetch(1);
        SQSConnectionFactory connectionFactory = new SQSConnectionFactory(
                providerConfig,
                sqsClient
        );
        try (SQSConnection connection = connectionFactory.createConnection();
             Session session = connection.createSession(false, Session.CLIENT_ACKNOWLEDGE)) {
            Queue queue = session.createQueue(queueName);
            MessageProducer producer = session.createProducer(queue);
            for (int i = 0; i < batchSize; i++) {
                producer.send(session.createTextMessage(baseText + i));
            }

            java.util.List<String> received = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
            java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(1);

            var executor = java.util.concurrent.Executors.newFixedThreadPool(10);
//            executor.submit(() -> {
                MessageConsumer consumer = null;
                try {
                    consumer = session.createConsumer(queue);
                    consumer.setMessageListener(msg -> {
                        try {
                            if (msg instanceof TextMessage) {
                                received.add(((TextMessage) msg).getText());
                                Thread.sleep(10_000L);
                                LOG.info("Message received: {}", received);
                            }
                        } catch (JMSException | InterruptedException e) {
                            // ignore for test
                        } finally {
                            latch.countDown();
                        }
                    });
                    connection.start();
                } catch (JMSException e) {
                    throw new RuntimeException(e);
                }
//            });


            // Wait for the first message
            boolean gotFirst = latch.await(100, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(gotFirst).isTrue();
            // Shutdown consumer immediately after first message
//            session.close();
//            consumer.close();

            // Wait a bit to ensure no more messages are processed
            Thread.sleep(2000);
            connection.close();
            Thread.sleep(2000);

            // Only one message should be processed (since prefetch=1)
            assertThat(received.size()).isEqualTo(1);
            assertThat(received.get(0)).startsWith(baseText);
        }
    }
}
