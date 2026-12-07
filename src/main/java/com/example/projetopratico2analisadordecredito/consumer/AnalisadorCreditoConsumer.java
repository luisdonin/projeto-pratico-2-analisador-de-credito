package com.example.projetopratico2analisadordecredito.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

@Component
@ConditionalOnProperty(name = "app.sqs.consumer.enabled", havingValue = "true", matchIfMissing = true)
public class AnalisadorCreditoConsumer implements SmartLifecycle {

    private static final Logger logger = LoggerFactory.getLogger(AnalisadorCreditoConsumer.class);
    private static final String STATUS_CRIADO = "CRIADO";
    private static final String STATUS_APROVADO = "APROVADO";

    private final SqsClient sqsClient;
    private final ObjectMapper objectMapper;
    private final String newOrdersQueue;
    private final String approvedOrdersQueue;
    private final int waitTimeSeconds;
    private final long errorBackoffMillis;
    private volatile boolean running;
    private Thread worker;

    public AnalisadorCreditoConsumer(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            @Value("${app.sqs.queue-names.new-orders:pedidos-novos}") String newOrdersQueue,
            @Value("${app.sqs.queue-names.approved-orders:pedidos-aprovados}") String approvedOrdersQueue,
            @Value("${app.sqs.wait-time-seconds:20}") int waitTimeSeconds,
            @Value("${app.sqs.error-backoff-millis:1000}") long errorBackoffMillis) {
        this.sqsClient = sqsClient;
        this.objectMapper = objectMapper;
        this.newOrdersQueue = newOrdersQueue;
        this.approvedOrdersQueue = approvedOrdersQueue;
        this.waitTimeSeconds = waitTimeSeconds;
        this.errorBackoffMillis = errorBackoffMillis;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        worker = new Thread(this::runLoop, "analisador-credito-sqs-consumer");
        worker.setDaemon(false);
        worker.start();
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
        }
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return 0;
    }

    private void runLoop() {
        while (running) {
            try {
                receiveOnce();
            } catch (RuntimeException exception) {
                logger.error("Falha no loop de recepção da fila {}", newOrdersQueue, exception);
                pauseBeforeRetry();
            }
        }
    }

    void receiveOnce() {
        String queueUrl = queueUrl(newOrdersQueue);
        var response = sqsClient.receiveMessage(ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .waitTimeSeconds(waitTimeSeconds)
                .maxNumberOfMessages(10)
                .build());

        for (Message message : response.messages()) {
            try {
                processMessage(queueUrl, message);
            } catch (Exception exception) {
                logger.error("Falha ao processar mensagem {} da fila {}", message.messageId(), newOrdersQueue, exception);
            }
        }
    }

    private void processMessage(String sourceQueueUrl, Message message) throws Exception {
        logger.debug("Pedido recebido (messageId={}): {}", message.messageId(), message.body());
        var parsedPayload = objectMapper.readTree(message.body());
        if (!(parsedPayload instanceof ObjectNode payload)) {
            throw new IllegalArgumentException("O payload do pedido deve ser um objeto JSON");
        }
        if (!STATUS_CRIADO.equals(payload.path("status").asText())) {
            throw new IllegalStateException("Status do pedido diferente de CRIADO");
        }

        payload.put("status", STATUS_APROVADO);
        String approvedPayload = objectMapper.writeValueAsString(payload);
        String approvedQueueUrl = queueUrl(approvedOrdersQueue);
        sqsClient.sendMessage(SendMessageRequest.builder()
                .queueUrl(approvedQueueUrl)
                .messageBody(approvedPayload)
                .build());

        sqsClient.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(sourceQueueUrl)
                .receiptHandle(message.receiptHandle())
                .build());

        logger.info("Pedido aprovado e encaminhado (messageId={})", message.messageId());
    }

    private String queueUrl(String queueName) {
        return sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build()).queueUrl();
    }

    private void pauseBeforeRetry() {
        try {
            Thread.sleep(errorBackoffMillis);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }
}