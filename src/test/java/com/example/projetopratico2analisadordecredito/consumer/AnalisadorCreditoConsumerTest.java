package com.example.projetopratico2analisadordecredito.consumer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

class AnalisadorCreditoConsumerTest {

    private static final String SOURCE_QUEUE_URL = "http://localhost:4566/000000000000/pedidos-novos";
    private static final String APPROVED_QUEUE_URL = "http://localhost:4566/000000000000/pedidos-aprovados";

    @Mock
    private SqsClient sqsClient;

    private AnalisadorCreditoConsumer consumer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        consumer = new AnalisadorCreditoConsumer(sqsClient, new ObjectMapper(), "pedidos-novos",
                "pedidos-aprovados", 20, 1);
        when(sqsClient.getQueueUrl(any(GetQueueUrlRequest.class))).thenAnswer(invocation -> {
            GetQueueUrlRequest request = invocation.getArgument(0);
            return GetQueueUrlResponse.builder()
                    .queueUrl("pedidos-novos".equals(request.queueName()) ? SOURCE_QUEUE_URL : APPROVED_QUEUE_URL)
                    .build();
        });
    }

    @Test
    void sendsApprovedOrderBeforeDeletingOriginalMessage() {
        receive(orderMessage("{\"id\":42,\"status\":\"CRIADO\",\"total\":12.5}"));
        when(sqsClient.sendMessage(any(SendMessageRequest.class))).thenReturn(SendMessageResponse.builder().build());

        consumer.receiveOnce();

        ArgumentCaptor<SendMessageRequest> sendRequest = ArgumentCaptor.forClass(SendMessageRequest.class);
        ArgumentCaptor<DeleteMessageRequest> deleteRequest = ArgumentCaptor.forClass(DeleteMessageRequest.class);
        InOrder inOrder = inOrder(sqsClient);
        inOrder.verify(sqsClient).sendMessage(sendRequest.capture());
        inOrder.verify(sqsClient).deleteMessage(deleteRequest.capture());

        org.junit.jupiter.api.Assertions.assertEquals(APPROVED_QUEUE_URL, sendRequest.getValue().queueUrl());
        org.junit.jupiter.api.Assertions.assertTrue(sendRequest.getValue().messageBody().contains("\"status\":\"APROVADO\""));
        org.junit.jupiter.api.Assertions.assertTrue(sendRequest.getValue().messageBody().contains("\"total\":12.5"));
        org.junit.jupiter.api.Assertions.assertEquals(SOURCE_QUEUE_URL, deleteRequest.getValue().queueUrl());
        org.junit.jupiter.api.Assertions.assertEquals("receipt-1", deleteRequest.getValue().receiptHandle());
    }

    @Test
    void doesNotDeleteOriginalMessageWhenSendFails() {
        receive(orderMessage("{\"id\":42,\"status\":\"CRIADO\"}"));
        when(sqsClient.sendMessage(any(SendMessageRequest.class))).thenThrow(new RuntimeException("send failed"));

        consumer.receiveOnce();

        verify(sqsClient).sendMessage(any(SendMessageRequest.class));
        verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));
    }

    @Test
    void doesNotSendOrDeleteWhenOrderIsNotCreated() {
        receive(orderMessage("{\"id\":42,\"status\":\"APROVADO\"}"));

        consumer.receiveOnce();

        verify(sqsClient, never()).sendMessage(any(SendMessageRequest.class));
        verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));
    }

    @Test
    void receivesMessagesUsingTwentySecondLongPolling() {
        receive();

        consumer.receiveOnce();

        ArgumentCaptor<ReceiveMessageRequest> request = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        verify(sqsClient).receiveMessage(request.capture());
        org.junit.jupiter.api.Assertions.assertEquals(20, request.getValue().waitTimeSeconds());
    }

    private void receive(Message... messages) {
        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class))).thenReturn(
                ReceiveMessageResponse.builder().messages(List.of(messages)).build());
    }

    private Message orderMessage(String body) {
        return Message.builder().messageId("message-1").receiptHandle("receipt-1").body(body).build();
    }
}