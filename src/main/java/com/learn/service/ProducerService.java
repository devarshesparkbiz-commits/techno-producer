package com.learn.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class ProducerService {

    Logger log = LoggerFactory.getLogger(ProducerService.class);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // Generate Random Transaction
    public String generateRandomTransactions() {
        String[] vendors = {"Amazon", "Paypal", "Visa", "Mastercard"};
        String vendor = vendors[ThreadLocalRandom.current().nextInt(vendors.length)];
        double amount = ThreadLocalRandom.current().nextDouble(0.10, 1000.0);
        return "Vendor: "+vendor+" Amount $"+amount;

    }

//    @Scheduled(fixedRate = 2000)
    public void sendPaymentTransactionAsyncronously() {
        String transaction = generateRandomTransactions();
        log.info("Sending Payment Transactions {}", transaction);
        kafkaTemplate.send("payment-topic", generateTransactionKey(), transaction)
                .whenComplete((((sendResult, throwable) ->
                {
                    if(throwable!=null) {
                        onFailure(throwable);
                    }
                    else {
                        onSuccess(sendResult)
;                    }
                })));
    }

    private void onSuccess(SendResult<String, String> sendResult) {
        log.info("Received new metadata. \n"+
                        "Topic: {}, Partition: {}, Offset: {}, Timestamp: {}",
                            sendResult.getRecordMetadata().topic(),
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset(),
                            sendResult.getRecordMetadata().timestamp());
    }

    private void onFailure(Throwable throwable) {
        log.info("Error occurred while producing the message {}",throwable);
    }

    private String generateTransactionKey() {
        return UUID.randomUUID().toString();
    }

    @Scheduled(fixedRate = 2000)
    public SendResult sendPaymentTransactionSyncronously() throws ExecutionException, InterruptedException {
        String transaction = generateRandomTransactions();
        log.info("Sending Payment Transactions {}", transaction);
        SendResult<String, String> sendResult = kafkaTemplate.send("payment-topic", generateTransactionKey(), transaction).get();
        return sendResult;
    }

}
