package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";


    /**
     * SAGA STEP - 1: Initiated transfer
     * Deduct from sender via feign
     * Saves transaction as PROCESSING
     * Publish event to Kafka for fraud check
     * @param request request
     * */
    public TransactionResponse transfer(TransferRequest request) {
        log.info("SAGA START - Transfer: {} -> {} amount: {}",
                request.getSenderAccountNumber(), request.getReceiverAccountNumber(), request.getAmount());

        accountServiceClient.deductBalance(request.getSenderAccountNumber(), request.getAmount());

        Transaction transaction = new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction savedTransaction = transactionRepository.save(transaction);
        log.info("Transaction saved as PROCESSING: {}", savedTransaction.getId());

        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), event);
        log.info("SAGA STEP 2 - TransactionInitiated published: {}", savedTransaction.getId());

        return mapToResponse(savedTransaction);
    }

    public  TransactionResponse getTransaction(String transactionId) {
        return mapToResponse(
                transactionRepository
                        .findById(transactionId)
                .orElseThrow(
                        () -> new RuntimeException("Transaction not found with id: " + transactionId)
                )
        );
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    private TransactionResponse mapToResponse(Transaction savedTransaction) {
        TransactionResponse transactionResponse = new TransactionResponse();
        transactionResponse.setId(savedTransaction.getId());
        transactionResponse.setSenderAccountNumber(savedTransaction.getSenderAccountNumber());
        transactionResponse.setReceiverAccountNumber(savedTransaction.getReceiverAccountNumber());
        transactionResponse.setAmount(savedTransaction.getAmount());
        transactionResponse.setStatus(savedTransaction.getStatus());
        transactionResponse.setType(savedTransaction.getType());
        transactionResponse.setDescription(savedTransaction.getDescription());
        transactionResponse.setReferenceNumber(savedTransaction.getReferenceNumber());
        transactionResponse.setCreatedAt(savedTransaction.getCreatedAt());
        transactionResponse.setCompletedAt(savedTransaction.getCompletedAt());

        return transactionResponse;


    }

    public TransactionResponse verifyOTP(String transactionID, String otp) {
        log.info("OTP verification for the transaction: {}", transactionID);

        Transaction transaction = transactionRepository.findById(transactionID).orElseThrow(
                () -> new RuntimeException("Transaction not found with id: " + transactionID)
        );
        String otpKey = "verification:otp"+transactionID;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null) {
            // OTP EXPIRED
            log.warn("OTP verification for the transaction: {}", transactionID);
            compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refund");
            return mapToResponse(transaction);
        }

        if (!storedOtp.equals(otp)) {
            log.warn("Wrong OTP blocking account and refunding: {}", transactionID);
            redisTemplate.delete(otpKey);
            blockingAccountAndCompensate(transaction,
                    "Wrong OTP entered - transaction cancelled, "+
                    "account blocked for security");
            return mapToResponse(transaction);
        }
        // OTP correct - complete transaction
        log.info("OTP verified - completing transaction: {}", transactionID);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToResponse(transaction);
    }

    private void completeTransaction(Transaction transaction) {
        // CREDIT RECEIVER
        accountServiceClient.creditBalance(transaction.getReceiverAccountNumber(), transaction.getAmount());

        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(),  completedEvent);

        log.info("SAGA COMPLETED - Transaction: {} completed", transaction.getId());
    }

    private void blockingAccountAndCompensate(Transaction transaction, String reason) {

        // PUBLISH fraud event
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);

        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        log.warn("Fraud detected published - account: {} will be blocked, Kindly contact the bank", transaction.getSenderAccountNumber());

        // SAGA COMPENSATION - refund sender
        compensateTransaction(transaction, reason);

    }

    private void compensateTransaction(Transaction transaction, String reason) {
        log.warn("SAGA COMPENSATE transaction REFUNDING: {} amount: {}", transaction.getSenderAccountNumber(), transaction.getAmount());

        // CREDIT MONEY BACK TO SENDER SYNCHRONOUSLY
        accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason +
                " -  SAGA Compensation executed, amount refunded at "+ LocalDateTime.now());
        transactionRepository.save(transaction);

        // PUBLISH refund event - Notification service will alert user
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);

        log.info("SAGA COMPENSATION COMPLETE - {} refunded: {}", transaction.getAmount(), transaction.getSenderAccountNumber());
    }

    public void processCleanResult(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId).orElseThrow(
                () -> new RuntimeException("Transaction not found with id: " + transactionId));

        if (!transaction.getStatus().equals(TransactionStatus.PROCESSING)) {
            log.warn("TRANSACTION NOT PROCESSING - Transaction: {} status: {} - skipping", transactionId, transaction.getStatus());
        }
        completeTransaction(transaction);
    }
}
