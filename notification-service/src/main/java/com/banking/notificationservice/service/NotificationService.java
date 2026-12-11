package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(
            @Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String otp = (String) payload.get("otp");
            String reason = (String) payload.get("reason");

            sendAlert(accountNumber,
                    "TRANSACTION_VERIFICATION_REQUIRED",
                    String.format(
                            "Suspicious activity detected on your account. " +
                           "Reason: %s "+
                            "A transaction of %s is pending verifcation. " +
                             "Your OTP is: %s. Valid for 5 minutes. "+
                              "If this wasn't you - Ignore this message.",
                            reason, amount, otp
                    )
            );
        } catch (Exception e) {
            log.error("Error sending OTP notification {}", e.getMessage());
            throw e;
        }
    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
        @Payload Map<String, Object> payload
    ) {
        try {
            String senderAccount = payload.get("senderAccountNumber").toString();
            String receiverAccount = payload.get("receiverAccountNumber").toString();
            String amount = payload.get("amount").toString();

            // DEBIT ALERT
            sendAlert(senderAccount, "DEBIT ALERT", String.format(
                    "%s debited from account %s", amount, senderAccount
            ));

            // CREDIT ALERT
            sendAlert(receiverAccount, "CREDIT ALERT", String.format(
                    "%s credited to account %s", amount, receiverAccount
            ));
        } catch (Exception e) {
            log.error("Error sending transaction notification {}", e.getMessage());
            throw new RuntimeException(e);
        }
    }

    @KafkaListener(topics = "fraud-detected")
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload
    ) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String reason = (String) payload.get("reason");

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format(
                            "Your account %s has been blocked." +
                             "Reason: %s. " +
                             "Please contact your bank immediately",
                            accountNumber, reason)
                    );
        } catch (Exception e) {
           log.error("Error sending fraud alert: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(
            @Payload Map<String, Object> payload
    ) {
        try {
            String senderAccount = payload.get("senderAccountNumber").toString();
            String amount = (String) payload.get("amount");
            String reason =  (String) payload.get("reason");

            sendAlert(senderAccount, "REFUNDED PROCESSED", String.format(
                    "Your transaction of %s was cancelled. "+
                      "Reason: %s" +
                      "%s has been refunded to account %s.",
                    amount, reason, amount, senderAccount
            ));

        } catch (Exception e) {
            log.error("Error sending refund notification {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(
            @Payload Map<String, Object> payload
    ) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = (String) payload.get("amount");
            String razorpayPaymentId =  (String) payload.get("razorpayPaymentId");

            sendAlert(accountNumber, "PAYMENT SUCCESSFUL", String.format(
                    "Payment of %s completed. Razorpay Id: %s",
                    amount, razorpayPaymentId
            ));

        } catch (Exception e) {
            log.error("Error sending payment notification {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String, Object> payload
    ) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = (String) payload.get("amount");
            String razorpayPaymentId =  (String) payload.get("razorpayPaymentId");

            sendAlert(accountNumber, "PAYMENT FAILED", String.format(
                    "Your Payment of %s could not be processed. Please try again or contact support.",
                    amount
            ));

        } catch (Exception e) {
            log.error("Error sending payment failure notification {}", e.getMessage());
        }
    }




    private void sendAlert(String accountNumber, String subject, String message) {
        log.info("---------------------------------");
        log.info("Account {}", accountNumber);
        log.info("Subject {}", subject);
        log.info("Message {}", message);
        log.info("---------------------------------");
    }
}














