package com.booking.frauddetectionsystem.event;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp) { }
