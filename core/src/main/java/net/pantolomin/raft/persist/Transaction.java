package net.pantolomin.raft.persist;

import java.util.List;

public record Transaction(String transactionId, String serializationKey, List<Object> operations) {
    // nothing else needed
}
