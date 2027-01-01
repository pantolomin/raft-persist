package net.pantolomin.raft.persist.raft;

import io.microraft.Ordered;
import io.microraft.RaftEndpoint;
import io.microraft.RaftNode;
import io.microraft.model.message.RaftMessage;
import net.pantolomin.raft.persist.Transaction;
import org.jspecify.annotations.NonNull;

import java.util.Map;
import java.util.concurrent.*;

public record LocalTransport(LocalEndpoint localEndpoint) implements PersistorTransport<LocalEndpoint> {
    private static final Map<RaftEndpoint, RaftNode> NODES = new ConcurrentHashMap<>();

    private static final ExecutorService executorService = Executors.newFixedThreadPool(4);

    @Override
    public void onRaftNodeStart(RaftNode raftNode) {
        NODES.put(this.localEndpoint, raftNode);
    }

    @Override
    public void onRaftNodeTerminate(RaftNode raftNode) {
        NODES.remove(this.localEndpoint);
    }

    @Override
    public void send(@NonNull RaftEndpoint target, @NonNull RaftMessage message) {
        if (this.localEndpoint.equals(target)) {
            throw new IllegalArgumentException(this.localEndpoint.getId() + " cannot send " + message + " to itself!");
        }

        RaftNode node = NODES.get(target);
        if (node != null) {
            executorService.submit(() -> node.handle(message));
        }
    }

    @Override
    public boolean isReachable(@NonNull RaftEndpoint endpoint) {
        return NODES.containsKey(endpoint);
    }

    @Override
    public <T> CompletionStage<Ordered<T>> send(LocalEndpoint leaderEndpoint, Transaction transaction) {
        RaftNode node = NODES.get(leaderEndpoint);
        if (node != null) {
            return CompletableFuture.supplyAsync(() -> node.replicate(transaction), executorService)
                    .thenCompose(f -> (CompletionStage) f);
        }
        return CompletableFuture.failedStage(new IllegalStateException("Leader node " + leaderEndpoint + " is not reachable"));
    }
}
