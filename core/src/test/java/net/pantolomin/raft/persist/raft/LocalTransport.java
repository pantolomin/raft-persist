package net.pantolomin.raft.persist.raft;

import io.microraft.RaftEndpoint;
import io.microraft.RaftNode;
import io.microraft.model.message.RaftMessage;
import org.jspecify.annotations.NonNull;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public record LocalTransport(LocalEndpoint localEndpoint) implements PersistorTransport<LocalEndpoint> {
    private static final Map<RaftEndpoint, RaftNode> NODES = new ConcurrentHashMap<>();

    @Override
    public void nodeStarted(RaftNode raftNode) {
        NODES.put(this.localEndpoint, raftNode);
    }

    @Override
    public void nodeStopped(RaftNode raftNode) {
        NODES.remove(this.localEndpoint);
    }

    @Override
    public void send(@NonNull RaftEndpoint target, @NonNull RaftMessage message) {
        if (this.localEndpoint.equals(target)) {
            throw new IllegalArgumentException(this.localEndpoint.getId() + " cannot send " + message + " to itself!");
        }

        RaftNode node = NODES.get(target);
        if (node != null) {
            node.handle(message);
        }
    }

    @Override
    public boolean isReachable(@NonNull RaftEndpoint endpoint) {
        return NODES.containsKey(endpoint);
    }
}
