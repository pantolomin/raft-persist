package net.pantolomin.raft.persist.raft;

import io.microraft.Ordered;
import io.microraft.RaftEndpoint;
import io.microraft.RaftNode;
import io.microraft.transport.Transport;
import net.pantolomin.raft.persist.Transaction;

import java.util.concurrent.CompletionStage;

public interface PersistorTransport<E extends RaftEndpoint> extends Transport {
    E localEndpoint();

    void onRaftNodeStart(RaftNode raftNode);

    void onRaftNodeTerminate(RaftNode raftNode);

    <T> CompletionStage<Ordered<T>> send(E leaderEndpoint, Transaction transaction);
}
