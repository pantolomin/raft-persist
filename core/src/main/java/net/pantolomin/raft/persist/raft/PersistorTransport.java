package net.pantolomin.raft.persist.raft;

import io.microraft.RaftEndpoint;
import io.microraft.RaftNode;
import io.microraft.transport.Transport;

public interface PersistorTransport<E extends RaftEndpoint> extends Transport {
    E localEndpoint();

    void nodeStarted(RaftNode raftNode);

    void nodeStopped(RaftNode raftNode);
}
