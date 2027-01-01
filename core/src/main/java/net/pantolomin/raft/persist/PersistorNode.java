package net.pantolomin.raft.persist;

import io.microraft.RaftEndpoint;
import io.microraft.RaftNode;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.pantolomin.raft.persist.raft.PersistorTransport;
import net.pantolomin.raft.persist.raft.StateMachineImpl;

import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.util.Objects.isNull;
import static java.util.Objects.requireNonNull;

@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class PersistorNode<E extends RaftEndpoint, T extends PersistorTransport<E>> {
    private static final int STOPPED = 0;
    private static final int STARTING = 1;
    private static final int STARTED = 2;
    private static final int STOPPING = 3;

    private final AtomicInteger state = new AtomicInteger(STOPPED);
    private final Config<E, T> config;
    private RaftNode raftNode;

    public static <E extends RaftEndpoint, T extends PersistorTransport<E>> NodeBuilder<E, T> builder(String groupId, T transport) {
        requireNonNull(groupId, "groupId must not be null");
        requireNonNull(transport, "transport must not be null");
        return new NodeBuilder<>(groupId, transport);
    }

    public void start() {
        if (this.state.compareAndSet(STOPPED, STARTING)) {
            T transport = this.config.transport();
            Collection<RaftEndpoint> votingMembers = this.config.groupMembers();
            Collection<RaftEndpoint> allMembers = this.config.listeningMembers().isEmpty()
                    ? votingMembers
                    : Stream.concat(votingMembers.stream(), this.config.listeningMembers().stream()).toList();
            this.raftNode = RaftNode.newBuilder()
                    //.setConfig(config)
                    //.setClock(clock)
                    //.setExecutor(executor)
                    .setGroupId(this.config.groupId())
                    .setInitialGroupMembers(allMembers, votingMembers)
                    .setLocalEndpoint(transport.localEndpoint())
                    //.setModelFactory(modelFactory)
                    //.setRaftNodeReportListener(raftNodeReportListener)
                    //.setRandom(random)
                    //.setRestoredState(restoredState)
                    .setStateMachine(new StateMachineImpl())
                    //.setStore(raftStore)
                    .setTransport(transport)
                    .build();
            this.raftNode.start();
            transport.nodeStarted(this.raftNode);
            this.state.set(STARTED);
        } else {
            throw new IllegalStateException("Persistor is not stopped - can't start it");
        }
    }

    public CompletionStage<Void> stop() {
        if (this.state.compareAndSet(STARTED, STOPPING)) {
            this.config.transport().nodeStopped(this.raftNode);
            return this.raftNode.terminate().handle((result, throwable) -> {
                if (throwable != null) {
                    log.error("Error while stopping persistor", throwable);
                } else {
                    log.info("Persistor stopped, commit index: {}", result.getCommitIndex());
                }
                this.raftNode = null;
                this.state.set(STOPPED);
                return null;
            });
        } else {
            throw new IllegalStateException("Persistor is not started - can't stop it");
        }
    }

    @Builder
    private record Config<E extends RaftEndpoint, T extends PersistorTransport<E>>(
            String groupId,
            T transport,
            Collection<RaftEndpoint> groupMembers,
            Collection<RaftEndpoint> listeningMembers
    ) {
    }

    public static class NodeBuilder<E extends RaftEndpoint, T extends PersistorTransport<E>> {
        private final Config.ConfigBuilder<E, T> builder;

        private NodeBuilder(String groupId, T transport) {
            this.builder = ((Config.ConfigBuilder<E, T>) Config.builder())
                    .groupId(groupId)
                    .transport(transport)
                    .listeningMembers(Collections.emptyList());
        }

        public NodeBuilder<E, T> withGroupMembers(Collection<E> groupMembers) {
            requireNonNull(groupMembers, "groupMembers must not be null");
            if (groupMembers.isEmpty()) {
                throw new IllegalArgumentException("Should at least have one group member");
            }
            this.builder.groupMembers((Collection<RaftEndpoint>) groupMembers);
            return this;
        }

        public NodeBuilder<E, T> withListeningMembers(Collection<E> listeningMembers) {
            requireNonNull(listeningMembers, "listeningMembers must not be null");
            if (listeningMembers.isEmpty()) {
                throw new IllegalArgumentException("Listening members must not be empty");
            }
            this.builder.listeningMembers((Collection<RaftEndpoint>) listeningMembers);
            return this;
        }

        public PersistorNode<E, T> build() {
            Config<E, T> config = this.builder.build();
            if (isNull(config.transport())) {
                throw new IllegalArgumentException("Transport must be provided");
            }
            if (isNull(config.groupMembers())) {
                throw new IllegalArgumentException("Initial group members must be provided");
            }
            return new PersistorNode<>(config);
        }
    }
}
