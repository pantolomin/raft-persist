package net.pantolomin.raft.persist;

import io.microraft.RaftNodeStatus;
import io.microraft.RaftRole;
import lombok.extern.slf4j.Slf4j;
import net.pantolomin.raft.persist.raft.LocalEndpoint;
import net.pantolomin.raft.persist.raft.LocalTransport;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

@Slf4j
public class PersistorNodeTest {
    public static final Duration TIMEOUT = Duration.ofSeconds(5L);
    private Map<LocalEndpoint, PersistorNode<LocalEndpoint, LocalTransport>> nodes;

    @BeforeEach
    public void setUp() {
        List<LocalEndpoint> localEndpoints = List.of(
                new LocalEndpoint("node1"),
                new LocalEndpoint("node2"),
                new LocalEndpoint("node3")
        );
        this.nodes = localEndpoints.stream().collect(Collectors.toMap(
                Function.identity(),
                endpoint -> PersistorNode.builder("group1", new LocalTransport(endpoint))
                        .withGroupMembers(localEndpoints)
                        .build()
        ));
        this.nodes.forEach((endpoint, node) -> node.start());
        await().atMost(TIMEOUT).until(() -> this.nodes.values().stream()
                .allMatch(n -> n.getStatus() == RaftNodeStatus.ACTIVE));
        PersistorNode<LocalEndpoint, LocalTransport> leader = await().atMost(TIMEOUT).until(
                () -> this.nodes.values().stream()
                        .filter(n -> n.getRole().filter(role -> role == RaftRole.LEADER).isPresent())
                        .findAny().orElse(null),
                Matchers.notNullValue()
        );
        log.info("Leader is: {}", leader.getLocalEndpoint());
    }

    @AfterEach
    public void tearDown() {
        List<CompletionStage<Void>> stopFutures = this.nodes.values().stream().map(PersistorNode::stop).toList();
        AtomicBoolean errorOccurred = new AtomicBoolean();
        stopFutures.forEach(future -> {
            try {
                future.toCompletableFuture().join();
            } catch (Exception e) {
                log.error("Error while stopping persistor node", e);
                errorOccurred.set(true);
            }
        });
        this.nodes = null;
        if (errorOccurred.get()) {
            throw new RuntimeException("Error occurred while stopping persistors");
        }
    }

    // ************************************************************************
    // ************************************************************************
    // TESTS
    // ************************************************************************
    // ************************************************************************

    @Test
    public void testStartAndStop() {
        AtomicLong transactionId = new AtomicLong();
        List<CompletionStage<Boolean>> persistOperations = this.nodes.values().stream()
                .map(node -> node.persist(Long.toString(transactionId.incrementAndGet()), null, List.of()))
                .toList();
        persistOperations.forEach(future -> {
            try {
                Boolean result = future.toCompletableFuture().join();
                log.info("Persist operation result: {}", result);
            } catch (Exception e) {
                log.error("Error while persisting", e);
            }
        });
    }
}
