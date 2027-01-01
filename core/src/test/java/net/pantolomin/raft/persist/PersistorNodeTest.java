package net.pantolomin.raft.persist;

import lombok.extern.slf4j.Slf4j;
import net.pantolomin.raft.persist.raft.LocalEndpoint;
import net.pantolomin.raft.persist.raft.LocalTransport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
public class PersistorNodeTest {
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

    @Test
    public void testStartAndStop() throws InterruptedException {
        Thread.sleep(6000L); // Wait for some time to let the nodes run
    }
}
