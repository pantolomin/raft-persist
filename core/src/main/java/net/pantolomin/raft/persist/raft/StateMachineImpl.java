package net.pantolomin.raft.persist.raft;

import io.microraft.statemachine.StateMachine;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.function.Consumer;

public class StateMachineImpl implements StateMachine {
    @Override
    public Object runOperation(long commitIndex, Object operation) {
        if (operation instanceof NewTermOperation) {
            return null;
        }
        throw new IllegalArgumentException("Invalid operation: " + operation + " at commit index: " + commitIndex);
    }

    @Override
    public void takeSnapshot(long commitIndex, Consumer<Object> snapshotChunkConsumer) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void installSnapshot(long commitIndex, List<Object> snapshotChunks) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Object getNewTermOperation() {
        return new NewTermOperation();
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class NewTermOperation {
        // nothing else needed, just a marker to indicate that a new term has started
    }
}
