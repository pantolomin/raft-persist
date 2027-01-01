package net.pantolomin.raft.persist.raft;

import io.microraft.RaftEndpoint;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.ToString;

@RequiredArgsConstructor
@Getter
@EqualsAndHashCode
@ToString
public class LocalEndpoint implements RaftEndpoint {
    private final String id;
}
