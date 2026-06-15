package com.distro.raft_node;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/raft")
public class RaftController {

    private final RaftNode raftNode;

    public RaftController() {
        // For local testing, we pretend this is node-1 in a 3-node cluster
        this.raftNode = new RaftNode("node-1", List.of());
        
        // Start the initial Follower panic timer!
        this.raftNode.startElectionTimer();
    }

    // 1. The Client Input Endpoint
    @PostMapping("/command")
    public String submitCommand(@RequestBody Map<String, String> payload) {
        String command = payload.get("command");
        
        if (raftNode.getState() != RaftNode.State.LEADER) {
            return "❌ Failed: I am not the Leader. Please redirect to the Leader.";
        }

        raftNode.handleClientRequest(command);
        return "✅ Command '" + command + "' submitted to Leader!";
    }

    @GetMapping("/state")
    public Map<String, Object> getState() {
        // Return a JSON snapshot of the node's current brain
        return Map.of(
            "nodeId", raftNode.getNodeId(),
            "state", raftNode.getState().name(),
            "currentTerm", raftNode.getCurrentTerm(),
            "votedFor", raftNode.getVotedFor() != null ? raftNode.getVotedFor() : "null",
            "votesReceived", raftNode.votesReceived,
            "commitIndex", raftNode.commitIndex, // New!
            "lastApplied", raftNode.lastApplied, // New!
            "database", raftNode.database,       // New! The actual State Machine
            "logSize", raftNode.log.size()
        );
    }
}