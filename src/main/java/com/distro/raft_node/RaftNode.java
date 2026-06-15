package com.distro.raft_node;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class RaftNode {

    public enum State { FOLLOWER, CANDIDATE, LEADER }

    private State state;
    private int currentTerm;
    private String votedFor;
    private String nodeId;
    private List<String> peers;
    public int votesReceived = 0;

    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> electionTimeoutFuture;
    private ScheduledFuture<?> heartbeatTask;

    // ==========================================
    // 1. THE DATA (The Replicated State Machine)
    // ==========================================
    public static class LogEntry {
        public int term;
        public String command; // e.g., "Set X = 5"
        
        public LogEntry(int term, String command) {
            this.term = term;
            this.command = command;
        }
    }

    public List<LogEntry> log = new ArrayList<>(); // The uncommitted/committed notebook
    
    // 2. SAFETY INDEXES
    public int commitIndex = -1; // Highest log entry known to be safely stored on a majority
    public int lastApplied = -1; // Highest log entry actually executed in our database

    // 3. LEADER'S TRACKING STATE (Reinitialized every time a node becomes Leader)
    // nextIndex tracks what log entry to send to each Follower next
    private Map<String, Integer> nextIndex = new HashMap<>();
    // matchIndex tracks the highest log entry known to be successfully replicated to each Follower
    private Map<String, Integer> matchIndex = new HashMap<>();

    public RaftNode(String nodeId, List<String> peers) {
        this.nodeId = nodeId;
        this.peers = peers;
        this.state = State.FOLLOWER;
        this.currentTerm = 0;
        this.votedFor = null;
        // A single background thread to handle our timers
        this.scheduler = Executors.newScheduledThreadPool(1);
    }

    // Getters for Spring Boot JSON serialization
    public String getNodeId() { return nodeId; }
    public State getState() { return state; }
    public int getCurrentTerm() { return currentTerm; }
    public String getVotedFor() { return votedFor; }

    // ==========================================
    // CORE RAFT ALGORITHM
    // ==========================================

    public void startElectionTimer() {
        int randomTimeout = ThreadLocalRandom.current().nextInt(150, 301);
        this.electionTimeoutFuture = scheduler.schedule(() -> {
            System.out.println("🚨 Election timeout reached (" + randomTimeout + "ms)! Leader might be dead.");
            startElection();
        }, randomTimeout, TimeUnit.MILLISECONDS);
    }

    public void resetElectionTimer() {
        if (this.electionTimeoutFuture != null && !this.electionTimeoutFuture.isDone()) {
            this.electionTimeoutFuture.cancel(false);
        }
        startElectionTimer();
    }

    public void startElection() {
        this.state = State.CANDIDATE;
        this.currentTerm++;
        this.votedFor = this.nodeId;
        this.votesReceived = 1; // Vote for self

        System.out.println("🚨 Node " + this.nodeId + " is starting an election for Term " + this.currentTerm);
        resetElectionTimer();

        for (String peer : peers) {
            System.out.println("Sending RequestVote to peer: " + peer);
            // In a real app: HTTP call to peer.handleVoteRequest()
        }
        
        // FOR LOCAL TESTING: Simulate winning instantly if we are alone
        if (peers.isEmpty()) handleVoteResponse(true);
    }

    public synchronized boolean handleVoteRequest(int candidateTerm, String candidateId) {
        if (candidateTerm < this.currentTerm) return false;

        if (candidateTerm > this.currentTerm) {
            this.currentTerm = candidateTerm;
            this.state = State.FOLLOWER;
            this.votedFor = null; 
        }

        if (this.votedFor == null || this.votedFor.equals(candidateId)) {
            this.votedFor = candidateId;
            resetElectionTimer(); 
            System.out.println("✅ Granted vote to " + candidateId + " for Term " + this.currentTerm);
            return true;
        }
        return false;
    }

    public synchronized void handleVoteResponse(boolean voteGranted) {
        if (this.state != State.CANDIDATE) return;

        if (voteGranted) {
            this.votesReceived++;
            int majority = ((peers.size() + 1) / 2) + 1;

            if (this.votesReceived >= majority) {
                System.out.println("👑 Node " + this.nodeId + " WON the election for Term " + this.currentTerm + "!");
                this.state = State.LEADER;
                
                if (this.electionTimeoutFuture != null) {
                    this.electionTimeoutFuture.cancel(false);
                }
                sendHeartbeats();
            }
        }
    }

    public void handleHeartbeat(int leaderTerm, String leaderId) {
        if (leaderTerm < this.currentTerm) return;

        if (leaderTerm > this.currentTerm) {
            this.currentTerm = leaderTerm;
            this.votedFor = null; 
        }

        this.state = State.FOLLOWER;
        System.out.println("💓 Heartbeat accepted from Leader " + leaderId + ". Resetting timer.");
        resetElectionTimer(); 
    }

    public void sendHeartbeats() {
        if (this.state != State.LEADER) return;

        System.out.println("👑 Dominance established. Sending periodic heartbeats...");
        this.heartbeatTask = scheduler.scheduleAtFixedRate(() -> {
            if (this.state != State.LEADER) {
                this.heartbeatTask.cancel(false);
                return;
            }
            for (String peer : peers) {
                System.out.println("Sending heartbeat to " + peer);
                // In a real app: HTTP call to peer.handleHeartbeat()
            }
        }, 0, 50, TimeUnit.MILLISECONDS);
    }

    // log Entries methods below would go here (appendEntries, commit logic, etc.)
    // ==========================================
    // TODO: NEW METHOD STUBS FOR REPLICATION
    // ==========================================

    // Called by a client (e.g., via REST API) to save new data
    public void handleClientRequest(String command) {
        // TODO: Only leader accepts requests, adds to log, and triggers AppendEntries
        // 1. Strict Authority: Only the Leader is allowed to accept writes.
        if (this.state != State.LEADER) {
            System.out.println("❌ Rejected command '" + command + "'. I am not the Leader.");
            // In a real Spring Boot app, you would throw an exception here 
            // that a ControllerAdvice turns into an HTTP redirect to the real Leader.
            return;
        }

        // 2. Draft the contract: Create a log entry and append it to our own notebook.
        LogEntry newEntry = new LogEntry(this.currentTerm, command);
        this.log.add(newEntry);
        
        // Arrays are 0-indexed, so the index of our new entry is size - 1
        int newEntryIndex = this.log.size() - 1; 
        System.out.println("📝 Leader safely wrote '" + command + "' to index " + newEntryIndex + " (UNCOMMITTED)");

        // 3. Photocopy and distribute: Force all Followers to write this down.
        for (String peer : peers) {
            sendAppendEntries(peer);
        }

        // ADD THIS: The 1-Node Cluster Edge Case
        // If we have no peers, we already have a majority (1 out of 1)!
        // We trick the Leader into processing its own successful write.
        if (peers.isEmpty()) {
            handleAppendEntriesResponse(this.nodeId, true, newEntryIndex);
        }
    }

    // Called by the Leader to send log entries to a specific Follower
    public void sendAppendEntries(String peerId) {
        // TODO: Find what entries the peer is missing using nextIndex, and send them

        // 1. Sanity Check: Only Leaders send data
        if (this.state != State.LEADER) return;

        // 2. Where did we leave off? 
        // If we just became leader, nextIndex defaults to the end of our log (log.size())
        int peerNextIndex = this.nextIndex.getOrDefault(peerId, this.log.size());

        // 3. The Consistency Check Metadata
        // We must tell the Follower about the entry immediately *before* the ones we are sending
        int prevLogIndex = peerNextIndex - 1;
        int prevLogTerm = -1; // -1 means "Start of the log"
        if (prevLogIndex >= 0 && prevLogIndex < this.log.size()) {
            prevLogTerm = this.log.get(prevLogIndex).term;
        }

        // 4. Gather the missing entries
        // If peerNextIndex is up to date, this creates an empty list. 
        // (An empty AppendEntries is exactly what a Heartbeat is!)
        List<LogEntry> entriesToSend = new ArrayList<>(this.log.subList(peerNextIndex, this.log.size()));

        System.out.println("📤 Sending AppendEntries to " + peerId + 
                           " | prevIndex: " + prevLogIndex + 
                           " | prevTerm: " + prevLogTerm + 
                           " | sending " + entriesToSend.size() + " entries.");

        // 5. Fire over the network (Simulated)
        // In a real Spring Boot app, you would make a REST template call here:
        // boolean success = restTemplate.postForObject("http://" + peerId + "/raft/appendEntries", requestObject);
        // handleAppendEntriesResponse(peerId, success, peerNextIndex + entriesToSend.size() - 1);
    }

    // Called by a Follower when it receives data from the Leader
    public synchronized boolean receiveAppendEntries(int leaderTerm, int prevLogIndex, int prevLogTerm, List<LogEntry> entries, int leaderCommit) {
        // 1. Is this a valid leader? (Standard check, just like handleHeartbeat)
        if (leaderTerm < this.currentTerm) {
            return false;
        }
        
        // Acknowledge the leader and reset the panic timer
        if (leaderTerm > this.currentTerm) {
            this.currentTerm = leaderTerm;
            this.votedFor = null;
        }
        this.state = State.FOLLOWER;
        resetElectionTimer();

        // 2. THE CONSISTENCY CHECK
        // If prevLogIndex is >= 0, we must verify our log matches the leader's past.
        if (prevLogIndex >= 0) {
            // Case A: Our log is too short. We are missing entries before this batch!
            if (this.log.size() <= prevLogIndex) {
                System.out.println("❌ Rejected AppendEntries: My log is missing entries. Back up, Leader!");
                return false; 
            }
            // Case B: We have an entry there, but the terms don't match (Split-brain ghost data!)
            if (this.log.get(prevLogIndex).term != prevLogTerm) {
                System.out.println("❌ Rejected AppendEntries: Conflicting past data. Back up, Leader!");
                return false; 
            }
        }

        // 3. If we passed the check, our log perfectly matches up to prevLogIndex.
        // Delete any conflicting entries that come after prevLogIndex and append the new ones.
        if (!entries.isEmpty()) {
            int fromIndex = prevLogIndex + 1;
            if (this.log.size() > fromIndex) {
                this.log.subList(fromIndex, this.log.size()).clear(); // Erase mistakes in permanent marker
            }
            this.log.addAll(entries);
            System.out.println("📝 Follower safely appended " + entries.size() + " entries. Total log size: " + this.log.size());
        }

        // 4. Update the Commit Index (Phase 2 of the Two-Phase Commit)
        if (leaderCommit > this.commitIndex) {
            // We can only commit up to what we actually have in our log!
            this.commitIndex = Math.min(leaderCommit, this.log.size() - 1);
            System.out.println("✅ Follower updated commitIndex to " + this.commitIndex);
            
            // Now that it is committed, actually execute it!
            applyToStateMachine();
        }

        return true; // Success! We perfectly cloned the data.
    }

    // Called by the Leader when Followers successfully reply "Got it!"
    public synchronized void handleAppendEntriesResponse(String peerId, boolean success, int lastReplicatedIndex) {
        // 1. Sanity Check: If we lost an election while waiting for the network, ignore replies.
        if (this.state != State.LEADER) {
            return;
        }

        if (!success) {
            // 2. The Follower rejected the data because of a gap or conflict.
            // Action: Decrement their nextIndex so we send an older, earlier entry next time.
            int currentNextIndex = this.nextIndex.getOrDefault(peerId, this.log.size());
            this.nextIndex.put(peerId, Math.max(0, currentNextIndex - 1)); // Prevent going below 0
            
            System.out.println("⚠️ Follower " + peerId + " rejected sync. Backing up nextIndex to " + this.nextIndex.get(peerId));
        } else {
            // 3. Success! The Follower perfectly cloned our data up to lastReplicatedIndex.
            this.matchIndex.put(peerId, lastReplicatedIndex);
            this.nextIndex.put(peerId, lastReplicatedIndex + 1);
            System.out.println("✅ Follower " + peerId + " successfully synced up to index " + lastReplicatedIndex);

            // 4. Phase 2 of Two-Phase Commit: Can we permanently commit?
            // Check if a majority of nodes (including ourselves) have replicated this index.
            for (int N = this.log.size() - 1; N > this.commitIndex; N--) {
                int replicas = 1; // Count ourselves
                
                for (String peer : peers) {
                    if (this.matchIndex.getOrDefault(peer, 0) >= N) {
                        replicas++;
                    }
                }

                int majority = ((peers.size() + 1) / 2) + 1;
                
                // Raft Safety Rule: Only commit entries from our *current* term
                if (replicas >= majority && this.log.get(N).term == this.currentTerm) {
                    this.commitIndex = N;
                    System.out.println("👑 LEADER COMMITTED index " + this.commitIndex + " (Majority Reached!)");
                    
                    // Actually execute the committed commands
                    applyToStateMachine();
                    break; 
                }
            }
        }
    }

      
    // This Map represents our actual "Database" or "State Machine"
    public Map<String, String> database = new HashMap<>(); 

    // Called by any node when commitIndex > lastApplied 
    private synchronized void applyToStateMachine() {
        // 1. Check if there is new, committed work to do
        while (this.lastApplied < this.commitIndex) {
            
            // 2. Move to the next unapplied, committed entry
            this.lastApplied++;
            LogEntry entryToApply = this.log.get(this.lastApplied);

            // 3. Execute the command (Trace over it in permanent marker)
            System.out.println("🔥 EXECUTING COMMAND at index " + this.lastApplied + ": " + entryToApply.command);
            
            // Very simple parser for our simulated "Set X = 5" commands
            if (entryToApply.command.startsWith("Set ")) {
                String[] parts = entryToApply.command.replace("Set ", "").split("=");
                if (parts.length == 2) {
                    this.database.put(parts[0].trim(), parts[1].trim());
                    System.out.println("💾 Database updated: " + this.database);
                }
            }
        }
    }
}
