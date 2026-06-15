Build Your Own Raft: A Distributed Consensus Engine in Java
Overview
This project is a from-scratch Java implementation of the Raft Consensus Algorithm, the same foundational algorithm that powers modern distributed systems like Kubernetes (etcd) and Apache Kafka (KRaft).

It was built to deeply understand how distributed databases keep data synchronized across multiple servers, even when network cables are cut, servers crash, or the cluster gets partitioned.

What is Raft?
In a distributed system, you have multiple servers (nodes) trying to act as a single, highly reliable database. If a client says "Set X = 5", every node must agree on that value. But what if a node is temporarily offline? Or what if two nodes try to save different data at the exact same time?

Raft solves this by establishing a strict dictatorship. It forces the cluster to elect a single Leader. All clients must talk to the Leader, and the Leader dictates the data to the Followers.

The Two Pillars of Raft
1. Leader Election (The Heartbeat & The Panic)
Raft uses randomized timers to prevent split-brain elections.

The Heartbeat: Once elected, the Leader constantly sends "heartbeat" network messages to the Followers to assert dominance.

The Panic: Every Follower has a randomized countdown timer (e.g., 150ms - 300ms). If a Follower's timer hits zero before it receives a heartbeat, it assumes the Leader has died.

The Election: The panicking Follower increments its Term (the "election year"), votes for itself, and asks the rest of the cluster for votes. The first node to get a majority of votes becomes the new Leader.

2. Log Replication (The Two-Phase Commit)
Raft never executes data immediately. It separates the "intent" from the "execution" using a Replicated Log and a State Machine.

Phase 1 (Drafting): A client sends a command to the Leader. The Leader writes it into its log (notebook) as uncommitted data.

Phase 2 (Distributing): The Leader sends this log entry to all Followers via an AppendEntries message.

Phase 3 (Committing): Once the Leader receives a "Success" reply from a majority of the cluster, the data is officially safe. The Leader advances its commitIndex and finally executes the command into the actual database (the State Machine).

The Consistency Check
Followers are totally passive, but they are strict. When the Leader sends new data, it attaches a "Consistency Check" (the exact index and term of the previous log entry). If a Follower's log is missing data or has conflicting data, it rejects the new entry. The Leader will systematically step backwards through history until it finds where their logs match, erase the Follower's mistakes, and overwrite it with the absolute truth.

How to Run and Test Locally
This implementation exposes a Spring Boot REST API to inspect the internal brain of the nodes in real-time.

1. Start the Node

Bash
./mvnw spring-boot:run
(Watch the console: You will see the node panic, start an election, and crown itself Leader!)

2. Inspect the Internal State

Bash
curl http://localhost:8080/raft/state
(You will see the node's current Term, its logSize, and its current database state).

3. Send a Command (Act as the Client)

Bash
curl -X POST http://localhost:8080/raft/command \
-H "Content-Type: application/json" \
-d '{"command": "Set Balance = 500"}'
4. Verify the State Machine Executed
Run the GET request again. You will see "commitIndex": 0, meaning the data was safely replicated, and your database will now contain {"Balance": "500"}.

Further Reading
To see why the industry shifted to Raft, check out [click Here](https://github.com/Tomar20/Software-Engineering-Notes/wiki/Paxos_vs_Raft)


RaftNode
* state
* term
* votedFor
* totalVotes
* id
* peers


startElectionTimer()
startElection()
resetElectionTimer()
handleVoteRequest()
handleVoteResponse()
sendheartbeat()
handleHeartbeat()



startElectionTimer(){
randomNumber - 150ms to 200ms
ScheduledFuture<?> electiontimeoutfuture = scheduler.schedule(() -> {startElection();}, randomNumber, TimeUnite.Milliseconds);
}

startElection(){
    state = candidate   
    totalVotes++;
    resetElectionTimer();
    term++;
    for(peers){
        https request to peers to handleVoteRequest
    }       
}

resetElectionTimer(){
    electiontimeoutfuture != null && !electiontimeoutfuture.isdone() -> electiontimeoutfuture.cancel(false);
    startElectionTimer();
}