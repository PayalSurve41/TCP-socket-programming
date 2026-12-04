# TCP-socket-programming
Implementing the Ricart–Agrawala Distributed Mutual Exclusion Algorithm Using Socket Programming, Multithreading, and Multiple Systems in C programming language.

Project Description:
The project requires students to design and implement the Ricart–Agrawala distributed mutual exclusion algorithm in the C programming language using TCP socket programming, multithreaded architecture, and multiple physical systems connected through a network. The implementation should demonstrate how processes running on different systems coordinate access to a shared critical section without relying on a centralized coordinator.

Each participating system will execute a separate process representing a distributed node. The nodes communicate with one another through network sockets to exchange REQUEST and REPLY messages.Students will implement Lamport logical timestamps to establish a logical ordering of requests and use the Ricart–Agrawala protocol to ensure that only one distributed process enters the critical section at a time.

The implementation should support multiple concurrent processes/nodes, with each node capable of simultaneously sending requests, receiving requests, processing replies, maintaining logical clocks, and entering/leaving the critical section. Multithreading should be used to handle concurrent network communication and protocol activities.

Major Project Requirements
Students should implement the following components:
1. Distributed Node Creation:
  Configure multiple nodes running on different physical machines.
  Assign a unique process/node ID to each participating system.
  Configure IP addresses and communication ports.
  Establish TCP socket connections among participating nodes.
2. Lamport Logical Clock:
  Maintain a logical clock at every node.
  Increment the clock when generating an event.
  Attach timestamps to protocol messages.
  Update the logical clock when receiving messages according to Lamport's clock rules.
3. REQUEST Message Handling:
  Generate a REQUEST message when a node wants to enter the critical section.
  Include the node ID and Lamport timestamp in the message.
  Send the request to all other participating nodes.
  Maintain the request state locally.
4. REPLY Message Handling:
  Receive and process REPLY messages from other nodes.
  Maintain a count/set of replies received.
  Allow a node to enter the critical section only after receiving the required replies from all other participating nodes.
5. Request Ordering:
  Order competing requests using the pair:
  (Lamport timestamp, Process ID)
   Use the process ID as a tie-breaker when two requests have the same logical timestamp.
7. Deferred Replies:
   If a node receives a request while it is itself requesting or executing the critical section,
   determine whether the incoming request has priority.
   Defer the reply when required by the Ricart–Agrawala protocol.
   Maintain a list/queue of deferred requests.
7. Critical Section:
   Implement a simulated critical section, such as updating a shared logical resource or performing a file/database operation.
   Ensure that only one distributed node can execute the critical section at any given time.
   Record entry and exit times and the identity of the process entering the critical section.
8. Multithreaded Architecture:
   Use separate threads for network communication and protocol processing.
   A receiving thread should continuously listen for incoming messages.
   Additional threads may be used for request generation and critical-section execution.
   Ensure appropriate synchronization of shared data structures within each node.
9. Multiple-System Deployment:
   Deploy the program on at least 3–5 systems.
   The systems may be physical computers .
   Nodes should communicate using their actual network addresses rather than simulated function calls.
10. Failure and Recovery Experiments:
   Demonstrate the behavior of the Ricart–Agrawala algorithm when a participating node becomes unavailable or a communication connection is interrupted, and analyze the resulting impact on mutual exclusion, progress, and termination.

commands
gcc tcp_socket.c -o tcp_socket
./tcp_socket 1 5001 no.of node you want to connect

