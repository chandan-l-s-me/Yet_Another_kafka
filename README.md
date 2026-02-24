## Distributed Message Broker with Leader Election & Failover

**Tech Stack:** Python, Redis, TCP Sockets, Multithreading  

Designed and implemented a Kafka-inspired distributed message broker system supporting leader election, synchronous log replication, and automatic failover.

### Key Features

- Implemented a **single-leader architecture** where only the elected leader accepts write requests.
- Ensured **zero data loss** using synchronous replication and high-water-mark commit semantics.
- Integrated **Redis as a distributed metadata store** to track leader identity and replication state.
- Built automatic **failover handling**, allowing a follower broker to promote itself upon leader crash.
- Developed producer and consumer clients that dynamically detect and switch to the active leader.
- Prevented consumers from reading uncommitted messages to guarantee strong consistency.
- Simulated crash scenarios to validate fault tolerance and replication correctness.