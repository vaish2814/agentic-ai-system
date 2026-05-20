System Design Document: Production-Grade Agentic AI Architecture
Phase 1 – Task 1 Submission | AI Internship Evaluation

1. System Architecture Overview
This system implements a decoupled, event-driven Multi-Agent Orchestration architecture built entirely from scratch. To ensure absolute visibility and custom state management, it explicitly avoids black-box frameworks (such as LangChain or CrewAI). Instead, the platform utilizes asynchronous producer-consumer pipelines built on top of native asynchronous worker pools.

Specialized Agent Boundary Matrix
Each agent is strictly isolated, acting as an independent consumer loop processing structured payloads from dedicated message buffers:

Planner / Orchestrator: Acts as the entry gateway. It ingests complex, multi-stage user prompts and programmatically decomposes them into clean, executable task objects.

Retriever Agent: Polls the incoming data track, batches requests, and extracts ground-truth structural context chunks.

Analyzer Agent: Ingests raw text payloads, filters out semantic syntax noise, and structures relevant metrics.

Writer Agent: Consumes structured data, handles token-generation synthesis, manages error recovery loops, and streams text responses back to the client frame-by-frame.

2. Core Functional Implementations
A. Async Communication Pipeline
The system utilizes asynchronous FIFO (First-In, First-Out) task boundaries. Each pipeline step reads from its designated queue and pushes to the next downstream queue upon successful execution. This design choice mirrors a distributed event broker setup (such as Redis Streams or RabbitMQ), allowing tasks to pass between agents asynchronously without blocking the primary application thread.

B. Real-Time Progressive Streaming
To ensure a high-quality user experience, the system does not force the end-user to wait for a full text block to generate. The Writer Agent yields generated chunks progressively. Simultaneously, a decoupled client stream handler intercepts these updates from the state layer and displays them instantly.

3. Mandatory Engineering Documentation
A. Scaling Issue Encountered: Cascading Backpressure Bottlenecks
During initial baseline high-concurrency simulation tests, a major architectural vulnerability emerged. The Planner Agent ingested and decomposed user requests instantly, while the Retriever Agent processed tasks much slower because it was bound by network-dependent API limitations.

Because the task buffers were initially unbounded, tasks piled up rapidly in memory, causing the worker process to crash due to out-of-memory errors. Meanwhile, upstream client connections began timing out while waiting for earlier processing stages to finish.

Resolution Strategy: To mitigate this, we modified the architecture to use bounded queue thresholds. If a downstream consumer queue reaches its maximum capacity ceiling, the upstream agent pauses processing. This establishes a reliable backpressure signal across the entire ingestion line.

B. Design Decision to Change in Future Versions (V2 Upgrade)
The current prototype relies on a Centralized Shared State Database Model, where every individual worker loop must write to a central state map to update progress tracking. While this keeps tracking simple, it introduces a severe database write bottleneck when hundreds of agent pools run concurrently. It also creates a single point of failure; if the central orchestrator halts, the entire pipeline freezes.

Future Architectural Shift: In version 2, we will shift to a fully decentralized Event Choreography Paradigm. Workers will read from their respective queues and broadcast finished events directly onto downstream broker exchanges. A separate, lightweight auditing microservice will listen to these events passively to update historical logs, eliminating the central write bottleneck entirely.

C. Development Trade-offs & Compromises
We made a conscious engineering compromise to implement a Strict Directed Acyclic Graph (DAG) Pipeline instead of an open-ended, fully autonomous looping system.

While fully autonomous agents can dynamically loop back and forth to re-evaluate data, they frequently get caught in infinite logic loops and create highly unpredictable API token costs. By forcing a structured DAG layout, we sacrificed some architectural fluidness. However, this trade-off allowed us to guarantee clean failure isolation, maintain strict request predictability, and implement our custom manual batching algorithm reliably.

4. Manual Batching & Fault Tolerance Implementation
A. Custom Independent Batching Algorithm
To minimize API network overhead and maximize throughput, a custom batching algorithm was built without external libraries. The manual batcher method uses an elegant race condition mechanism where it continuously calculates remaining time inside the timeout window. It then awaits the next item until the threshold size or timeout boundary is crossed. If the boundary is crossed, it releases the current batch to workers immediately. This guarantees that tasks are processed efficiently in groups, balancing speed and resource usage without letting items sit in the queue indefinitely.

B. Resilient Error Recovery
To counter transient network drops or API rate-limit errors, the Writer Agent features an independent Exponential Backoff Retry Strategy. If an LLM stream connection fails, the agent catches the error, retries up to 3 times, and doubles the wait delay after each consecutive drop. This ensures the system self-heals dynamically under unstable network conditions.