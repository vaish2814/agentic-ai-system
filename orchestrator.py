import asyncio
import json
import uuid
import time
from typing import Dict, Any, List, Generator

# Simulate an LLM provider client supporting async chunking
class MockLLMClient:
    async def acreate_stream(self, prompt: str) -> Generator[str, None, None]:
        tokens = f"Processing data chunk via LLM: [{prompt[:30]}...]".split()
        for token in tokens:
            await asyncio.sleep(0.05)
            yield token + " "

class AgenticSystemOrchestrator:
    def __init__(self):
        # Local in-memory representation of an Event Broker (e.g., Redis/RabbitMQ fallback)
        self.queues: Dict[str, asyncio.Queue] = {
            "planner_queue": asyncio.Queue(),
            "retriever_queue": asyncio.Queue(),
            "analyzer_queue": asyncio.Queue(),
            "writer_queue": asyncio.Queue()
        }
        self.state_db: Dict[str, Dict[str, Any]] = {}
        self.llm = MockLLMClient()

    async def client_stream_handler(self, task_id: str):
        """Streams system progress back to the user client interface in real time."""
        print(f"\n[Client Stream Connected] Listening for Task ID: {task_id}")
        while True:
            state = self.state_db.get(task_id, {})
            current_status = state.get("status", "Pending")
            
            # Print streaming logs to mimic real-time WebSocket frames
            if "latest_token" in state and state["status"] == "Streaming":
                print(f"[STREAM OUTPUT]: {state['latest_token']}", end="", flush=True)
                state["latest_token"] = "" 
                
            if current_status in ["Completed", "Failed"]:
                print(f"\n[Client Stream Closed] Stream terminal status reached: {current_status}")
                break
            await asyncio.sleep(0.1)

    async def manual_batcher(self, queue_name: str, batch_size: int, max_wait_seconds: float) -> List[Dict[str, Any]]:
        """
        Manually batches requests from a queue based on a size threshold or a timeout constraint.
        This prevents overloading downstream inference services or vector indexes.
        """
        batch = []
        start_time = time.time()
        queue = self.queues[queue_name]

        while len(batch) < batch_size:
            time_left = max_wait_seconds - (time.time() - start_time)
            if time_left <= 0:
                break
            try:
                # Attempt to grab an item from the broker queue
                item = await asyncio.wait_for(queue.get(), timeout=max_time_allowed(time_left))
                batch.append(item)
                queue.task_done()
            except asyncio.TimeoutError:
                break # Timeout reached, process whatever we currently have in the batch
        return batch

    async def run_retriever_worker(self):
        """Worker that collects data retrieval requests, batching them to optimize performance."""
        while True:
            # Batch up to 3 requests or wait a maximum of 500ms
            batch = await self.manual_batcher("retriever_queue", batch_size=3, max_wait_seconds=0.5)
            if not batch:
                await asyncio.sleep(0.1)
                continue

            print(f"\n[Retriever Worker] Processing a batch of {len(batch)} subtasks...")
            for task in batch:
                task_id = task["task_id"]
                # Simulating a vector DB or search lookup 
                self.state_db[task_id]["retrieved_context"] = f"Raw ground-truth data for query: {task['subtask_query']}"
                self.state_db[task_id]["status"] = "Analyzing"
                # Route payload to next queue in line
                await self.queues["analyzer_queue"].put({"task_id": task_id})

    async def run_analyzer_worker(self):
        """Worker that filters, structures, and drops noise from retrieved context payloads."""
        while True:
            task = await self.queues["analyzer_queue"].get()
            task_id = task["task_id"]
            print(f"[Analyzer Worker] Extracting core entities for Task ID: {task_id}")
            
            raw_context = self.state_db[task_id]["retrieved_context"]
            # Deduplicate or clear syntax noise
            self.state_db[task_id]["structured_analysis"] = f"Cleaned metrics derived from: ({raw_context})"
            self.state_db[task_id]["status"] = "Writing"
            
            await self.queues["writer_queue"].put({"task_id": task_id})
            self.queues["analyzer_queue"].task_done()

    async def run_writer_worker(self):
        """Worker that processes structured analysis data and streams the generated response tokens."""
        while True:
            task = await self.queues["writer_queue"].get()
            task_id = task["task_id"]
            self.state_db[task_id]["status"] = "Streaming"
            
            context = self.state_db[task_id]["structured_analysis"]
            prompt = f"Synthesize a final report based on this analysis: {context}"
            
            # Use exponential backoff logic if the model client experiences transient failures
            retries = 3
            backoff_delay = 1.0
            
            while retries > 0:
                try:
                    async for token in self.llm.acreate_stream(prompt):
                        self.state_db[task_id]["latest_token"] = token
                        # Keep appending tokens to the historical state store
                        self.state_db[task_id]["final_text"] = self.state_db[task_id].get("final_text", "") + token
                    
                    self.state_db[task_id]["status"] = "Completed"
                    break
                except Exception as error:
                    retries -= 1
                    print(f"\n[Warning] Writer Agent failed. Retrying in {backoff_delay}s... Error: {error}")
                    if retries == 0:
                        self.state_db[task_id]["status"] = "Failed"
                        self.state_db[task_id]["error_log"] = str(error)
                    await asyncio.sleep(backoff_delay)
                    backoff_delay *= 2 # Exponential backoff acceleration

            self.queues["writer_queue"].task_done()

    async def receive_user_request(self, user_query: str) -> str:
        """Entry point for accepting complex user tasks and splitting them into subtasks."""
        task_id = str(uuid.uuid4())
        self.state_db[task_id] = {"status": "Decomposing", "query": user_query}
        
        # Simulating subtask extraction (The Execution Graph / DAG Generation)
        subtasks = [f"Extract data regarding: {user_query}"]
        print(f"\n[Orchestrator] Decomposed task '{user_query}' into {len(subtasks)} subtask(s).")
        
        # Push work downstream to kick off the pipeline execution
        self.state_db[task_id]["status"] = "Retrieving"
        await self.queues["retriever_queue"].put({"task_id": task_id, "subtask_query": subtasks[0]})
        return task_id

def max_time_allowed(calculated_val: float) -> float:
    return max(calculated_val, 0.0)

async def main():
    orchestrator = AgenticSystemOrchestrator()
    
    # Spin up worker loops in the background
    workers = [
        asyncio.create_task(orchestrator.run_retriever_worker()),
        asyncio.create_task(orchestrator.run_analyzer_worker()),
        asyncio.create_task(orchestrator.run_writer_worker())
    ]
    
    # Process a sample complex request
    task_id = await orchestrator.receive_user_request("Analyze Q1 market changes and generate a summary report.")
    
    # Simultaneously stream outputs to the user while workers execute
    await orchestrator.client_stream_handler(task_id)
    
    # Clean up worker routines
    for worker in workers:
        worker.cancel()

if __name__ == "__main__":
    asyncio.run(main())