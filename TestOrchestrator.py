import queue
import threading
import time
import random
from dataclasses import dataclass


@dataclass
class TestJob:
    job_id: int
    asset_name: str
    test_type: str


@dataclass
class TestResult:
    job_id: int
    asset_name: str
    test_type: str
    status: str
    duration: float
    error: str = ""


class TestOrchestrator:
    def __init__(self):
        self.job_queue = queue.Queue()
        self.results = []

    def add_job(self, job: TestJob):
        self.job_queue.put(job)

    def collect_result(self, result: TestResult):
        self.results.append(result)

    def has_jobs(self):
        return not self.job_queue.empty()


class Worker(threading.Thread):
    def __init__(self, worker_id: int, orchestrator: TestOrchestrator):
        super().__init__()
        self.worker_id = worker_id
        self.orchestrator = orchestrator

    def run(self):
        while True:
            try:
                job = self.orchestrator.job_queue.get(timeout=1)
            except queue.Empty:
                return

            print(f"[Worker {self.worker_id}] Running {job.test_type} on {job.asset_name}")

            start_time = time.time()

            try:
                self.execute_test(job)
                status = "PASSED"
                error = ""
            except Exception as e:
                status = "FAILED"
                error = str(e)

            duration = time.time() - start_time

            result = TestResult(
                job_id=job.job_id,
                asset_name=job.asset_name,
                test_type=job.test_type,
                status=status,
                duration=duration,
                error=error,
            )

            self.orchestrator.collect_result(result)
            self.orchestrator.job_queue.task_done()

    def execute_test(self, job: TestJob):
        time.sleep(random.uniform(0.5, 2.0))

        # Simulate random failure
        if random.random() < 0.15:
            raise RuntimeError(f"{job.test_type} failed for {job.asset_name}")


def main():
    orchestrator = TestOrchestrator()

    assets = [
        "chair_001.glb",
        "car_002.glb",
        "tree_003.glb",
        "building_004.glb",
        "character_005.glb",
    ]

    test_types = [
        "mesh_validation",
        "render_validation",
        "semantic_validation",
        "performance_validation",
    ]

    job_id = 1

    for asset in assets:
        for test_type in test_types:
            orchestrator.add_job(TestJob(job_id, asset, test_type))
            job_id += 1

    workers = [
        Worker(worker_id=i, orchestrator=orchestrator)
        for i in range(1, 5)
    ]

    for worker in workers:
        worker.start()

    for worker in workers:
        worker.join()

    print("\n=== Test Results ===")
    for result in orchestrator.results:
        print(result)

    passed = sum(1 for r in orchestrator.results if r.status == "PASSED")
    failed = sum(1 for r in orchestrator.results if r.status == "FAILED")

    print("\n=== Summary ===")
    print(f"Total: {len(orchestrator.results)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")


if __name__ == "__main__":
    main()