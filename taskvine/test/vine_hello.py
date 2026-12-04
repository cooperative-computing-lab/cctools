#! /usr/bin/env python3

# TaskVine "hello world" demonstration.
# Generates 100 tasks that run on a local worker.

import sys
import ndcctools.taskvine as vine

# The shortname gives a unique project name, which is advertised to the catalog server.
manager = vine.Manager(port=0, shortname="quickstart")
print(f"TaskVine manager {manager.name} listening on port {manager.port}")

factory = vine.Factory(manager=manager, batch_type="local", workers=1)
print(f"TaskVine factory starting {factory.min_workers} worker(s) on {factory.batch_type} system")

with factory:
    print("Submitting tasks...")
    for value in range(0, 100):
        task = vine.Task(f"sleep 1; echo Hello TaskVine {value} at $(date +%T)")
        task.set_cores(1)
        manager.submit(task)

    print("Running tasks...")
    successful = 0
    for task in manager.as_completed(pbar=True):
        if task.successful():
            successful += 1
            print(f"Task {task.id} success output: {task.output}", end="")
        elif task.completed():
            print(f"Task {task.id} failed exit_code: {task.exit_code} output: {task.output}", end="")
        else:
            print(f"Task {task.id} incomplete: {task.result}")

    print(f"All tasks complete: {successful} of 100 successful.")

sys.exit(0 if successful == 100 else 1)
