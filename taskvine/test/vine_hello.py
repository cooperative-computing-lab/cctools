#! /usr/bin/env python3

# TaskVine "hello world" demonstration.
# Generates 100 tasks that run on a local worker.

import sys
import ndcctools.taskvine as vine

ntasks = int(sys.argv[1]) if len(sys.argv) > 1 else 100

# auto_password generates a random password that workers must present.
# The factory below passes it to the workers it starts.
manager = vine.Manager(port=0, auto_password=True)
print(f"TaskVine manager {manager.name} listening on port {manager.port}")

factory = vine.Factory(manager=manager, batch_type="local", workers=1)
print(f"TaskVine factory starting {factory.min_workers} worker(s) on {factory.batch_type} system")

with factory:
    print(f"Submitting {ntasks} tasks...")
    for value in range(0, ntasks):
        task = vine.Task(f"sleep 1; echo Hello TaskVine {value} at $(date +%T)")
        task.set_cores(1)
        manager.submit(task)

    print("Running tasks...")
    successful = 0
    for task in manager.as_completed(pbar=True):
        output = (task.output or "").rstrip("\n")
        if task.successful():
            successful += 1
            print(f"Task {task.id} success output: {output}")
        elif task.completed():
            print(f"Task {task.id} failed exit_code: {task.exit_code} output: {output}")
        else:
            print(f"Task {task.id} incomplete: {task.result}")

    print(f"All tasks complete: {successful} of {ntasks} successful.")

sys.exit(0 if successful == ntasks else 1)
