#! /usr/bin/env python

# TaskVine "hello world" demonstration.
# Generates 100 tasks that run on a local worker.

import ndcctools.taskvine as vine

manager = vine.Manager(port=0,shortname="quickstart")
print(f"TaskVine manager {manager.name} listening on port {manager.port}")

factory = vine.Factory(manager=manager,batch_type="local",workers=1)
print(f"TaskVine factory starting {factory.min_workers} worker(s) on {factory.batch_type} system")

with factory:
    print(f"Submitting tasks...")
    for value in range (0,100):
        task = vine.Task(f"sleep 1; echo Hello TaskVine {value} at $(date +%T)")
        task.set_cores(1)
        manager.submit(task)

    print(f"Running tasks...")
    tasks = manager.as_completed(pbar=True)

    # Show task results once all have completed:
    for task in list(tasks):
        if task.successful():
            print(f"Task {task.id} success output: {task.output}",end="")
        elif task.completed():
            print(f"Task {task.id} failed exit_code: {task.exit_code} output: {task.output}",end="")
        else:
            print(f"task {task.id} incomplete: {task.result}")

    print(f"All tasks complete.")
