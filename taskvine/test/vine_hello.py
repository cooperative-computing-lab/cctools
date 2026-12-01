#! /usr/bin/env python

# TaskVine "hello world" demonstration.
# Generates 100 tasks that run a local worker.

import ndcctools.taskvine as vine

manager = vine.Manager(port=0,shortname="quickstart")
print(f"TaskVine manager {manager.name} listening on port {manager.port}")

factory = vine.Factory(manager=manager,batch_type="local",workers=1)
print(f"TaskVine factory starting {factory.min_workers} worker(s) on {factory.batch_type} system")

with factory:
    print(f"Submitting tasks...")
    for value in range (0,100):
        task = vine.Task(f"echo Hello TaskVine {value}!")
        manager.submit(task)

    print(f"Waiting for tasks...")
    tasks = manager.wait_all(pbar=True)

    print(f"Task completion status:")
    for task in list(tasks):
        if task:
            if task.successful():
                print(f"Task {task.id} success exit_code: {task.exit_code} output: {task.output}",end="")
            elif task.completed():
                print(f"Task {task.id} failed exit_code: {task.exit_code} output: {task.output}",end="")
            else:
                print(f"task {task.id} incomplete: {task.result}")

    print(f"All tasks complete.")
