#! /usr/bin/env python

# This example shows how to run TaskVine tasks inside a pixi environment.
#
# The environment is created with pixi-pack as a self-extracting executable:
#
#   pixi-pack --create-executable -o environment.sh /path/to/pixi/project
#
# pixi-unpack writes absolute paths into the environment it installs, so the
# environment must be unpacked where tasks will use it, i.e., in the worker's
# cache. We do this with two mini tasks:
#
# 1. The first one creates the context directory, which the worker moves to its
#    cache.
# 2. The second one mounts that directory as a symlink to the cache, and unpacks
#    the environment at the symlink's target. Its output is the symlink itself,
#    which is the execution context used by the tasks.

import argparse

from ndcctools import taskvine as vine

# Script to activate the pixi environment and run a command inside it.
# The worker runs tasks as: <ctx>/bin/run_in_env <command line>
# This script is declared as a buffer to be copied to the workers.
run_in_env = """#! /bin/sh

# Wrap tasks with a pixi environment.

# get the directory that contains the execution context from the location of this script
ctx_dir=$(dirname "$(cd -- "$(dirname -- "$0")" > /dev/null 2>&1 && pwd)")

# execute the command line inside the given pixi environment
. "${ctx_dir}/activate.sh"
exec "$@"
"""


# Create an execution context from a pixi-pack self-extracting executable.
def create_exec_context(m, pixi_exec_env_path):
    pixi_exec_env = m.declare_file(pixi_exec_env_path, cache=True)
    runner = m.declare_buffer(run_in_env, cache=True)

    # make the runner executable
    runner.set_mode(0o755)

    # first mini task: create the context directory ctx with the runner in it.
    # Its inputs are all we need, so its command is a no-op.
    mt_ctx = vine.Task(":")
    mt_ctx.add_input(runner, "ctx/bin/run_in_env")
    ctx = m.declare_minitask(mt_ctx, "ctx", cache=True)

    # second mini task: unpack the environment into the cached ctx directory.
    # ctx is mounted as a symlink to the worker's cache, so pixi-unpack writes
    # the final location of the environment into its activation script.
    mt_unpack = vine.Task('./pixi_exec_env --quiet -o "$(readlink -f ctx)"')
    mt_unpack.add_input(ctx, "ctx", mount_symlink=True)
    mt_unpack.add_input(pixi_exec_env, "pixi_exec_env", mount_symlink=True)

    # the output of the second mini task is the symlink to the unpacked
    # environment, which we use as the execution context.
    return m.declare_minitask(mt_unpack, "ctx", cache=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="vine_example_pixi_env.py",
        description="This example TaskVine program shows how to run tasks inside a pixi environment.",
    )
    parser.add_argument(
        "--env",
        action="store",
        default="environment.sh",
        help="Self-extracting pixi environment, created with: pixi-pack --create-executable -o environment.sh",
    )
    parser.add_argument(
        "--command",
        action="store",
        # single quotes so that CONDA_PREFIX is expanded inside the environment.
        default="sh -c 'echo \"running in pixi environment at: ${CONDA_PREFIX}\"'",
        help="Command line to execute inside the pixi environment.",
    )
    parser.add_argument(
        "--tasks",
        action="store",
        type=int,
        default=1,
        help="Number of tasks to execute.",
    )
    parser.add_argument(
        "--port",
        action="store",
        type=int,
        default=0,
        help="Port for the manager to listen for workers. 0 means any available port.",
    )
    args = parser.parse_args()

    m = vine.Manager(port=args.port)
    print(f"listening for workers at port {m.port}")

    ctx = create_exec_context(m, args.env)

    for i in range(args.tasks):
        t = vine.Task(args.command)
        t.set_cores(1)
        t.add_execution_context(ctx)
        task_id = m.submit(t)
        print(f"submitted task {task_id}: {t.command}")

    factory = vine.Factory(manager=m)
    factory.max_workers = 1
    factory.min_workers = 1
    factory.cores = 1

    with factory:
        while not m.empty():
            t = m.wait(5)
            if not t:
                continue

            if t.successful():
                print(f"task {t.id} completed: {t.std_output}")
            else:
                print(f"task {t.id} failed. result: {t.result}. exit code: {t.exit_code}")
                print(t.std_output)

    print("all tasks done")

