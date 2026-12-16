# TaskVine Quickstart

1. Installing via `conda` is the easiest method for most users.
If you don't have `conda` already installed, then [Install Miniforge](https://github.com/conda-forge/miniforge#install).

2., Install `ndcctools` from the terminal like this:

```
conda install -c conda-forge ndcctools
```

3. Using your favorite text editor, create a program called `quickstart.py` like this:

```python
--8<-- "taskvine/examples/quickstart.py"
```

3. Run the program at the command line like this:

```
python quickstart.py
```

It should display output similar to this:
```
TaskVine manager quickstart-dthain-bc432821 listening on port 54386
TaskVine factory starting 1 worker(s) on local system
Submitting 100 tasks...
Running tasks...
Task 2 success output: Hello TaskVine 1 at 16:13:05
Task 1 success output: Hello TaskVine 0 at 16:13:05
Task 8 success output: Hello TaskVine 7 at 16:13:05
...
╭─────────────────────────────────────────── TaskVine Manager ───────────────────────────────────────────╮
│ Using Workers  1 workers with 8 cores, 0 gpus, 4GB memory, 114GB disk                                  │
│ Tasks Running  ━━━╺━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━   8/100                                        │
│ Tasks Complete ━━━━━━╺━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  16/100 0:00:03 0:00:11                        │
╰─────────────────────────────────────────────────────────────────────────────────────────────────
```

Congratulations! You have run your first TaskVine application on a local worker.
But there is a lot more to learn about building large scale scientific workflows.

## Next Steps

TaskVine Quickstart 
TaskVine Architecture
Tour of Features
Core API
     Task Handling
     Data Handling
     Resource Management
Extended APIs
     VineReduce
     VineGraph
     VineFutures
Workflow Integrations
     Parsl + TaskVine
     Dask + TaskVine
     Makeflow + TaskVine
Logging, Plotting, and Tuning

To scale up, configure the Factory to launch more workers on a cluster or cloud
facility, as described in [Running TaskVine Applications](../running/index.md).

## Example Applications

The following examples show more complex applications and various features of TaskVine:

- [BLAST Example](example-blast.md)
- [Gutenberg Example](example-gutenberg.md)
- [Mosaic Example](example-mosaic.md)
- [Gradient Descent Example](example-gradient-descent.md)
- [Watch Files Example](example-watch.md)
- [Functional Example](example-functional.md)
- [CFD Example](example-cfd.md)
- [ObsPy Example](example-obspy.md)

Read on to learn how to build applications from scratch and run large numbers of workers at scale.

