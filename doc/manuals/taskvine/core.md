## TaskVine Core API

A TaskVine application can be written in Python, or C.
In each language, the underlying principles are the same, but there are some syntactic differences shown below.
The full API documentation for each language is here:

- [TaskVine Python API](../api/html/namespacendcctools_1_1taskvine.html)
- [TaskVine C API](../api/html/taskvine_8h.html)

### Creating a Manager

To begin, you must import the TaskVine module, and then create a Manager object.
In a shared environment, any specific port might already be in use, so
we recommend that you indicate port zero to select any available port:

=== "Python"
    ```python
    import ndccools.taskvine as vine
    
    # Create a new manager listening on any port
    m = vine.Manager(0)
    print(f"TaskVine manager listening on port {m.port}")
    ```

=== "C"
    ```
    #include "taskvine.h"

    /* Create a new manager listening on any port */
    struct taskvine *m = vine_create(0);
    printf("TaskVine manager listening on port %d\n", vine_port(m));

    ```

But you may specify a specific port number if you have specific needs:

=== "Python"
    ```python
    # Create a new manager listening on port 9123
    m = vine.Manager(9123)
    ```

=== "C"
    ```
    /* Create a new manager listening on port 9123 */
    struct vine_manager *m = vine_create(9123);
    ```

Optionally, you can give the manager a `shortname` that will
be combined with your username and a random string to become a unique application name,
This will cause the manager to periodically report itself to the
global [catalog server](https://catalog.cse.nd.edu) and appear
in the [TaskVine Status Page](https://ccl.cse.nd.edu/software/taskvine/status).
(As an NSF-funded project, this helps us to track usage and measure impact.)

=== "Python"
    ```python
    # Create a new manager with a unique project name:
    m = vine.Manager(0,shortname="example")
    ```

=== "C"
    ```
    /* Create a new manager with a unique project name: */
    struct vine_manager *m = vine_create(0);
    vine_set_name(m,"example");
    ```

### Creating a Factory

Your TaskVine application will need one or more workers
on which to run tasks.
For testing a new application, the easiest method
is to use the Factory object to start a single local worker
on the same machine as your application.
This single worker can use all the cores/memory/disk on your
machine to run multiple tasks concurrently:

=== "Python"
    ```python
    # This factory will create one worker on the local machine:
    factory = vine.Factory(manager=m,batch_type="local",workers=1)
    with factory:
         # Rest of program continues.
    ```

Note that a `with factory:` clause is needed around the rest of
your program to cause the Factory to start the worker at the
beginning, and clean it up at the end.

See [Running a TaskVine Program](running) for more ways to use the factory with a cluster batch system.

### Declaring Files

Each file used in a TaskVine application must be declared to the manager,
so that it can be cached and replicated within the cluster as needed.
The following are examples of basic file descriptions:

=== "Python"
    ```python
    a = m.declare_file("mydata.txt")
    d = m.declare_file("dataset/")
    u = m.declare_url("https://ftp.ncbi.nlm.nih.gov/blast/db/human_genome.00.tar.gz")
    b = m.declare_buffer("These words are the contents of the file.")
    t = m.declare_temp()
    ```
=== "C"
    ```
    struct vine_file *a = vine_declare_file(m, "mydata.txt", VINE_CACHE_LEVEL_WORKFLOW, 0);
    struct vine_file *d = vine_declare_file(m, "dataset/", VINE_CACHE_LEVEL_WORKFLOW, 0);
    struct vine_file *u = vine_declare_url(m, "https://ftp.ncbi.nlm.nih.gov/blast/db/human_genome.00.tar.gz", VINE_CACHE_LEVEL_WORKFLOW, 0);
    struct vine_file *b = vine_declare_buffer(m, "These words are the contents of the file.", VINE_CACHE_LEVEL_WORKFLOW, 0);
    struct vine_file *t = vine_declare_temp(m);
    ```

`declare_file` indicates a file in the manager's local filesystem
which will be transferred into the cluster and made available to tasks.
Both files and directories can be declared in this way:
`declare_file("mydata.txt")` indicates a single text file,
while `declare_file("dataset")` refers to an entire directory tree.
A local file or directory can also be used as the output of a task.

`declare_url` indicates a remote dataset that will be loaded
as needed into the cluster.  This URL can be `http`, `https`,
`ftp`, `file` or any other method supported by the standard `curl` tool.
If many tasks need the same remote
URL, TaskVine is careful to limit the number of concurrent transfers,
and will seek to duplicate the file within the cluster, rather than
subject the source to a denial-of-service attack.

`declare_buffer` indicates a literal string of data that will be
presented to that task in the form of a file.  A buffer with no
initial data can also be used as the output of a task, made easily
visible within the manager application.

`declare_temp` indicates an unnamed ephemeral file that can be
used to capture the output of a task, and then serve as the input
of a later task.  Temporary files exist only within the cluster
for the duration of a workflow, and are deleted when no longer needed.
This accelerates a workflow by avoiding the step of returning the
data to the manager.
If a temporary file is unexpectedly lost due to the crash or failure
of a worker, then the task that created it will be re-executed. Temp files
may also be replicated across workers to a degree set by the `vine_tune` parameter
`temp-replica-count`. Temp file replicas are useful if significant work
is required to re-execute the task that created it.
The contents of a temporary file can be obtained with `fetch_file`.

If it is necessary to unpack a file before it is used,
use the `declare_untar` transformation to wrap the file definition.
This will permit the unpacked version to be shared by multiple
tasks at once:

=== "Python"
    ```python
    u = m.declare_url("https://ftp.ncbi.nlm.nih.gov/blast/db/human_genome.00.tar.gz")
    x = m.declare_untar(u)
    ```

=== "C"
    ```C
    struct vine_file *u = vine_declare_url(m, "https://ftp.ncbi.nlm.nih.gov/blast/db/human_genome.00.tar.gz", VINE_CACHE_LEVEL_WORKFLOW, 0);
    struct vine_file *x = vine_declare_untar(m, u);
    ```

`declare_untar` is an example of a [MiniTask](#minitasks), which is explained further below.


See [Advanced Data Handling](advanced-data) for more ways to declare and handle files.

### Declaring Tasks

TaskVine supports several forms of tasks: **Standard Tasks** consist
of Unix command lines, **Python Tasks** consist of Python functions
and their dependencies, and **Serverless Tasks** consist of invocations
of functions in remote libraries.

A **Standard Task** consists of a Unix command line to execute
and the resources needed for that task.  Previously declared input
and output files must be attached to the task to provide it with
the necessary data.

Here is an example of a task that consists of the standard Unix `gzip` program,
which will read the file `mydata` and produce `mydata.gz` as an output:

=== "Python"
    ```python
    task = vine.Task("gzip < mydata > mydata.gz")
    task.add_input(a, "mydata")
    task.add_output(b, "mydata.gz")
    ```

=== "C"
    ```C
    struct vine_task *task = vine_task_create("gzip < mydata > mydata.gz");
    vine_task_add_input(task, a, "mydata", 0)
    vine_task_add_output(task, b, "mydata.gz", 0)
    ```

When the task executes, the worker will create a **sandbox** directory,
which serves as the current working directory for the task.  Each of the attached input files
and directories will be linked into the sandbox directory with the given remote names.
The task should write its outputs into the current working directory,
which will be extracted from the locations given in the `add_output` statements.
(The path of the sandbox directory is also exported to each task as the `VINE_SANDBOX` environment variable.)

!!! warning
    The remote names given go to the files must match the names in the
    command line of the task.

A `PythonTask` is an extension of a standard task.
It is not defined with a command line to execute,
but with a Python function and its arguments, like this:

=== "Python"
    ```python
    def my_sum(x, y):
        return x+y

    # task to execute x = my_sum(1, 2)
    t = vine.PythonTask(my_sum, 1, 2)
    ```

A PythonTask is handled in the same way as a standard task,
except that its output `t.output` is simply the Python return
value of the function.  If the function should throw an exception,
then the output will be the exception object.

You can examine the result of a PythonTask like this:

=== "Python"
    ```
    for task in tasks:
        if isinstance(task.output, Exception):
            print(f"Exception: {task.output}")
        else:
            print(f"Result: {task.output}")
    ```

A `PythonTask` is derived from `Task` and so all other methods for
controlling scheduling, managing resources, and setting performance options
all apply to `PythonTask` as well.

See [Advanced Task Handling](advanced-tasks) for more ways to handle tasks,
including Functions as a Service (FaaS).

### Declaring Resources

In addition to describing the input and output files, you may optionally
specify additional details about the task that will assist TaskVine in
making good scheduling decisions.

TaskVine will run best if you describe the resources needed by each task (cores, gpus,
memory, disk) so that each worker can pack in all the tasks that fit.
It is ok to just state the resources that you know and omit the others.
For example, you can simply declare `t.set_cores(1)` if that is all that you know.

You may also attach a `tag` to a task, which is just a user-defined string
that describes the purpose of the task, such as the dataset or configuration it is assigned to.
The tag is available as `t.tag` when the task is complete.

=== "Python"
    ```python
    t.set_cores(2)
    t.set_memory(256)
    t.set_disk(16)
    t.set_gpus(1)
    t.set_tag("dataset-k5")
    ```

=== "C"
    ```C
    vine_task_set_cores(t,2);
    vine_task_set_memory(t,4096);
    vine_task_set_disk(t,4096);
    vine_task_set_gpus(t,1);
    vine_task_set_tag(t, "dataset-k5");
    ```

See [Managing Resources](resources) for more ways to handle task resources.

### Managing Tasks

Once a task has been fully specified, it can be submitted to the manager.
`submit` returns a unique taskid that can be helpful when later referring
to a task:

=== "Python"
    ```python
    taskid = m.submit(t)
    ```

=== "C"
    ```C
    int taskid = vine_submit(m, t);
    ```

The easiest way to wait for all tasks to complete is via
`m.as_completed()` which returns immediately with a generator
of complete tasks.  Iterating over that object will cause
the caller to block until the next task completes.  If the `pbar`
parameter is True, a live progress bar will be displayed
to show the number of workers, tasks running, and tasks complete.

=== "Python"
    ```python
    tasks = m.as_completed(pbar=True)
    for task in tasks:
        print(f"Task {task.id} has returned!")
    ```

When a task is returned, it is important to consider several cases:
- `complete`: The task ran from beginning to end on a worker.
    - `successful` - The task exited with an exit-code of zero, indicating success.  The standard output (`t.output`) and other output files of the task are available for consumption.
    - `not successful` - The task exited with a non-zero exit code, indicating some problem detected by the task itself.  (e.g. incorrect arguments, bad input data, internal bug...)  Consult `t.exit_code` and `t.output` for more information.
- `not complete` - The task did not run at all due to some problem detected by TaskVine.  This might include missing input files,
insufficient resources, expired time limits, etc.  Consult `t.result` for a more specific error string.

The canonical way to evaluate task completion is this:

=== "Python"
    ```python
    if task.successful():
        print(f"Task {task.id} success exit_code: {task.exit_code} output: {task.output}",end="")
    elif task.completed():
        print(f"Task {task.id} failed exit_code: {task.exit_code} output: {task.output}",end="")
    else:
        print(f"Task {task.id} incomplete: {task.result}")
    ```
=== "C"
    ```C
    int id             = vine_task_get_id(t);
    int exit_code      = vine_task_get_exit_code(t);
    int result         = vine_task_get_result(t);
    const char *output = vine_task_get_stdout(t);

    if(result == VINE_RESULT_SUCCESS) {
        if(exit_code == 0) {
            printf("Task %d success exit_code: %d stdout: %s\n", id, exit_code, output);
        } else {
            printf("Task %d failed exit_code: %d stdout: %s\n", id, exit_code, output );
        }
    } else {
        printf("Task %d incomplete: %s", id, result );
    }
    ```

A more complex TaskVine program may interleave submitting and waiting for
tasks, particularly if the composition of some later tasks depends on results
from the earlier tasks.  To do this, you can manage the queue more directly.
Use `wait` to block until a single task completes,
indicating how many seconds you are willing to pause.  If a task completes
within that time limit, then `wait` will return that task object.
If no task completes within the timeout, it returns null.

=== "Python"
    ```python
    while not m.empty():
        task = m.wait(5)
        if task:
            print(f"Task {task.id} has returned!")
	else:
	    print(f"No task completed.")
    ```
=== "C"
    ```C
    while(!vine_empty(m)) {
        task = vine_wait(m,5);
	if(task) {
	    printf("Task %d has returned!\n",vine_task_get_id(t));
	} else {
	    printf("No task completed.\n");
	}
    ```

Continue submitting and waiting for tasks until all work is complete,
indicated by `empty`.

It is possible to wait for one task specifically with
either `wait_for_task_id` or wait_for_task_tag`.
As with `wait`, a value of `None` will be returned if
the desired task does not complete within the timeout:

=== "Python"
    ```python
        # Wait for one specific task to complete:	
        task = m.wait_for_task_id(1539,5)

        # Wait for any task with this tag to complete:
        task = m.wait_for_task_tag("dataset-k5",5)
    ```
=== "C"
    ```C
        /* Wait for one specific task to complete: */
        task = vine_wait_for_task_id(m,1539,5)

        /* Wait for any task with this tag to complete: */
        task = vine_wait_for_task_tag(m,"dataset-k5",5)
    ```

Note that a task should not be manipulated between `submit` and `wait`.
A task in progress could be anywhere in its lifecycle: queued at the
manager, queued at the worker, running at the worker, rescheduled
after a failure, in the completed queue, etc.  Its status and outputs
are indeterminate until it is returned from the manager.

Once a task is returned from the manager, you may freely inspect the result,
exit_code, standard output, output files, and other properties of the task.

!!! note
    The size of standard output is limited to 1 GB. Any output beyond 1 GB will be
    truncated.  If large output is expected, redirect the stdout `./my-command > my-stdout` of the
    task to a file and specify the file as an output file of the task as
    described above.

If using the C API, you must delete tasks and the manager when done with each:

=== "C"
    ```C
    vine_task_delete(t);
    vine_delete(m);
    ```

See [Advanced Task Handling](advanced-tasks) for more ways to handle tasks.

