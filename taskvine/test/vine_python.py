#! /usr/bin/env python

# taskvine python binding tests
# tests for missing/recursive inputs/outputs.

import argparse
import atexit
import sys
import tempfile
import os
import os.path as path
import shutil
import stat
import time

import ndcctools.taskvine as vine

test_dir = tempfile.mkdtemp(prefix="vine.test", dir=".")
input_name = "input.file"
exec_name = "cat"

error = False


def cleanup():
    shutil.rmtree(test_dir)


atexit.register(cleanup)


def report_task(task, expected_result, expected_exit_code, expected_outputs=None):
    global error
    if not task:
        error = True
        print("\nTask did not complete in expected time.")
    else:
        print(f"\nTest: {t.tag}")
        print("Task '{command}' report:".format(command=task.command))
        print("result: {r}".format(r=task.result))
        print("exit code: {exit_code}".format(exit_code=task.exit_code))
        if task.output:
            print("stderr:\n+++\n{stderr}---".format(stderr=task.output.encode("ascii", "replace")))
        if task.result != expected_result:
            error = True
            print("Should have finished with result '{result}', but got '{real}'.".format(result=expected_result, real=task.result))
        elif task.exit_code != expected_exit_code:
            error = True
            print("Should have finished with exit_code {expected_exit_code}, but got {real}.".format(expected_exit_code=str(expected_exit_code), real=str(task.exit_code)))
        elif expected_outputs:
            for out in expected_outputs:
                if not path.isfile(out):
                    error = True
                    print("Should have created file {output} but did not.".format(output=out))
        else:
            print("Completed as expected.")


output_count = 0


def next_output_name():
    global output_count
    output_count += 1
    return "output_file." + str(output_count)


if __name__ == "__main__":
    parser = argparse.ArgumentParser("Test for taskvine python bindings.")
    parser.add_argument("port_file", help="File to write the port the queue is using.")
    parser.add_argument("--ssl_key", default=None, help="SSL key in pem format.")
    parser.add_argument("--ssl_cert", default=None, help="SSL certificate in pem format.")

    args = parser.parse_args()

    with open(path.join(test_dir, input_name), "w") as f:
        f.write("hello world\n")

    shutil.copyfile("/bin/cat", path.join(test_dir, exec_name))
    os.chmod(path.join(test_dir, exec_name), stat.S_IRWXU)

    q = vine.Manager(port=0, ssl=(args.ssl_key, args.ssl_cert))
    q.tune("transient-error-interval", 1)

    exec_file = q.declare_file(path.join(test_dir, exec_name), cache=True)
    input_file = q.declare_file(path.join(test_dir, input_name), cache=True)

    with open(args.port_file, "w") as f:
        print("Writing port {port} to file {file}".format(port=q.port, file=args.port_file))
        f.write(str(q.port))


    worker_cores = 12
    workers = vine.Factory("local", manager=q)
    workers.max_workers = 1
    workers.min_workers = 1
    workers.cores = worker_cores
    with workers:
        tasks = []
        # simple task
        # define a task, sending stderr to console, and stdout to output
        output_name_t1 = next_output_name()
        t1 = vine.Task(f"./{exec_name} {input_name} 2>&1 > {output_name_t1}")
        t1.set_cores(1)
        t1.set_tag("test-simple-task")
        t1.add_input(exec_file, exec_name)
        t1.add_input(input_file, input_name)
        output_file_t1 = q.declare_file(path.join(test_dir, output_name_t1), cache=False)
        t1.add_output(output_file_t1, output_name_t1)
        tasks.append(t1)


        # same simple task, but now we send the directory as an input
        output_name_t2 = next_output_name()
        t2 = vine.Task(f"cd my_dir && ./{exec_name} {input_name} 2>&1 > {output_name_t2}")
        t2.set_cores(1)
        t2.set_tag("test-simple-task-dir")
        in_dir = q.declare_file(test_dir, cache=True)
        t2.add_input(exec_file, exec_name)
        t2.add_input(in_dir, "my_dir")
        output_file_t2 = q.declare_file(path.join(test_dir, output_name_t2), cache=False)
        t2.add_output(output_file_t2, path.join("my_dir", output_name_t2))
        tasks.append(t2)


        # same thing, but this time symlink the input directory.
        output_name_t3 = next_output_name()
        t3 = vine.Task(f"cd my_dir && ./{exec_name} {input_name} 2>&1 > {output_name_t3}")
        t3.set_cores(1)
        t3.set_tag("test-simple-task-symlink")
        in_dir = q.declare_file(test_dir, cache=True)
        t3.add_input(exec_file, exec_name)
        t3.add_input(in_dir, "my_dir", mount_symlink=True)
        output_file_t3 = q.declare_file(path.join(test_dir, output_name_t3), cache=False)
        t3.add_output(output_file_t3, path.join("my_dir", output_name_t3))
        tasks.append(t3)


        # we bring back the outputs from a directory:
        output_name_t4 = next_output_name()
        t4 = vine.Task(f"mkdir outs && ./{exec_name} {input_name} 2>&1 > outs/{output_name_t4}")
        t4.set_cores(1)
        t4.set_tag("test-simple-task-dir-out")
        t4.add_input(exec_file, exec_name)
        t4.add_input(input_file, input_name)
        outs = q.declare_file(path.join(test_dir, "outs"), cache=False)
        t4.add_output(outs, "outs")
        tasks.append(t4)


        # Execute a task that only communicates through buffers:
        inbuf = q.declare_buffer(bytes("This is only a test!", "utf-8"))
        outbuf1 = q.declare_buffer()
        outbuf2 = q.declare_buffer()

        t5 = vine.Task("cp input.txt output1.txt && cp input.txt output2.txt")
        t5.set_cores(1)
        t5.set_tag("test-buffer-comms")
        t5.add_input(inbuf, "input.txt")
        t5.add_output(outbuf1, "output1.txt")
        t5.add_output(outbuf2, "output2.txt")
        tasks.append(t5)

        # should fail because the 'executable' cannot be executed:
        t6 = vine.Task(f"./{input_name}".format(input=input_name))
        t6.set_cores(1)
        t6.set_tag("test-exec-fail")
        t6.add_input(input_file, input_name)
        tasks.append(t6)


        # should fail because the 'executable' cannot be found:
        t7 = vine.Task("./notacommand")
        t7.set_cores(1)
        t7.set_tag("test-missing-exec")
        tasks.append(t7)


        # should fail because an input file does not exists:
        t8 = vine.Task("./notacommand")
        t8.set_cores(1)
        t8.set_tag("test-missing-input")
        t8.add_input(q.declare_file("notacommand"), "notacommand")
        tasks.append(t8)

        # should fail because an output file was not created:
        output_name = next_output_name()
        t9 = vine.Task(f"./{exec_name} {input_name} 2>&1")
        t9.set_cores(1)
        t9.set_tag("test-missing-output")
        t9.add_input(exec_file, exec_name)
        t9.add_input(input_file, input_name)
        output_file = q.declare_file(path.join(test_dir, output_name), cache=False)
        t9.add_output(output_file, output_name)
        tasks.append(t9)


        # should succeed in the alloted time
        t10 = vine.Task("/bin/sleep 1")
        t10.set_cores(1)
        t10.set_tag("test-time-early-complete")
        t10.set_time_max(10)
        tasks.append(t10)


        # should fail in the alloted time
        t11 = vine.Task("/bin/sleep 100")
        t11.set_cores(1)
        t11.set_tag("test-time-max")
        t11.set_time_max(1)
        tasks.append(t11)


        # should run in the alloted absolute time
        t12 = vine.Task("/bin/sleep 1")
        t12.set_cores(1)
        t12.set_tag("test-time-end-success")
        tasks.append(t12)


        # should fail in the alloted absolute time
        t13 = vine.Task("/bin/sleep 10")
        t13.set_cores(1)
        t13.set_tag("test-time-end-fail")
        tasks.append(t13)


        # Pull down data from a url and unpack it via a minitask.
        # Note that we use a local file url of a small tarball to test the mechanism without placing a load on the network.
        f = q.declare_untar(q.declare_url("file://{}/dummy.tar.gz".format(os.getcwd())))
        t14 = vine.Task("ls -lR cctools | wc -l")
        t14.set_cores(1)
        t14.set_tag("test-url-unpack")
        t14.add_input(f, "cctools")
        tasks.append(t14)


        # Create an explicit minitask description to run curl
        minitask = vine.Task("curl https://www.nd.edu -o output")
        infile = q.declare_minitask(minitask,"output")
        infile.set_mode(0o600)

        # Now generate an input file from a shell command:
        t15 = vine.Task("wc -l infile")
        t15.set_cores(1)
        t15.set_tag("test-curl-minitask")
        t15.add_input(infile, "infile")
        tasks.append(t15)


        # second time should have it cached (though we can't tell from here)
        t16 = vine.Task("wc -l infile")
        t16.set_cores(1)
        t16.set_tag("test-curl-minitask-cached")
        t16.add_input(infile, "infile")
        tasks.append(t16)


        # Now generate an input file from a shell command:
        t17 = vine.Task("wc -l infile")
        t17.set_cores(1)
        t17.set_tag("test-input-shell-cmd")
        url = q.declare_url("https://www.nd.edu", cache=True)
        t17.add_input(url, "infile")
        tasks.append(t17)


        # second time should have it cached (though we can't tell from here)
        t18 = vine.Task("wc -l infile")
        t18.set_cores(1)
        t18.set_tag("test-input-shell-cmd-cached")
        t18.add_input(url, "infile")
        tasks.append(t18)


        # generate an invalid remote input file, should get an input missing error.
        t19 = vine.Task("wc -l infile_for_forsaken")
        t19.set_cores(1)
        t19.set_tag("test-invalid-remote-file")
        t19.set_max_forsaken(1)
        url = q.declare_url("https://pretty-sure-this-is-not-a-valid-url.com")
        t19.add_input(url, "infile_for_forsaken")
        tasks.append(t19)


        # create a temporary output file, and then fetch its contents manually.
        t20 = vine.Task("echo howdy > output")
        t20.set_cores(1)
        t20.set_tag("test-temp-file-howdy")
        temp = q.declare_temp()
        t20.add_output(temp,"output")
        tasks.append(t20)


        for t in tasks:
            if t.tag == "test-time-end-success":
                t.set_time_end((time.time() + 5) * 1e6)
            elif t.tag == "test-time-end-fail":
                t.set_time_end((time.time() + 2) * 1e6)
            q.submit(t)

        tasks_completed = 0
        while not q.empty():
            t = q.wait(5)
            if t:
                match t.tag:
                    case "test-simple-task":
                        tasks_completed += 1
                        report_task(t, "success", 0, [path.join(test_dir, output_name_t1)])

                    case "test-simple-task-dir":
                        tasks_completed += 1
                        report_task(t, "success", 0, [path.join(test_dir, output_name_t2)])

                    case "test-simple-task-symlink":
                        tasks_completed += 1
                        report_task(t, "success", 0, [path.join(test_dir, output_name_t3)])

                    case "test-simple-task-dir-out":
                        tasks_completed += 1
                        report_task(t, "success", 0, [path.join(test_dir, "outs", output_name_t4)])

                    case "test-buffer-comms":
                        tasks_completed += 1
                        report_task(t, "success", 0)
                        if outbuf1.contents() != inbuf.contents() or outbuf2.contents() != inbuf.contents():
                            print("incorrect output:\nout1: {}\nout2: {}\n".format(outbuf1.contents(), outbuf2.contents()))
                            sys.exit(1)
                        else:
                            print("buffer outputs match: {}".format(inbuf.contents()))

                    case "test-exec-fail":
                        tasks_completed += 1
                        report_task(t, "success", 126)

                    case "test-missing-exec":
                        tasks_completed += 1
                        report_task(t, "success", 127)

                    case "test-missing-input":
                        tasks_completed += 1
                        report_task(t, "input missing", -1)

                    case "test-missing-output":
                        tasks_completed += 1
                        report_task(t, "output missing", 0)

                    case "test-time-early-complete":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-time-max":
                        tasks_completed += 1
                        report_task(t, "max wall time", 9)

                    case "test-time-end-success":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-time-end-fail":
                        tasks_completed += 1
                        report_task(t, "max end time", 9)

                    case "test-url-unpack":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-curl-minitask":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-curl-minitask-cached":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-input-shell-cmd":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-input-shell-cmd-cached":
                        tasks_completed += 1
                        report_task(t, "success", 0)

                    case "test-invalid-remote-file":
                        tasks_completed += 1
                        report_task(t, "forsaken", -1)

                    case "test-temp-file-howdy":
                        tasks_completed += 1
                        report_task(t, "success", 0)
                        got_file = False
                        for i in range(3):
                            data = q.fetch_file(temp)
                            if data == "howdy\n":
                                print("correct data returned from temp file")
                                got_file = True
                                break
                            else:
                                print("INCORRECT data returned from temp file: {}".format(data))
                                print("Trying again...")
                                time.sleep(1)
                        if not got_file:
                            error = True

                        if error:
                            sys.exit(1)
                    case _:
                        print("Unrecognized test case...")
                        sys.exit(11)

        assert tasks_completed == len(tasks)
    sys.exit(0)
# vim: set sts=4 sw=4 ts=4 expandtab ft=python:
