#! /usr/bin/env python3

# Test that Manager(auto_password=True) requires workers to present a
# generated password, and that a Factory passes the manager's password along.

import os
import stat
import subprocess
import sys
import time

import ndcctools.taskvine as vine


def run_one_task(m, seconds):
    task_id = m.submit(vine.Task("echo hello"))
    deadline = time.time() + seconds
    while time.time() < deadline:
        t = m.wait(1)
        # Skip tasks cancelled earlier in the test.
        if t and t.id == task_id:
            return t.successful() and t.output.strip() == "hello"
    return False


# 1. auto_password: a private password file is created, enforced, given to the
#    factory's workers, and removed with the manager.
with vine.Manager(port=0, auto_password=True) as m:
    path = m._password_file
    assert path and os.path.exists(path), "auto_password did not create a password file"
    assert os.path.dirname(path) == m.staging_directory
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600, "password file is not private"
    assert len(open(path).read()) >= 32

    # A worker without the password must be turned away.
    worker = subprocess.Popen(
        ["vine_worker", "localhost", str(m.port), "--timeout", "15"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    m.submit(vine.Task("echo should-not-run"))
    t = None
    deadline = time.time() + 6
    while time.time() < deadline and not t:
        t = m.wait(1)
    worker.kill()
    stderr = worker.communicate()[1]
    assert t is None, "a worker without the password ran a task"
    assert "requires a password" in stderr, f"unexpected worker error: {stderr!r}"
    m.cancel_all()

    # Workers started by the factory get the password.
    with vine.Factory(manager=m, batch_type="local", workers=1):
        assert run_one_task(m, 60), "factory worker did not run the task with auto_password"

assert not os.path.exists(path), "password file was not removed with the manager"
print("auto_password: ok")

# 2. A password set as a string is passed along by the factory as well.
with vine.Manager(port=0) as m:
    m.set_password("a password given as a string")
    with vine.Factory(manager=m, batch_type="local", workers=1):
        assert run_one_task(m, 60), "factory worker did not run the task with set_password"
print("set_password: ok")

# 3. A password given to the factory explicitly takes precedence.
with vine.Manager(port=0, auto_password=True) as m:
    wrong = os.path.join(m.staging_directory, "wrong.password")
    with open(wrong, "w") as f:
        f.write("not the manager's password")
    with vine.Factory(manager=m, batch_type="local", workers=1, password=wrong):
        assert not run_one_task(m, 6), "explicit factory password was ignored"
    m.cancel_all()
print("explicit factory password: ok")

sys.exit(0)