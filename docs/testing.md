# How to test your tasks

This guide shows how to test code that enqueues tasks. You do not need a running worker.

## Test what a task does

Call the task's function directly. Nothing is enqueued:

```python
from myapp.tasks import add


def test_add():
  assert add.call(3, 7) == 10
```

## Test code that enqueues a task

Run your code, then call `run_pending_jobs()`. It runs every ready job in the test's own thread:

```python
from django.core import mail
from django.test import TestCase
from dj_queue.testing import run_pending_jobs

from myapp.services import register_user


class RegisterUserTests(TestCase):
  def test_sends_a_welcome_email(self):
    register_user("ada@example.com")

    run_pending_jobs()

    self.assertEqual(mail.outbox[0].to, ["ada@example.com"])
```

The jobs use the same database transaction as your test, so `TestCase` rolls everything back. In pytest, use the function in any test that has database access.

If a job fails, `run_pending_jobs()` raises its exception, and your test shows the real traceback.

## Test code that enqueues on commit

A `TestCase` never commits, so work that waits for a commit does not run by itself. Wrap your code in `captureOnCommitCallbacks`:

```python
with self.captureOnCommitCallbacks(execute=True):
  register_user("ada@example.com")

run_pending_jobs()
```

You need this for `enqueue_on_commit()` and for receivers of the `task_enqueued` signal.

## Test a task that fails

Pass `raise_errors=False` and look at the results. You get one for each attempt:

```python
from django.tasks import TaskResultStatus

(result,) = run_pending_jobs(raise_errors=False)

assert result.status == TaskResultStatus.FAILED
assert "account is closed" in result.errors[0].traceback
```

## Test retries

A retry runs only when it is due. Move the clock forward between two calls. This example uses the [time-machine](https://pypi.org/project/time-machine/) package:

```python
from datetime import timedelta

import time_machine
from django.utils import timezone

sync_account.enqueue(42)
(first,) = run_pending_jobs()
assert first.status == TaskResultStatus.READY

with time_machine.travel(timezone.now() + timedelta(hours=1)):
  (second,) = run_pending_jobs()

assert second.attempts == 2
```

You can test tasks with `run_after` in the same way.

## Test one queue

Pass `queues` to run only the jobs of some queues:

```python
run_pending_jobs(queues=["mail"])
```
