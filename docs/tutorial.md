# Tutorial: your first background tasks

In this tutorial you build a small Django project that runs work in the background. You will run a task, see one fail and retry, and put one on a schedule. You need Python 3.12 or later. The project uses SQLite, so you need no other services.

## Create the project

Make a folder with a virtual environment, and install Django and `dj_queue`:

```bash
mkdir queue-tutorial
cd queue-tutorial
python -m venv .venv
source .venv/bin/activate
pip install dj-queue
django-admin startproject mysite .
python manage.py startapp greetings
```

Open `mysite/settings.py`. Add both apps to `INSTALLED_APPS`:

```python
INSTALLED_APPS = [
  "dj_queue",
  "greetings",
  # keep the apps that are already here
]
```

At the end of the same file, tell Django to send tasks to `dj_queue`:

```python
TASKS = {
  "default": {
    "BACKEND": "dj_queue.backend.DjQueueBackend",
  },
}
```

Create the database tables:

```bash
python manage.py migrate
```

## Run a task in the background

Create `greetings/tasks.py`:

```python
from django.tasks import task


@task
def greet(name):
  print(f"Hello, {name}!")
  return len(name)
```

Start a worker, and leave it running:

```bash
python manage.py dj_queue --dev
```

It prints one line that names what it started, such as `1 worker, 1 dispatcher, 1 scheduler`.

Open a second terminal in the same folder. Activate the virtual environment, and open a Django shell:

```bash
source .venv/bin/activate
python manage.py shell
```

Enqueue the task:

```python
from greetings.tasks import greet

result = greet.enqueue("Ada")
```

Look at the first terminal. The worker prints `Hello, Ada!`, and the state of the task changes from `RUNNING` to `SUCCESSFUL`.

Back in the shell, ask for the result:

```python
result.refresh()
result.status
result.return_value
```

The status is `SUCCESSFUL`, and the return value is `3`.

## See a task fail and retry

Add a task to `greetings/tasks.py` that fails the first time it runs:

```python
from django.tasks import task
from dj_queue.api import retry


@task
def greet(name):
  print(f"Hello, {name}!")
  return len(name)


@task(takes_context=True)
@retry(max_attempts=3, backoff=2)
def greet_later(context, name):
  if context.attempt == 1:
    raise ConnectionError("nobody answered")
  print(f"Hello again, {name}!")
```

Save the file. The worker notices the change and restarts by itself.

Close the shell with `exit()`, open it again so that it loads the new task, and enqueue it:

```python
from greetings.tasks import greet_later

greet_later.enqueue("Grace")
```

The worker prints the traceback of the `ConnectionError`. The state is `READY`, because another attempt follows. A moment later the second attempt prints `Hello again, Grace!`.

## Put a task on a schedule

Change `TASKS` in `mysite/settings.py`:

```python
TASKS = {
  "default": {
    "BACKEND": "dj_queue.backend.DjQueueBackend",
    "OPTIONS": {
      "recurring": {
        "greet_every_minute": {
          "task_path": "greetings.tasks.greet",
          "schedule": "every minute",
          "args": ["everyone"],
        },
      },
    },
  },
}
```

Save the file, and wait. At the start of the next minute the worker prints `Hello, everyone!`, and it does so every minute after that.

## Look at the queue

Create an administrator, and start the web server in the second terminal:

```bash
python manage.py createsuperuser
python manage.py runserver
```

Open <http://127.0.0.1:8000/admin/dj_queue/dashboard/> and sign in. You see your queue, the running processes, and the schedule. Select the `default` queue to see each job that ran.

You now have a project that runs tasks in the background, retries them, and runs them on a schedule. Press Control-C in each terminal to stop.

Next, read how to [test your tasks](testing.md) and how to [deploy to production](deploy.md). The [README](../README.md) describes every option.
