"""A worker that runs its jobs as coroutines on one event loop."""

import asyncio
import threading
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextvars import ContextVar
from functools import partial

from asgiref.sync import ThreadSensitiveContext, sync_to_async
from django.db import connections

from dj_queue.config import COROUTINE_DATABASE_THREADS
from dj_queue.db import database_capabilities, keep_connection_open
from dj_queue.operations.execution import aexecute_claimed_job
from dj_queue.runtime.base import app_executor
from dj_queue.runtime.pool import close_thread_connections
from dj_queue.runtime.worker import Worker

# the asyncio tasks that the current job has started, inherited by the tasks that those start
_job_tasks = ContextVar("dj_queue_job_tasks", default=None)


class CoroutinePool:
  """Runs coroutine functions on its own event loop, with the interface of WorkerPool.

  Django refuses database work on a thread that runs an event loop. The pool therefore resolves
  every future in a database thread, where the callbacks of the worker can use the database.
  """

  def __init__(self, max_workers, *, wake_up, database_alias):
    self.max_workers = max_workers
    self._wake_up = wake_up
    self._lock = threading.Lock()
    self._futures = set()
    self._tasks = set()
    self._in_flight = 0
    self._closing = False
    self._stop_when_drained = False
    self._abandoned = False
    self._cleaned_up = threading.Event()
    self._on_drained = None
    self._loop = asyncio.new_event_loop()
    self._loop.set_task_factory(_create_task)
    self._loop_thread = None
    # more threads would only wait for each other where the database takes one writer at a time
    one_writer = database_capabilities(database_alias).uses_serialized_writes
    self._database_threads = 1 if one_writer else COROUTINE_DATABASE_THREADS
    self._database = ThreadPoolExecutor(
      max_workers=self._database_threads,
      thread_name_prefix="dj-queue-database",
      initializer=keep_connection_open,
      initargs=(database_alias,),
    )

  @property
  def idle_capacity(self):
    return max(0, self.max_workers - self.in_flight)

  @property
  def in_flight(self):
    with self._lock:
      return self._in_flight

  def submit(self, fn, *args):
    future = Future()
    with self._lock:
      if self._closing:
        raise RuntimeError("worker pool is shutting down")
      if self._loop_thread is None:
        self._loop_thread = threading.Thread(
          target=self._run_loop, daemon=True, name="dj-queue-coroutines"
        )
        self._loop_thread.start()
      self._in_flight += 1
      self._futures.add(future)
    future.add_done_callback(self._complete)
    self._loop.call_soon_threadsafe(self._start, future, fn, args)
    return future

  async def run_sync(self, fn, *args):
    """Run a function in a thread that may use the database."""
    return await self._loop.run_in_executor(self._database, partial(_in_app_executor, fn, *args))

  async def call_task(self, task, args, kwargs):
    """Run a task the way Django runs an async view."""
    children = set()
    _job_tasks.set(children)
    # synchronous code gets a thread and connections of its own
    async with ThreadSensitiveContext():
      try:
        return await task.acall(*args, **kwargs)
      finally:
        # a child left running could overlap the next attempt of the same job
        # and a cancelled child can start another one while it cleans up
        while children:
          for child in children:
            child.cancel()
          await asyncio.gather(*children, return_exceptions=True)
        await sync_to_async(connections.close_all)()

  def shutdown(self, timeout, *, on_drained=None):
    with self._lock:
      self._closing = True
      self._on_drained = on_drained
      futures = list(self._futures)
    _, not_done = wait(futures, timeout=timeout)
    if not_done:
      with self._lock:
        self._stop_when_drained = self._in_flight > 0
      if self._stop_when_drained:
        return False
    close_thread_connections(self._database, self._database_threads)
    # joining the database threads waits for callbacks that still run
    self._database.shutdown(wait=True)
    self._stop_loop()
    if self._loop_thread is not None:
      self._loop_thread.join()
    self._cleaned_up.set()
    return True

  def wait_until_drained(self):
    """Wait for jobs that outlived shutdown, whose event loop would die with the process."""
    self._cleaned_up.wait()

  def _start(self, future, fn, args):
    # from here on the job counts as started, and the worker can no longer cancel it
    if not future.set_running_or_notify_cancel():
      return
    task = self._loop.create_task(self._run(future, fn, args))
    self._tasks.add(task)
    task.add_done_callback(self._tasks.discard)

  async def _run(self, future, fn, args):
    try:
      result = await fn(*args)
    except BaseException as error:
      resolve = partial(future.set_exception, error)
    else:
      resolve = partial(future.set_result, result)
    self._database.submit(self._resolve, resolve)

  def _resolve(self, resolve):
    _in_app_executor(resolve)
    if self._abandoned:
      connections.close_all()
      self._cleaned_up.set()

  def _complete(self, future):
    with self._lock:
      self._futures.discard(future)
      self._in_flight -= 1
      drained = self._in_flight == 0
      callback = self._on_drained if drained else None
      stop = drained and self._stop_when_drained
    if callback is not None:
      callback()
    if stop:
      # shutdown gave up waiting, so the last job cleans up from the thread it ends in
      self._abandoned = True
      close_thread_connections(self._database, self._database_threads - 1)
      self._stop_loop()
      self._database.shutdown(wait=False)
    self._wake_up()

  def _run_loop(self):
    asyncio.set_event_loop(self._loop)
    while True:
      try:
        self._loop.run_forever()
        break
      except (SystemExit, KeyboardInterrupt):
        # asyncio also raises these here when a child task exits, after giving them to its parent
        continue
    self._loop.run_until_complete(self._loop.shutdown_asyncgens())
    self._loop.close()

  def _stop_loop(self):
    if self._loop_thread is None:
      self._loop.close()
    else:
      self._loop.call_soon_threadsafe(self._loop.stop)


class CoroutineWorker(Worker):
  def process_metadata(self):
    return {
      "queues": list(self.config.queues),
      "coroutines": self.config.coroutines,
      "polling_interval": self.config.polling_interval,
    }

  def _build_pool(self):
    return CoroutinePool(
      self.config.coroutines,
      wake_up=self.sleeper.wake_up,
      database_alias=self.backend_config.database_alias,
    )

  def _claim_limit(self, idle_capacity):
    # every claimed job starts at once, so none waits here while another worker is idle
    return idle_capacity

  async def _execute_job(self, claimed_job):
    return await aexecute_claimed_job(
      claimed_job,
      config=self.backend_config,
      call_task=self.pool.call_task,
      run_sync=self.pool.run_sync,
    )


def _create_task(loop, coroutine, **kwargs):
  task = asyncio.Task(coroutine, loop=loop, **kwargs)
  children = _job_tasks.get()
  if children is not None:
    children.add(task)
    task.add_done_callback(children.discard)
  return task


def _in_app_executor(fn, *args):
  with app_executor():
    return fn(*args)
