"""Tests for the proxy that adds a network delay to benchmarks."""

import asyncio
import time

from benchmarks.delay_proxy import forward


def test_delay_is_added_once_and_data_stays_in_order():
  received = []

  class Writer:
    def write(self, data):
      received.append((time.monotonic(), data))

    async def drain(self):
      return None

    def close(self):
      return None

  async def run():
    reader = asyncio.StreamReader()
    forwarding = asyncio.create_task(forward(reader, Writer(), 0.05))
    started_at = time.monotonic()
    for data in (b"one", b"two", b"three"):
      reader.feed_data(data)
      await asyncio.sleep(0.01)
    reader.feed_eof()
    await forwarding
    return started_at

  started_at = asyncio.run(run())

  assert b"".join(data for _at, data in received) == b"onetwothree"
  assert received[0][0] - started_at >= 0.05
  # three delays in a row would take at least 0.15 seconds
  assert received[-1][0] - started_at < 0.12
