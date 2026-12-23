"""Forwards a TCP port with an added delay, to stand in for a database that is not local."""

import argparse
import asyncio


async def forward(reader, writer, delay):
  loop = asyncio.get_running_loop()
  queue = asyncio.Queue()

  async def deliver():
    while (item := await queue.get()) is not None:
      due, data = item
      # later data waits only for the rest of its own delay, so throughput is not limited
      await asyncio.sleep(max(due - loop.time(), 0))
      writer.write(data)
      await writer.drain()

  delivery = asyncio.create_task(deliver())
  try:
    while data := await reader.read(65536):
      queue.put_nowait((loop.time() + delay, data))
  except ConnectionError:
    pass
  queue.put_nowait(None)
  try:
    await delivery
    writer.close()
  except ConnectionError:
    pass


async def serve(host, port, round_trip_ms):
  delay = round_trip_ms / 2 / 1000

  async def connect(client_reader, client_writer):
    server_reader, server_writer = await asyncio.open_connection(host, port)
    await asyncio.gather(
      forward(client_reader, server_writer, delay),
      forward(server_reader, client_writer, delay),
    )

  server = await asyncio.start_server(connect, "127.0.0.1", 0)
  print(server.sockets[0].getsockname()[1], flush=True)
  async with server:
    await server.serve_forever()


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("host")
  parser.add_argument("port", type=int)
  parser.add_argument("round_trip_ms", type=float)
  args = parser.parse_args()
  try:
    asyncio.run(serve(args.host, args.port, args.round_trip_ms))
  except KeyboardInterrupt:
    pass


if __name__ == "__main__":
  main()
