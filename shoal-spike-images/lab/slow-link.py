"""A TCP proxy that holds each byte back and paces them, as a distant operator's link would.

Usage: slow-link.py <listen port> <target port> <one way delay in ms> <Mbit/s>
"""

import asyncio
import sys
import time


async def carry(reader, writer, delay, rate):
    """Carry one direction, each read delivered `delay` after it came and no faster than `rate`."""
    queue = asyncio.Queue(maxsize=64)

    async def deliver():
        """Write each piece once it is due."""
        while (piece := await queue.get()) is not None:
            due, data = piece
            await asyncio.sleep(max(0, due - time.monotonic()))
            writer.write(data)
            await writer.drain()
        writer.close()

    task = asyncio.create_task(deliver())
    # the time the link is next free to take a byte
    free = time.monotonic()
    while data := await reader.read(16384):
        free = max(free, time.monotonic()) + len(data) / rate
        await queue.put((free + delay, data))
    await queue.put(None)
    await task


async def main():
    """Serve until killed."""
    listen, target = int(sys.argv[1]), int(sys.argv[2])
    delay, rate = float(sys.argv[3]) / 1e3, float(sys.argv[4]) * 1e6 / 8

    async def client(reader, writer):
        """Join one client to the target."""
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", target)
        await asyncio.gather(
            carry(reader, up_writer, delay, rate),
            carry(up_reader, writer, delay, rate),
            return_exceptions=True,
        )

    server = await asyncio.start_server(client, "127.0.0.1", listen)
    await server.serve_forever()


asyncio.run(main())
