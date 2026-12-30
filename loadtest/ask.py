"""Asks questions at a steady rate from inside the cluster, and prints how many got an answer."""

import asyncio
import errno
import sys
from collections import Counter

import aiohttp

name, rate, seconds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
QUESTION = {"model": "demo", "stream": True, "messages": []}


async def ask(http: aiohttp.ClientSession) -> str:
    try:
        async with http.post("http://gateway/v1/chat/completions", json=QUESTION) as response:
            body = await response.read()
        return "answered" if body.endswith(b"[DONE]\n\n") else f"status {response.status}"
    except aiohttp.ClientPayloadError:
        return "cut off"
    except aiohttp.ClientOSError as error:
        return errno.errorcode.get(error.errno, str(error))
    except aiohttp.ServerDisconnectedError:
        return "disconnected"


async def main() -> None:
    connector, timeout = aiohttp.TCPConnector(limit=0), aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as http:
        people = []
        start = asyncio.get_running_loop().time()
        for number in range(rate * seconds):
            await asyncio.sleep(start + number / rate - asyncio.get_running_loop().time())
            people.append(asyncio.create_task(ask(http)))
        seen = Counter(await asyncio.gather(*people))
    answered, cut_off = seen.pop("answered", 0), seen.pop("cut off", 0)
    why = ", ".join(f"{count} {reason}" for reason, count in seen.items())
    print(
        f"{name:14}{len(people):>7}{answered / len(people):>10.1%}{cut_off:>9}"
        f"{seen.total():>13}  {why}"
    )


asyncio.run(main())
