import time
import threading
import asyncio


def sync_task(n):
    print(f"[SYNC] задача {n} началась")
    time.sleep(2)
    print(f"[SYNC] задача {n} завершилась")

def run_sync():
    start = time.time()
    for i in range(3):
        sync_task(i)
    print(f"[SYNC] время выполнения: {time.time() - start:.2f}  sek\n")


def thread_task(n):
    print(f"[THREAD] задача {n} началась")
    time.sleep(2)
    print(f"[THREAD] задача {n} завершилась")

def run_threads():
    start = time.time()
    threads = []
    for i in range(3):
        t = threading.Thread(target=thread_task, args=(i,))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    print(f"[THREAD] Время выполнения: {time.time() - start:.2f} sek\n")


async def async_task(n):
    print(f"[ASYNC] задача {n} началась")
    time.sleep(2)
    print(f"[ASYNC] задача {n} завершилась")

async def run_async():
    start = time.time()
    await asyncio.gather(async_task(0),
    async_task(1), async_task(2))
    print(f"[ASYNC] время выполнения: {time.time() - start:.2f} sek\n")


if __name__ == "__main__":
    # print("Синхронно")
    # run_sync

    # print("Потоки")
    # run_threads()

    print("Асинхронно")
    asyncio.run(run_async())