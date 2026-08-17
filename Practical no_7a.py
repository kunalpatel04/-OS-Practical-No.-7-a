import random
import threading
import time

NAME = "Kunal Patel"
ROLL_NO = "S-101"

BUFFER_SIZE = 5
NUM_PRODUCERS = 2
NUM_CONSUMERS = 2
ITEMS_PER_THREAD = 5

buffer = [None] * BUFFER_SIZE
in_idx = 0
out_idx = 0

empty = threading.Semaphore(BUFFER_SIZE)
full = threading.Semaphore(0)
mutex = threading.Lock()


def producer(p_id):
    global in_idx
    for _ in range(ITEMS_PER_THREAD):
        item = random.randint(10, 99)

        empty.acquire()
        with mutex:
            buffer[in_idx] = item
            print(
                f"[{NAME} | {ROLL_NO}] Producer {p_id} -> Enqueued {item} at index [{in_idx}]"
            )
            in_idx = (in_idx + 1) % BUFFER_SIZE
        full.release()

        time.sleep(1)


def consumer(c_id):
    global out_idx
    for _ in range(ITEMS_PER_THREAD):
        full.acquire()
        with mutex:
            item = buffer[out_idx]
            print(
                f"[{NAME} | {ROLL_NO}]   Consumer {c_id} -> Dequeued {item} from index [{out_idx}]"
            )
            out_idx = (out_idx + 1) % BUFFER_SIZE
        empty.release()

        time.sleep(1.5)


print(
    f"Process Synchronization - Bounded Buffer Simulation: {NAME} (Roll No: {ROLL_NO})\n"
    + "=" * 70
)

producers = [
    threading.Thread(target=producer, args=(i + 1,)) for i in range(NUM_PRODUCERS)
]
consumers = [
    threading.Thread(target=consumer, args=(i + 1,)) for i in range(NUM_CONSUMERS)
]

for p in producers:
    p.start()
for c in consumers:
    c.start()
for p in producers:
    p.join()
for c in consumers:
    c.join()
