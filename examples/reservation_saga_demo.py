from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from enum import StrEnum


class Status(StrEnum):
    PENDING = "PENDING"
    RESERVED = "RESERVED"
    VERIFYING = "VERIFYING"
    EXPIRING = "EXPIRING"
    VERIFIED = "VERIFIED"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"


@dataclass
class Stock:
    total: int
    locked: int = 0
    sold: int = 0

    @property
    def available(self) -> int:
        return self.total - self.locked - self.sold


@dataclass
class Order:
    id: int
    request_id: str
    user_id: int
    status: Status
    code: str | None = None
    expire_at: float | None = None


class StoreReservationDemo:
    def __init__(self, total_stock: int) -> None:
        self.lock = threading.RLock()
        self.stock = Stock(total=total_stock)
        self.orders: dict[int, Order] = {}
        self.request_index: dict[str, int] = {}
        self.code_index: dict[str, int] = {}
        self.next_id = 1

    def reserve(self, request_id: str, user_id: int, ttl: float = 2.0, fail_after_lock: bool = False) -> Order:
        with self.lock:
            if request_id in self.request_index:
                return self.orders[self.request_index[request_id]]
            order = Order(self.next_id, request_id, user_id, Status.PENDING)
            self.next_id += 1
            self.orders[order.id] = order
            self.request_index[request_id] = order.id

            # Inventory local transaction: the anti-oversell boundary.
            if self.stock.available <= 0:
                order.status = Status.FAILED
                return order
            self.stock.locked += 1

            if fail_after_lock:
                # Saga compensation: T2 succeeded, T3 failed, so run C2.
                self.stock.locked -= 1
                order.status = Status.FAILED
                return order

            order.status = Status.RESERVED
            order.code = f"RC-{order.id:06d}"
            order.expire_at = time.time() + ttl
            self.code_index[order.code] = order.id
            return order

    def verify(self, code: str) -> Order | None:
        with self.lock:
            order_id = self.code_index.get(code)
            if order_id is None:
                return None
            order = self.orders[order_id]
            if order.status == Status.VERIFIED:
                return order
            if order.status != Status.RESERVED:
                return order

            order.status = Status.VERIFYING
            self.stock.locked -= 1
            self.stock.sold += 1
            order.status = Status.VERIFIED
            return order

    def expire(self, order_id: int, force: bool = False) -> Order:
        with self.lock:
            order = self.orders[order_id]
            if order.status != Status.RESERVED:
                return order
            if not force and order.expire_at and time.time() < order.expire_at:
                return order

            order.status = Status.EXPIRING
            self.stock.locked -= 1
            order.status = Status.EXPIRED
            return order

    def snapshot(self, title: str) -> None:
        print(f"\n== {title} ==")
        print(f"stock total={self.stock.total} locked={self.stock.locked} sold={self.stock.sold} available={self.stock.available}")
        for order in self.orders.values():
            print(f"order id={order.id} user={order.user_id} status={order.status} code={order.code}")


def demo_timeout_release() -> None:
    app = StoreReservationDemo(total_stock=1)
    order = app.reserve("req-timeout", user_id=1, ttl=0.1)
    app.snapshot("reserved")
    time.sleep(0.15)
    app.expire(order.id)
    app.snapshot("timeout released")


def demo_duplicate_verify() -> None:
    app = StoreReservationDemo(total_stock=1)
    order = app.reserve("req-verify", user_id=2)
    app.verify(order.code or "")
    app.verify(order.code or "")
    app.snapshot("duplicate verify")


def demo_no_oversell() -> None:
    app = StoreReservationDemo(total_stock=1)
    barrier = threading.Barrier(5)

    def worker(i: int) -> None:
        barrier.wait()
        app.reserve(f"req-{i}", user_id=i)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    app.snapshot("five users compete for one stock")


def demo_saga_compensation() -> None:
    app = StoreReservationDemo(total_stock=1)
    app.reserve("req-fail", user_id=3, fail_after_lock=True)
    app.snapshot("saga compensation")


if __name__ == "__main__":
    demo_timeout_release()
    demo_duplicate_verify()
    demo_no_oversell()
    demo_saga_compensation()
