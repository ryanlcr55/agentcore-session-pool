"""Test doubles shared by the test modules."""

from __future__ import annotations

from agentcore_session_pool import SessionPool, from_dict

IDLE, LIFE = 900.0, 28800.0


class Clock:
    def __init__(self, t=1_000_000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class FakeRuntime:
    def __init__(self, idle=IDLE, life=LIFE):
        self.idle, self.life = idle, life
        self.stopped, self.pinged = [], []
        self.ping_cold = False

    def get_lifecycle(self):
        return self.idle, self.life

    def ping(self, session_id):
        self.pinged.append(session_id)
        return self.ping_cold

    def stop(self, session_id):
        self.stopped.append(session_id)


REAL_TIME = object()


def make(capacity=3, clock=None, runtime=None, store=None, background_threads=0, **over):
    """A pool on a fake clock, or on the real ones with clock=REAL_TIME.
    background_threads=0 runs stops and housekeeping inline, so a test can assert on
    them right after the call that caused them."""
    d = {
        "pool": {
            "capacity": capacity,
            "acquire_timeout_s": 0.2,
            "lease_ttl_s": 120,
            "max_new_sessions_per_s": None,  # off unless the test is about the rate limit
        }
    }
    for section, values in over.items():
        d.setdefault(section, {}).update(values)
    clock = None if clock is REAL_TIME else clock or Clock()
    runtime = runtime or FakeRuntime()
    pool = SessionPool(
        from_dict(d), runtime, store=store, clock=clock, background_threads=background_threads
    )
    return pool, clock, runtime
