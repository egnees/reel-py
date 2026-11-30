"""AnySystem-compatible callback API for reel-py.

All branch-local mutable state belongs in the process (including predicates).
Module/class globals and external resources are not branch-local state.
"""
import json
import math

MAX_ACTIONS = 10000
MAX_ACTION_BYTES = 8 * 1024 * 1024


class Message:
    def __init__(self, message_type, data):
        if not isinstance(message_type, str):
            raise TypeError("message type must be a string")
        self._type = message_type
        self._data = data

    @property
    def type(self):
        return self._type

    @property
    def data(self):
        return self._data

    def get(self, key, default=None):
        return self._data.get(key, default)

    def remove(self, key):
        self._data.pop(key, None)

    def __contains__(self, key):
        return key in self._data

    def __getitem__(self, key):
        return self._data[key]

    def __setitem__(self, key, value):
        self._data[key] = value

    @staticmethod
    def from_json(message_type, json_str):
        return Message(message_type, json.loads(json_str))


class SenderPredicate:
    def __init__(self, predicate):
        self.predicate = predicate


def _matches_predicate(predicate, message, sender):
    if predicate is None:
        return True
    if isinstance(predicate, SenderPredicate):
        return bool(predicate.predicate(message, sender))
    return bool(predicate(message))


class _Actions(list):
    def __init__(self, actions, encoded):
        super().__init__(actions)
        self._encoded = encoded


class Context:
    def __init__(self, time=0, predicate=None):
        self._time = time
        self._time_read = False
        self._predicate = predicate
        self._sent_messages = _Actions([], [])
        self._sent_local_messages = _Actions([], [])
        self._timer_actions = _Actions([], [])
        self._count = 0
        self._bytes = 0
        self._failed = False

    def __getstate__(self):
        # A copied or serialized context can expose this callback's clock later.
        self._time_read = True
        return self.__dict__

    def __setstate__(self, state):
        self.__dict__ = state

    def _record(self, group, action):
        # Protocol fields must be Unicode scalar strings representable by Rust.
        # Payload JSON is an escaped string and can retain arbitrary JSON data.
        for value in action.values():
            if isinstance(value, str):
                str.encode(value, "utf-8")
        self._count += 1
        encoded = json.dumps(action, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
        # Preserve the exact old json.dumps(default separators) byte limit.
        # Only fixed-schema dicts occur here; payload JSON is already a string.
        separator_spaces = {"send": 8, "local": 6, "timer": 7, "cancel": 3}[action["op"]]
        self._bytes += len(encoded) + separator_spaces
        if self._count > MAX_ACTIONS or self._bytes > MAX_ACTION_BYTES:
            self._failed = True
            raise MemoryError("callback action limit exceeded")
        group.append(action)
        group._encoded.append(encoded)

    @staticmethod
    def _message(message):
        if not isinstance(message, Message):
            raise TypeError("expected an anysystem.Message")
        if not isinstance(message.type, str):
            raise TypeError("message type must be a string")
        str.encode(message.type, "utf-8")
        if len(message.type) > 50:
            raise ValueError("message type exceeds 50 characters")
        # Snapshot on send: later changes to a Message cannot alter a queued send.
        return {"kind": message.type, "data": json.dumps(
            message._data, ensure_ascii=True, allow_nan=False, separators=(",", ":"))}

    def send(self, msg, to):
        if not isinstance(to, str):
            raise TypeError("recipient must be a string")
        self._record(self._sent_messages, {"op": "send", "to": to,
                                          "message": self._message(msg)})

    def send_local(self, msg):
        self._record(self._sent_local_messages, {"op": "local", "message": self._message(msg)})

    @staticmethod
    def _timer_name(name):
        if not isinstance(name, str):
            raise TypeError("timer name must be a string")
        if len(name) > 50:
            raise ValueError("timer name exceeds 50 characters")

    def _timer(self, name, delay, once):
        self._timer_name(name)
        if isinstance(delay, bool) or not isinstance(delay, (int, float)) or not math.isfinite(delay) or delay < 0:
            raise ValueError("timer delay must be finite and non-negative")
        self._record(self._timer_actions, {"op": "timer", "name": name,
                                         "delay": delay, "once": once})

    def set_timer(self, timer_name, delay):
        self._timer(timer_name, delay, False)

    def set_timer_once(self, timer_name, delay):
        self._timer(timer_name, delay, True)

    def cancel_timer(self, timer_name):
        self._timer_name(timer_name)
        self._record(self._timer_actions, {"op": "cancel", "name": timer_name})

    def set_predicate(self, predicate):
        """Install a pure Message -> bool filter, or None to accept everything.

        Predicates must not mutate process state, globals, messages or RNGs.
        They can close over the process; cloning preserves those references.
        """
        if predicate is not None and not callable(predicate):
            raise TypeError("receive predicate must be callable or None")
        self._predicate = predicate

    def set_sender_predicate(self, predicate):
        """Install a pure (Message, transport sender) -> bool filter."""
        if predicate is not None and not callable(predicate):
            raise TypeError("receive predicate must be callable or None")
        self._predicate = None if predicate is None else SenderPredicate(predicate)

    def time(self):
        self._time_read = True
        if self._time is None:
            raise RuntimeError("Context.time() requires a supplied model clock")
        return self._time

    def check(self, condition, message="process check failed"):
        if not condition:
            raise AssertionError(message)

    def _actions(self):
        if self._failed:
            raise MemoryError("callback action limit exceeded")
        # AnySystem drains separate buffers in this order.
        groups = (self._sent_messages, self._sent_local_messages, self._timer_actions)
        return _Actions([action for group in groups for action in group],
                        [encoded for group in groups for encoded in group._encoded])


class Process:
    def on_start(self, ctx):
        pass

    def on_message(self, msg, sender, ctx):
        raise NotImplementedError("on_message")

    def on_local_message(self, msg, ctx):
        raise NotImplementedError("on_local_message")

    def on_timer(self, timer_name, ctx):
        raise NotImplementedError("on_timer")
