"""Run with python3 reel-py/tests/python_worker.py."""
import importlib.util
import copyreg
import io
import functools
from collections import defaultdict, OrderedDict
from decimal import Decimal
from fractions import Fraction
import array
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
API = (ROOT / "src/api.py").read_text()
SPEC = importlib.util.spec_from_file_location("reel_py_worker_test", ROOT / "src/worker.py")
worker_module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(worker_module)

SOURCE = '''
from anysystem import Process, Message
import random

class Example(Process):
    def __init__(self, name):
        self.name = name
        self.items = []
        self.alias = self.items
        self.append = self.items.append
        self.count = 0
        self.attributes = self.__dict__

    def on_start(self, ctx):
        local = self.items
        # Both closure cells and defaults must follow the cloned object graph.
        def predicate(msg, original=self):
            return original.count == msg['count'] and len(local) == msg['length']
        self.filter = predicate
        self.metadata = predicate.__dict__
        ctx.set_predicate(predicate)

    def on_message(self, msg, sender, ctx):
        self.count += msg['delta']
        self.append(sender)
        ctx.set_timer('tick', 1)
        ctx.send_local(Message('LOCAL', {'count': self.count}))
        ctx.send(Message('VALUE', {'count': self.count, 'random': random.random()}), sender)

    def on_local_message(self, msg, ctx):
        ctx.set_sender_predicate(lambda msg, sender: sender == self.name)

    def on_timer(self, name, ctx):
        ctx.cancel_timer(name)
        ctx.set_timer_once('next', ctx.time())
'''


class WorkerTests(unittest.TestCase):
    def test_value_keys_preserve_aliases_cycles_order_float_bits_and_randomness(self):
        process, _, rng = self.worker.states[self.create()]
        process.__dict__.clear()

        def key(value, random_state=rng):
            process.value = value
            result = worker_module.value_state_key(process, type(process), None,
                                                   random_state, 256 * 1024)
            self.assertIsNotNone(result)
            return result

        shared = []
        self.assertNotEqual(key([shared, shared]), key([[], []]))
        cycle = []
        cycle.append(cycle)
        other = []
        other.append(other)
        self.assertEqual(key(cycle), key(other))
        self.assertNotEqual(key({'a': 1, 'b': 2}), key({'b': 2, 'a': 1}))
        self.assertNotEqual(key(0.0), key(-0.0))
        self.assertNotEqual(key(False), key(0))
        random_state = worker_module.random.Random(42).getstate()
        self.assertNotEqual(key([]), key([], random_state))
        with mock.patch.dict(copyreg.dispatch_table, {complex: lambda _: (int, (0,))}):
            self.assertNotEqual(key(complex(1, 2)), key(complex(3, 4)))

    def test_value_keys_skip_unknown_storage_predicates_nans_and_deep_graphs(self):
        process, _, rng = self.worker.states[self.create()]
        process.__dict__.clear()
        for value in [float('nan'), complex(0, float('nan')), object(), lambda: None]:
            process.value = value
            self.assertIsNone(worker_module.value_state_key(
                process, type(process), None, rng, 256 * 1024))
        process.value = []
        self.assertIsNone(worker_module.value_state_key(
            process, type(process), lambda _: True, rng, 256 * 1024))
        root_type = type('ListProcess', (list,), {'__module__': '_reel_py_solution'})
        root = root_type([1, 2])
        self.assertIsNone(worker_module.value_state_key(root, root_type, None, rng, 256 * 1024))
        root_type = type('SlotProcess', (), {'__module__': '_reel_py_solution',
                                           '__slots__': ('hidden', '__dict__')})
        self.assertIsNone(worker_module.value_state_key(
            root_type(), root_type, None, rng, 256 * 1024))
        class Meta(type):
            def __getattribute__(self, name):
                raise AssertionError('must not introspect custom metaclasses')
        root_type = Meta('MetaProcess', (), {})
        self.assertIsNone(worker_module.value_state_key(
            root_type(), root_type, None, rng, 256 * 1024))
        for _ in range(2000):
            process.value = [process.value]
        self.assertIsNone(worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))

        # Pickle repeats immutable integers even when the source shares them.
        # Bound emitted bytes, not only the size of the original object graph.
        process.value = [1 << 1_000_000] * 1000
        self.assertIsNone(worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        stream = worker_module._BoundedKey(4)
        stream.write(b'123')
        with self.assertRaises(worker_module._KeyTooLarge):
            stream.write(b'45')
        self.assertEqual(stream.getvalue(), b'123')

    def test_value_index_bounds_keys_and_eviction_does_not_reuse_old_lineages(self):
        process, _, rng = self.worker.states[self.create()]
        process.__dict__.clear()
        index = worker_module.StateInterner()
        index.ENTRY_LIMIT = 3
        index.BYTE_LIMIT = 12_000
        for number in range(20):
            process.number = number
            self.assertEqual(index.intern(process, type(process), None, rng, number), number)
            self.assertLessEqual(len(index.entries), index.ENTRY_LIMIT)
            self.assertLessEqual(index.bytes, index.BYTE_LIMIT)
        self.assertEqual(index.intern(process, type(process), None, rng, 20), 19)
        process.number = 0
        self.assertEqual(index.intern(process, type(process), None, rng, 21), 21)
        index.KEY_LIMIT = 1
        self.assertEqual(index.intern(process, type(process), None, rng, 22), 22)
        self.assertIsNone(self.worker.interner)  # General callback API never interns.

    def test_defaultdict_keys_include_factory_and_size_counts_scalar_keys(self):
        process, _, rng = self.worker.states[self.create()]
        process.__dict__.clear()
        process.value = defaultdict(set, {'a': {'peer'}})
        first = worker_module.value_state_key(process, type(process), None, rng, 256 * 1024)
        self.assertIsNotNone(first)
        process.value = defaultdict(set, {'a': {'peer'}})
        self.assertEqual(first, worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        process.value = {'a': {'peer'}}
        self.assertNotEqual(first, worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        process.value = defaultdict(set, {'a': {'peer'}})
        process.value.default_factory = list
        self.assertNotEqual(first, worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        process.value.default_factory = lambda: set()
        self.assertIsNone(worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        class CustomDefaultDict(defaultdict):
            pass
        process.value = CustomDefaultDict(set)
        self.assertIsNone(worker_module.value_state_key(
            process, type(process), None, rng, 256 * 1024))
        keys = []
        for _ in range(2):
            process.value = defaultdict(set)
            process.value['self'] = process.value
            keys.append(worker_module.value_state_key(
                process, type(process), None, rng, 256 * 1024))
        self.assertIsNotNone(keys[0])
        self.assertEqual(*keys)
        values = defaultdict(set, {'x' * 10_000: set()})
        self.assertIsNone(worker_module.retained_size((values,), 9000))
        self.assertGreater(worker_module.retained_size((values,), 20_000), 10_000)

    def test_mutable_step_does_not_walk_state_for_unused_cache_metadata(self):
        state = self.create()
        self.worker.state_size_limit = 8 * 1024 * 1024
        with mock.patch.object(worker_module, "retained_state_size") as measure:
            result = self.step(state, "on_timer", timer="tick")
        measure.assert_not_called()
        self.assertIsNone(result["retained_bytes"])
        self.assertTrue(result["actions"])

    def test_uncached_process_never_builds_a_value_key_or_walks_state_size(self):
        self.worker.state_size_limit = 8 * 1024 * 1024
        self.worker.interner = worker_module.StateInterner()
        with mock.patch.object(worker_module, "retained_state_size") as size, \
                mock.patch.object(self.worker.interner, "intern") as key:
            root = self.worker.request(dict(op="create_start", args=["me"], cache=False))
            clone = self.worker.request(dict(op="clone", state=root["state"]))
            fork = self.worker.request(dict(op="fork_step", state=clone["state"],
                                            method="on_timer", timer="tick", time=2))
            for result in (root, clone, fork, self.step(fork["state"], "on_timer", timer="tick")):
                self.assertIsNone(result["lineage"])
                self.assertIsNone(result["retained_bytes"])
            size.assert_not_called()
            key.assert_not_called()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "solution.py"
        self.path.write_text(SOURCE)
        self.worker = worker_module.Worker(API)
        self.worker.request({"op": "init", "path": str(self.path), "class_name": "Example", "seed": 17})

    def tearDown(self):
        self.temp.cleanup()

    def create(self):
        return self.worker.request({"op": "create", "args": ["me"]})["state"]

    def step(self, state, method, **kwargs):
        return self.worker.request(dict(op="step", state=state, method=method, time=2, **kwargs))

    def accepts(self, state, count, length):
        return self.worker.request({"op": "predicate", "state": state,
                                    "message": {"kind": "VALUE", "data": json.dumps({"count": count, "length": length})},
                                    "sender": "other"})["accepted"]

    def test_clone_graph_and_zero_replay(self):
        original = self.create()
        self.step(original, "on_start")
        clone = self.worker.request({"op": "clone", "state": original})["state"]
        self.assertTrue(self.accepts(original, 0, 0))
        self.assertTrue(self.accepts(clone, 0, 0))
        self.step(clone, "on_message", message={"kind": "ADD", "data": '{"delta":3}'}, sender="other")
        self.assertTrue(self.accepts(clone, 3, 1))
        self.assertFalse(self.accepts(original, 3, 1))
        self.assertTrue(self.accepts(original, 0, 0))
        state = self.worker.states[clone][0]
        self.assertIs(state.items, state.alias)
        self.assertIs(state.append.__self__, state.items)
        self.assertIs(state.filter, self.worker.states[clone][1])
        self.assertIs(state.attributes, state.__dict__)
        self.assertIs(state.metadata, state.filter.__dict__)
        state.filter.changed = True
        self.assertTrue(state.metadata['changed'])
        self.assertNotIn('changed', self.worker.states[original][0].metadata)
        state.extra = 7
        self.assertEqual(state.attributes['extra'], 7)
        shallow = worker_module.copy.copy(state)
        shallow.extra = 9
        self.assertEqual(state.extra, 7)
        self.assertIs(shallow.items, state.items)
        stats = self.worker.request({"op": "stats"})
        self.assertEqual((stats['constructors'], stats['clones'], stats['callbacks']), (1, 1, 2))

        class Empty:
            pass
        class SlottedEmpty:
            __slots__ = ('__dict__', 'slot')
        for factory in (Empty, SlottedEmpty):
            for dictionary_first in (False, True):
                record = factory()
                roots = (record.__dict__, record) if dictionary_first else (record, record.__dict__)
                a, b = worker_module.clone_state(*roots)
                attributes, cloned = (a, b) if dictionary_first else (b, a)
                cloned.changed = 1
                self.assertEqual(attributes, {'changed': 1})
                self.assertEqual(record.__dict__, {})

        class Attributes(dict):
            def get(self, name, default=None):
                if name == '__deepcopy__': return lambda memo: self['owner']
                return super().get(name, default)
        record = Empty()
        record.__dict__ = Attributes(value=0, owner=record)
        cloned, _ = worker_module.clone_state(record, None)
        cloned.value = 1
        self.assertEqual(record.value, 0)
        self.assertIs(cloned.owner, cloned)

    def test_sender_predicate_timer_and_release(self):
        state = self.create()
        self.step(state, "on_local_message", message={"kind": "LOCAL", "data": '{}'})
        request = {"op": "predicate", "state": state, "sender": "me", "message": {"kind": "M", "data": '{}'}}
        self.assertTrue(self.worker.request(request)['accepted'])
        request['sender'] = 'other'
        self.assertFalse(self.worker.request(request)['accepted'])
        actions = self.step(state, "on_timer", timer="tick")['actions']
        self.assertEqual(actions, [{"op": "cancel", "name": "tick"},
                                   {"op": "timer", "name": "next", "delay": 2, "once": True}])
        self.assertEqual(self.worker.request({"op": "stats", "release": [state]})['live_states'], 0)

    def test_recursive_function_and_cells(self):
        def make():
            def f():
                return f
            return f
        original = make()
        cloned, predicate = worker_module.clone_state(original, original)
        self.assertIsNot(cloned, original)
        self.assertIs(cloned(), cloned)
        self.assertIs(predicate, cloned)
        for field in ('__doc__', '__module__'):
            with self.subTest(field=field):
                def function(): pass
                items = []
                setattr(function, field, items)
                items.append(function)
                cloned, copied_items = worker_module.clone_state(function, items)
                self.assertIs(getattr(cloned, field), copied_items)
                self.assertIs(copied_items[0], cloned)
                copied_items.append(1)
                self.assertEqual(items, [function])
        class Label(str):
            pass
        for field in ('__name__', '__qualname__'):
            def function(): pass
            label = Label('name')
            label.items = []
            setattr(function, field, label)
            with self.assertRaisesRegex(TypeError, 'unsupported branch state: Label'):
                worker_module.clone_state(function, None)
        values = defaultdict(lambda: values)
        cloned, _ = worker_module.clone_state(values, None)
        cloned['self']['changed'] = True
        self.assertTrue(cloned['changed'])
        self.assertNotIn('changed', values)
        if sys.version_info >= (3, 12):
            namespace = {}
            exec("def identity[T](value): return value", namespace)
            with self.assertRaisesRegex(TypeError, 'generic function type parameters'):
                worker_module.clone_state(namespace['identity'], None)
            class Generic:
                def __init__(self):
                    self.value = 0
                    scope = {}
                    exec("def attach(owner):\n    def function[T: owner.value](value): return value\n    return function", scope)
                    self.function = scope['attach'](self)
            original = Generic()
            with self.assertRaisesRegex(TypeError, 'generic function type parameters'):
                worker_module.clone_state(original, None)
            original.value = 1
            self.assertEqual(original.function.__type_params__[0].__bound__, 1)
            scope = {}
            exec("def attach(owner):\n    type Alias = owner.value\n    return Alias", scope)
            alias = scope['attach'](original)
            with self.assertRaisesRegex(TypeError, 'unsupported branch state: TypeAliasType'):
                worker_module.clone_state(alias, None)
            original.value = 2
            self.assertEqual(alias.__value__, 2)
        if sys.version_info >= (3, 14):
            class Annotated:
                def __init__(self):
                    self.value = []
                    def function(value: self.value):
                        return value
                    self.function = function
            original = Annotated()
            self.assertIsNone(worker_module.retained_size((original,), 100000))
            with self.assertRaisesRegex(TypeError, 'deferred function annotations'):
                worker_module.clone_state(original, None)
            original.value = ['later']
            self.assertIs(original.function.__annotations__['value'], original.value)
            original.function.__annotations__['added'] = original.value
            # An explicit annotation dictionary has no deferred evaluator and
            # can be copied, preserving modifications and branch aliases.
            original.function.__annotations__ = dict(original.function.__annotations__)
            cloned, _ = worker_module.clone_state(original, None)
            self.assertIs(cloned.function.__annotations__['value'], cloned.value)
            self.assertIs(cloned.function.__annotations__['added'], cloned.value)
            self.assertIsNot(cloned.value, original.value)

    def test_custom_deepcopy_and_unsupported_state(self):
        class Custom:
            def __init__(self, value):
                self.value = value

            def __deepcopy__(self, memo):
                result = Custom(self.value + 1)
                memo[id(self)] = result
                return result
        state, _ = worker_module.clone_state(Custom(4), None)
        self.assertEqual(state.value, 5)
        rng = worker_module.random.Random(4)
        rng.__deepcopy__ = lambda memo: Custom(9)
        copied, _ = worker_module.clone_state(rng, None)
        self.assertIsInstance(copied, Custom)
        self.assertEqual(copied.value, 9)
        generator = (x for x in ())
        with self.assertRaisesRegex(TypeError, 'unsupported branch state: generator'):
            worker_module.clone_state(generator, None)
        generator.close()
        class RandomSubclass(worker_module.random.Random):
            __slots__ = ('items',)
        subclass = RandomSubclass(1)
        subclass.items = []
        for value in (property(lambda _: 1), worker_module.random.random,
                      worker_module.random.gauss, subclass,
                      functools.lru_cache(None)(lambda: None),
                      functools.cache(lambda: None)):
            with self.assertRaisesRegex(TypeError, 'unsupported branch state:'):
                worker_module.clone_state({'nested': [value]}, None)
        for base, arguments in ((array.array, ('i', [1])), (Decimal, ('1',)),
                                (Fraction, (1, 2))):
            class ExtraFields(base):
                pass
            value = ExtraFields(*arguments)
            value.tags = []
            for container in (lambda value: value, lambda value: [value],
                              lambda value: {'nested': (value,)}):
                with self.subTest(base=base.__name__):
                    with self.assertRaisesRegex(TypeError, 'unsupported branch state:'):
                        worker_module.clone_state(container(value), None)
        array_value = array.array('i', [1])
        cloned, amount = worker_module.clone_state(array_value, Decimal('1.5'))
        cloned.append(2)
        self.assertEqual(array_value.tolist(), [1])
        self.assertEqual(amount, Decimal('1.5'))
        class ExplicitArray(array.array):
            def __deepcopy__(self, memo):
                result = type(self)(self.typecode, self)
                memo[id(self)] = result
                result.__dict__ = worker_module.copy.deepcopy(self.__dict__, memo)
                return result
        explicit = ExplicitArray('i', [1])
        explicit.tags = [explicit]
        cloned, _ = worker_module.clone_state(explicit, None)
        self.assertIs(cloned.tags[0], cloned)
        self.assertIsNot(cloned.tags, explicit.tags)
        for name in ('TypeVar', 'ParamSpec', 'TypeVarTuple'):
            factory = getattr(worker_module.typing, name, None)
            if factory is not None:
                with self.assertRaisesRegex(TypeError, 'unsupported branch state:'):
                    worker_module.clone_state(factory('Parameter'), None)
        original = Custom(4)
        callable_target = lambda: None
        for reference in (worker_module.weakref.ref(original), worker_module.weakref.proxy(original),
                          worker_module.weakref.proxy(callable_target)):
            with self.assertRaisesRegex(TypeError, 'unsupported branch state:'):
                worker_module.clone_state(reference, None)
        with self.assertRaisesRegex(TypeError, 'unsupported branch state: SimpleNamespace'):
            worker_module.clone_state(types.SimpleNamespace(value=1), None)
        for version in [(3, 8), (3, 15), (4, 0)]:
            with mock.patch.object(worker_module.sys, 'version_info', version):
                with self.assertRaisesRegex(RuntimeError, 'requires CPython'):
                    worker_module.Worker(API).request({'op': 'init'})
        with mock.patch.object(worker_module.sys, 'implementation', types.SimpleNamespace(name='pypy')):
            with self.assertRaisesRegex(RuntimeError, 'requires CPython'):
                worker_module.Worker(API).request({'op': 'init'})
        with mock.patch.dict(worker_module.copy._deepcopy_dispatch,
                             {types.BuiltinFunctionType: lambda value, memo: value}):
            with self.assertRaisesRegex(RuntimeError, 'unsupported CPython deepcopy behavior'):
                worker_module.Worker(API).request({'op': 'init'})

    def test_bound_methods_partial_slots_and_recursive_containers(self):
        class Base:
            __slots__ = ('items',)

        class State(Base):
            __slots__ = ('alias', 'method', 'partial', 'rng')

            def add(self, value):
                self.items.append(value)

        state = State()
        state.items = []
        state.alias = state.items
        state.method = state.add
        state.partial = functools.partial(state.add, 2)
        state.items.append(state.items)
        state.rng = worker_module.random.Random(11)
        state.rng.tags = state.items
        state.rng.owner = state
        state.rng.attributes = state.rng.__dict__
        state.rng.draw = state.rng.random
        state.rng.gauss(0, 1)  # Populate the cached second Gaussian sample.
        cloned, predicate = worker_module.clone_state(state, state.method)
        cloned.method(1)
        cloned.partial()
        self.assertIs(cloned.items[0], cloned.items)
        self.assertIs(cloned.alias, cloned.items)
        self.assertIs(predicate.__self__, cloned)
        self.assertEqual(cloned.items[1:], [1, 2])
        self.assertEqual(len(state.items), 1)
        self.assertIsNot(cloned.rng, state.rng)
        self.assertIs(cloned.rng.tags, cloned.items)
        self.assertIs(cloned.rng.owner, cloned)
        self.assertIs(cloned.rng.attributes, cloned.rng.__dict__)
        self.assertIs(cloned.rng.draw.__self__, cloned.rng)
        self.assertEqual(cloned.rng.draw(), state.rng.random())
        self.assertEqual(cloned.rng.gauss(0, 1), state.rng.gauss(0, 1))
        self.assertEqual(cloned.rng.getstate(), state.rng.getstate())
        attributes, rng = worker_module.clone_state(state.rng.__dict__, state.rng)
        self.assertIs(attributes, rng.__dict__)
        self.assertIs(attributes['owner'].rng, rng)
        self.assertIs(attributes['attributes'], attributes)
        class SlotSet:
            __slots__ = ('value',)
            def __setattr__(self, name, value): object.__setattr__(self, name, value + 1)
        class SlotGet:
            __slots__ = ('value',)
            def __getattribute__(self, name):
                value = object.__getattribute__(self, name)
                return value + 1 if name == 'value' else value
        for factory in (SlotSet, SlotGet):
            record = factory()
            record.value = 0
            cloned, _ = worker_module.clone_state(record, None)
            self.assertEqual(cloned.value, record.value)
        class OverriddenList(list):
            @property
            def __class__(self):
                return types.ModuleType
            def append(self, item):
                super().append(item * 10)
            def __len__(self):
                return 99
        values = OverriddenList([2])
        values.put = list.append.__get__(values, OverriddenList)
        values.size = list.__len__.__get__(values, OverriddenList)
        cloned, put = worker_module.clone_state(values, values.put)
        self.assertIs(put, cloned.put)
        put(1)
        self.assertEqual(cloned, [2, 1])
        self.assertEqual(values, [2])
        self.assertEqual(cloned.size(), 2)
        self.assertEqual(worker_module.copy.copy(values), [20])
        class OverriddenDict(dict):
            def __setitem__(self, key, value):
                super().__setitem__(key, value * 10)
        original = OverriddenDict(value=2)
        cloned, _ = worker_module.clone_state(original, None)
        self.assertEqual(cloned, {'value': 2})
        cloned['value'] = 3
        self.assertEqual(cloned['value'], 30)
        self.assertEqual(original['value'], 2)
        class Reduced(list):
            def __init__(self): self.total = 0
            def append(self, value):
                super().append(value * 10)
                self.total += value * 10
            def __reduce_ex__(self, protocol):
                return (type(self), (), None, iter(value // 10 for value in self))
        original = Reduced()
        original.append(2)
        cloned, _ = worker_module.clone_state(original, None)
        self.assertEqual(cloned, original)
        self.assertEqual(cloned.total, original.total)
        class Stateful(list):
            def __getstate__(self): return {'total': 0}
            def append(self, value):
                super().append(value)
                self.total += value
        original = Stateful([2, 3])
        original.total = 5
        cloned, _ = worker_module.clone_state(original, None)
        self.assertEqual(cloned.total, 5)
        class Hook:
            def __getstate__(self):
                return {'items': self.items}
            def __setstate__(self, state):
                self.items = state['items']
                self.restored = True
        original = Hook()
        original.items = []
        cloned, _ = worker_module.clone_state(original, None)
        self.assertTrue(cloned.restored)
        cloned.items.append(1)
        self.assertEqual(original.items, [])

        for fields in (False, True):
            for alias_first in (False, True):
                original = OrderedDict([('items', [])])
                original.items = lambda: []  # Native storage must bypass instance overrides.
                if fields:
                    original.owner = original
                roots = (original.__dict__, original) if alias_first else (original, original.__dict__)
                copied, _ = worker_module.clone_state(roots, None)
                record, attributes = reversed(copied) if alias_first else copied
                self.assertIs(record.__dict__, attributes)
                self.assertEqual(list(OrderedDict.items(record)), [('items', [])])
                record.changed = 1
                self.assertEqual(attributes['changed'], 1)
                self.assertNotIn('changed', original.__dict__)
                if fields:
                    self.assertIs(record.owner, record)

        class Key:
            def __hash__(self): return getattr(self, 'value', 0)
        for kind in ('dict', 'set', 'frozenset', 'tuple'):
            key = Key()
            key.value = 1
            if kind == 'dict': key.keys = {key: 'stored'}
            elif kind == 'set': key.keys = {key}
            elif kind == 'frozenset': key.keys = frozenset((key,))
            else: key.keys = {(key,)}
            with self.assertRaisesRegex(TypeError, 'cyclic hash-container key'):
                worker_module.clone_state(key, None)
            self.assertEqual(hash(key), 1)
        key = Key()
        key.value = 1
        copied, _ = worker_module.clone_state({key: 'stored'}, None)
        self.assertEqual(next(iter(copied)).value, 1)
        self.assertEqual(copied[next(iter(copied))], 'stored')

    def test_failed_copy_preserves_source_and_publishes_no_state(self):
        class BrokenCopy:
            def __deepcopy__(self, memo):
                raise RuntimeError('deliberate copy failure')
        state = self.create()
        self.worker.states[state][0].resource = BrokenCopy()
        record = self.worker.states[state]
        lineage = self.worker.lineages[state]
        dispatch = worker_module.copy._deepcopy_dispatch
        for op in ('clone', 'fork_step'):
            with self.assertRaisesRegex(TypeError, 'cannot clone Python branch state: deliberate copy failure'):
                self.worker.request(dict(op=op, state=state, method='on_message', time=2,
                    message={'kind': 'ADD', 'data': '{"delta":1}'}, sender='other'))
            self.assertIs(worker_module.copy._deepcopy_dispatch, dispatch)
            self.assertIs(self.worker.states[state], record)
            self.assertEqual(self.worker.lineages[state], lineage)
        stats = self.worker.request({'op': 'stats'})
        self.assertEqual(stats['live_states'], 1)
        self.assertEqual(stats['clones'], 0)
        self.assertEqual(stats['callbacks'], 0)
        class Collision(type):
            def __hash__(self): return hash(list)
            def __eq__(self, other):
                if other is list: raise RuntimeError('dispatch collision')
                return self is other
        class Record(metaclass=Collision):
            pass
        with self.assertRaisesRegex(TypeError, 'dispatch collision'):
            worker_module.clone_state(Record(), None)
        self.assertIs(worker_module.copy._deepcopy_dispatch, dispatch)
        with open(self.path, 'rb') as file:
            with self.assertRaisesRegex(TypeError, 'cannot clone Python branch state'):
                worker_module.clone_state(file, None)

    def test_action_encoding_preserves_exact_limits_and_send_snapshots(self):
        ctx = self.worker.api.Context(0)
        message = self.worker.api.Message('é\\"', {'value': '雪\\"'})
        ctx.send(message, 'dest\\"')
        message['value'] = 'changed'
        ctx.send_local(message)
        ctx.set_timer('é', 0.5)
        ctx.cancel_timer('é')
        actions = ctx._actions()
        self.assertEqual(ctx._bytes, sum(len(json.dumps(action, ensure_ascii=True, allow_nan=False))
                                         for action in actions))
        self.assertEqual([json.loads(encoded) for encoded in actions._encoded], actions)
        self.assertEqual(json.loads(actions[0]['message']['data'])['value'], '雪\\"')
        self.assertEqual(json.loads(actions[1]['message']['data'])['value'], 'changed')
        exact = len(json.dumps(actions[0], ensure_ascii=True, allow_nan=False))
        self.worker.api.MAX_ACTION_BYTES = exact
        exact_ctx = self.worker.api.Context(0)
        exact_ctx.send(self.worker.api.Message('é\\"', {'value': '雪\\"'}), 'dest\\"')
        self.assertEqual(exact_ctx._bytes, exact)
        self.worker.api.MAX_ACTION_BYTES = exact - 1
        with self.assertRaises(MemoryError):
            self.worker.api.Context(0).send(self.worker.api.Message('é\\"', {'value': '雪\\"'}), 'dest\\"')

    def test_fork_actions_do_not_alias_another_callback_result(self):
        original = self.create()
        request = dict(op="fork_step", state=original, method="on_message", time=2,
                       message={"kind": "ADD", "data": '{"delta":1}'}, sender="other")
        first = self.worker.request(request)
        expected = json.loads(json.dumps(first['actions']))
        first['actions'][0]['message']['data'] = '{}'
        second = self.worker.request(request)
        self.assertEqual(second['actions'], expected)

    def test_state_accounting_does_not_invoke_user_size_or_dict_hooks(self):
        class SizeHook:
            def __sizeof__(self):
                raise AssertionError('must not run user sizeof')
        class DictHook:
            @property
            def __dict__(self):
                raise AssertionError('must not run user dict descriptor')
        self.assertIsNone(worker_module.retained_size((SizeHook(),), 100000))
        self.assertIsNone(worker_module.retained_size((DictHook(),), 100000))
        # StringIO's C buffer is not included by getsizeof/get_referents.
        buffer = io.StringIO('x' * (10 * 1024 * 1024))
        self.assertIsNone(worker_module.retained_size((buffer,), 8 * 1024 * 1024))
        class Record:
            pass
        record = Record()
        record.buffer = buffer
        self.assertIsNone(worker_module.retained_size((record,), 8 * 1024 * 1024))
        class Spoofed:
            @property
            def __class__(self):
                return types.ModuleType
        spoofed = Spoofed()
        spoofed.buffer = bytearray(10 * 1024 * 1024)
        self.assertIsNone(worker_module.retained_size((spoofed,), 8 * 1024 * 1024))
        class Meta(type):
            def __eq__(self, other):
                raise AssertionError('must not run user type equality')
            __hash__ = type.__hash__
        class CustomType(metaclass=Meta):
            pass
        custom = CustomType()
        custom.buffer = bytearray(10 * 1024 * 1024)
        self.assertIsNone(worker_module.retained_size((custom,), 8 * 1024 * 1024))
        for field in ('__doc__', '__module__'):
            with self.subTest(field=field):
                def function(): pass
                setattr(function, field, bytearray(10 * 1024 * 1024))
                self.assertIsNone(worker_module.retained_size((function,), 8 * 1024 * 1024))
        for field in ('__name__', '__qualname__'):
            def function(): pass
            setattr(function, field, 'x' * (10 * 1024 * 1024))
            self.assertIsNone(worker_module.retained_size((function,), 8 * 1024 * 1024))
        class Number(int):
            pass
        class Text(str):
            pass
        for value in (Number(1), Text('x')):
            value.buffer = bytearray(10 * 1024 * 1024)
            self.assertIsNone(worker_module.retained_size((value,), 8 * 1024 * 1024))

    def test_fork_preserves_context_aliases_and_rng(self):
        self.path.write_text(SOURCE.replace('self.filter = predicate',
            'self.context = ctx\n        self.saved_send = ctx.send\n        self.filter = predicate').replace(
            "self.count += msg['delta']", "self.saved_send(Message('OLD', {}), sender)\n        self.count += msg['delta']"))
        self.worker = worker_module.Worker(API)
        self.worker.request({"op": "init", "path": str(self.path), "class_name": "Example", "seed": 17})
        original = self.create()
        self.step(original, 'on_start')
        request = dict(op="fork_step", state=original, method="on_message", time=2,
                       message={"kind": "ADD", "data": '{"delta":1}'}, sender="other")
        first = self.worker.request(request)['state']
        second = self.worker.request(request)['state']
        self.assertIsNot(self.worker.states[first][0], self.worker.states[second][0])
        a = self.step(first, 'on_message', message=request['message'], sender='other')
        detached = self.worker.states[first][0]
        retained = self.worker.states[second][0]
        self.assertIsNot(detached, retained)
        self.assertIsNot(detached.context, retained.context)
        self.assertEqual(len(detached.context._actions()), 2)
        self.assertEqual(len(retained.context._actions()), 1)
        b = self.step(second, 'on_message', message=request['message'], sender='other')
        self.assertEqual(a['actions'], b['actions'])
        process, predicate, _ = self.worker.states[first]
        other, _, _ = self.worker.states[second]
        self.assertIs(process.items, process.alias)
        self.assertIs(process.append.__self__, process.items)
        self.assertIs(process.filter, predicate)
        self.assertIs(process.saved_send.__self__, process.context)
        self.assertEqual(len(process.context._actions()), 2)
        self.assertEqual(len(other.context._actions()), 2)
        self.assertTrue(self.accepts(original, 0, 0))
        self.worker.request({'op': 'release', 'ids': [original, first, second]})
        self.assertEqual(self.worker.request({'op': 'stats'})['live_states'], 0)

    def test_rng_fast_allocation_charge_is_conservative(self):
        rng = worker_module.random.getstate()
        exact = worker_module.retained_size((rng,), 1000000)
        fast = worker_module.retained_state_size((), rng, 1000000)
        self.assertGreaterEqual(fast, exact)
        self.assertIsNone(worker_module.retained_state_size((), rng, fast - 1))
        alias = []
        alias.append(alias)
        self.assertGreaterEqual(worker_module.retained_state_size((alias, alias), rng, 1000000),
                                worker_module.retained_size((alias, alias, rng), 1000000))

    def test_framed_protocol_ignores_direct_stdout_writes(self):
        self.path.write_text(SOURCE + '\nimport os\nprint("hello")\nos.write(1, b"noise")\n')
        child = subprocess.Popen([sys.executable, '-u', str(ROOT / 'src/worker.py'), API],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        def rpc(request):
            payload = json.dumps(request).encode()
            child.stdin.write(struct.pack('>I', len(payload)) + payload)
            child.stdin.flush()
            length, = struct.unpack('>I', child.stdout.read(4))
            return json.loads(child.stdout.read(length))
        try:
            self.assertTrue(rpc({'op': 'init', 'path': str(self.path), 'class_name': 'Example', 'seed': 1})['ok'])
            state = rpc({'op': 'create', 'args': ['me']})['state']
            self.assertTrue(rpc({'op': 'clone', 'state': state})['ok'])
            self.assertEqual(rpc({'op': 'stats'})['constructors'], 1)
            failure = rpc({'op': 'step', 'state': state, 'method': 'unknown'})
            self.assertFalse(failure['ok'])
            self.assertEqual(failure['kind'], 'execution')
            self.assertEqual(rpc({'op': 'clone', 'state': -1})['kind'], 'execution')
        finally:
            child.stdin.close()
            child.wait(timeout=5)
            child.stdout.close()
            child.stderr.close()


if __name__ == '__main__':
    unittest.main()
