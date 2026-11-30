"""Live Python process worker. States are copied, never replayed.

The protocol is length-prefixed UTF-8 JSON over private copies of stdin/stdout.
Only the worker thread accesses live states. Predicates must be pure; module and
class globals must be immutable. deepcopy hooks are user-defined clone contracts.
"""
import gc
import array
import collections
import decimal
import functools
import copy
import hashlib
import importlib.util
import io
import json
import math
import os
import pickle
import random
import struct
import sys
import sysconfig
import traceback
import types
import typing
import weakref

MAX_FRAME = 8 * 1024 * 1024


def _copy_cell(cell, memo):
    result = types.CellType()
    memo[id(cell)] = result
    try:
        value = cell.cell_contents
    except ValueError:
        return result
    result.cell_contents = copy.deepcopy(value, memo)
    return result


def _copy_function(function, memo):
    # Deferred annotations and type-parameter bounds can close over a branch.
    # Their hidden evaluation caches cannot be cloned through the public API.
    # Reject them before reading a getter that could change the source state.
    if getattr(function, "__annotate__", None) is not None:
        raise TypeError("unsupported branch state: deferred function annotations")
    if getattr(function, "__type_params__", ()):
        raise TypeError("unsupported branch state: generic function type parameters")
    # Publish the function before copying contents: closures may reference the
    # function itself, the owning process, or cells shared with other functions.
    cells = []
    pending = []
    for cell in function.__closure__ or ():
        if id(cell) in memo:
            target = memo[id(cell)]
        else:
            target = types.CellType()
            memo[id(cell)] = target
            pending.append((cell, target))
        cells.append(target)
    result = types.FunctionType(function.__code__, function.__globals__, None,
                                None, tuple(cells) if cells else None)
    memo[id(function)] = result
    result.__defaults__ = copy.deepcopy(function.__defaults__, memo)
    result.__kwdefaults__ = copy.deepcopy(function.__kwdefaults__, memo)
    result.__annotations__ = copy.deepcopy(function.__annotations__, memo)
    result.__dict__ = copy.deepcopy(function.__dict__, memo)
    result.__name__ = copy.deepcopy(function.__name__, memo)
    result.__qualname__ = copy.deepcopy(function.__qualname__, memo)
    result.__module__ = copy.deepcopy(function.__module__, memo)
    result.__doc__ = copy.deepcopy(function.__doc__, memo)
    for source, target in pending:
        try:
            value = source.cell_contents
        except ValueError:
            continue
        target.cell_contents = copy.deepcopy(value, memo)
    return result


def _copy_random(value, memo):
    copier = getattr(value, "__deepcopy__", None)
    if copier is not None:
        return copier(memo)
    # Random's reduction protocol omits its instance dictionary. Publish before
    # copying either part so cached values, methods and fields keep their aliases.
    result = random.Random.__new__(random.Random)
    memo[id(value)] = result
    random.Random.setstate(result, copy.deepcopy(random.Random.getstate(value), memo))
    result.__dict__ = copy.deepcopy(value.__dict__, memo)
    return result


def _copy_ordered_dict(value, memo):
    copier = getattr(value, "__deepcopy__", None)
    if copier is not None:
        return copier(memo)
    # Its reduction omits an empty instance dictionary, losing external aliases.
    result = collections.OrderedDict()
    memo[id(value)] = result
    result.__dict__ = copy.deepcopy(value.__dict__, memo)
    for key, item in collections.OrderedDict.items(value):
        result[copy.deepcopy(key, memo)] = copy.deepcopy(item, memo)
    return result


def _copy_owner(owner, memo):
    # A saved module-RNG method would become a second RNG detached from the
    # branch state restored before callbacks. Use module calls or own a Random.
    if owner is random.random.__self__:
        raise TypeError("unsupported branch state: saved module random method; "
                        "call random functions directly or own a random.Random")
    return copy.deepcopy(owner, memo)


def _copy_method(method, memo):
    function = copy.deepcopy(method.__func__, memo)
    owner = _copy_owner(method.__self__, memo)
    # Copying the owner may already have copied this method through a cycle.
    if id(method) in memo:
        return memo[id(method)]
    result = types.MethodType(function, owner)
    memo[id(method)] = result
    return result


def _copy_builtin(method, memo):
    owner = getattr(method, "__self__", None)
    if owner is None or issubclass(type(owner), (types.ModuleType, type)):
        return method
    # Find the original C descriptor, including a base method explicitly bound
    # to a subclass. Looking it up on the copy could select an override instead.
    for base in type.__getattribute__(type(owner), "__mro__"):
        descriptor = type.__getattribute__(base, "__dict__").get(method.__name__)
        if ((type(descriptor) is types.MethodDescriptorType
             or type(descriptor) is types.WrapperDescriptorType)
                and descriptor.__get__(owner, type(owner)) == method):
            target = _copy_owner(owner, memo)
            if id(method) in memo:
                return memo[id(method)]
            result = descriptor.__get__(target, type(target))
            memo[id(method)] = result
            return result
    raise TypeError("unsupported branch state: cannot preserve builtin method binding")


def _unsupported_copy(value, memo):
    raise TypeError("unsupported branch state: " + type(value).__name__)


def _reconstruct(value, memo, factory, args, state=None, listiter=None, dictiter=None,
                 *, deepcopy=copy.deepcopy):
    """CPython's reduction protocol, preserving aliases to instance dictionaries.

    Its stock implementation updates a newly allocated __dict__, breaking an
    alias in the copied graph to that dictionary. Custom __setstate__ hooks
    retain control of their own reconstruction contract.
    """
    # Subclasses can add slots or override RNG state. Their inherited reduction
    # cannot preserve the whole branch; an explicit __deepcopy__ owns that contract.
    if memo is not None and issubclass(type(value), random.Random):
        raise TypeError("unsupported branch state: random.Random subclass requires __deepcopy__")
    deep = memo is not None
    if deep and args:
        args = tuple(deepcopy(arg, memo) for arg in args)
        # A constructor argument can close over this object. Its recursive copy
        # has already published the canonical result; do not construct it twice.
        if id(value) in memo:
            return memo[id(value)]
    result = factory(*args)
    if deep:
        memo[id(value)] = result
    if state is not None:
        if deep:
            state = deepcopy(state, memo)
        if hasattr(result, "__setstate__"):
            result.__setstate__(state)
        else:
            if isinstance(state, tuple) and len(state) == 2:
                state, slots = state
            else:
                slots = None
            if state is not None:
                if deep:
                    # Preserve the dictionary already published in memo. A
                    # read-only extension dictionary cannot meet this contract.
                    try:
                        object.__setattr__(result, "__dict__", state)
                    except (AttributeError, TypeError) as error:
                        raise TypeError("unsupported branch state: cannot preserve instance "
                                        "dictionary aliases for " + type(result).__name__) from error
                else:
                    # copy.copy uses this helper too; its dictionary stays new.
                    result.__dict__.update(state)
            if slots is not None:
                for name, item in slots.items():
                    setattr(result, name, item)
    if listiter is not None:
        for item in listiter:
            result.append(deepcopy(item, memo) if deep else item)
    if dictiter is not None:
        for key, item in dictiter:
            if deep:
                key, item = deepcopy(key, memo), deepcopy(item, memo)
            result[key] = item
    return result


# deepcopy recursively calls this dispatch table, including from custom hooks.
# A worker owns its interpreter and executes protocol requests sequentially.
# CPython 3.14 checks atomic types before this table; opt our types back in.
if hasattr(copy, "_atomic_types"):
    copy._atomic_types = copy._atomic_types - {
        types.FunctionType, types.BuiltinFunctionType, weakref.ReferenceType, property,
    }
copy._reconstruct = _reconstruct
copy._deepcopy_dispatch[types.FunctionType] = _copy_function
copy._deepcopy_dispatch[types.CellType] = _copy_cell
copy._deepcopy_dispatch[types.MethodType] = _copy_method
copy._deepcopy_dispatch[types.BuiltinFunctionType] = _copy_builtin
copy._deepcopy_dispatch[types.MethodWrapperType] = _copy_builtin
copy._deepcopy_dispatch[random.Random] = _copy_random
copy._deepcopy_dispatch[collections.OrderedDict] = _copy_ordered_dict
copy._deepcopy_dispatch[functools._lru_cache_wrapper] = _unsupported_copy
copy._deepcopy_dispatch[property] = _unsupported_copy
for _name in ("TypeVar", "ParamSpec", "TypeVarTuple"):
    _factory = getattr(typing, _name, None)
    if _factory is not None:
        copy._deepcopy_dispatch[type(_factory("_reel_py_parameter"))] = _unsupported_copy
if hasattr(typing, "TypeAliasType"):
    copy._deepcopy_dispatch[typing.TypeAliasType] = _unsupported_copy
copy._deepcopy_dispatch[weakref.ReferenceType] = _unsupported_copy
for _unsupported in (types.GeneratorType, types.CoroutineType, types.AsyncGeneratorType,
                     types.FrameType, types.TracebackType, weakref.ProxyType,
                     weakref.CallableProxyType):
    copy._deepcopy_dispatch[_unsupported] = _unsupported_copy


# Copy support is explicit. Stdlib copy hooks may share mutable subclasses or
# discard their fields, even when the original type is immutable (e.g. Decimal).
_BRANCH_ATOMIC = (type(None), bool, int, float, complex, str, bytes, bytearray,
                  range, type(Ellipsis), type(NotImplemented), decimal.Decimal)
_BRANCH_TYPES = (list, tuple, dict, set, frozenset, slice, types.FunctionType,
                 types.CellType, types.MethodType, types.BuiltinFunctionType,
                 types.MethodWrapperType, functools.partial, random.Random,
                 collections.defaultdict, collections.deque, collections.OrderedDict,
                 array.array)
_STDLIB = tuple(os.path.normcase(os.path.realpath(path)) for path in
                (sysconfig.get_path("stdlib"), sysconfig.get_path("platstdlib"))
                + tuple(path for path in sys.path if path.endswith(".zip")))


def _model_class(value_type):
    name = type.__getattribute__(value_type, "__module__")
    if name in (__name__, "anysystem", "reel_py"):
        return True  # The worker probe and the built-in callback API.
    if name.split(".")[0] in getattr(sys, "stdlib_module_names", ()):
        return False
    module = sys.modules.get(name)
    namespace = vars(module) if module is not None else {}
    spec = namespace.get("__spec__")
    if spec is not None and spec.origin in ("built-in", "frozen"):
        return False
    origin = namespace.get("__file__")
    if not isinstance(origin, str):
        return False
    origin = os.path.normcase(os.path.realpath(origin))
    for directory in _STDLIB:
        try:
            if os.path.commonpath((directory, origin)) == directory:
                return False
        except ValueError:  # Different Windows drives.
            pass
    return True


def _copy_record(value, memo):
    value_type = type(value)
    mro = type.__getattribute__(value_type, "__mro__")
    dictionary = next((descriptor for base in mro
                       for name, descriptor in type.__getattribute__(base, "__dict__").items()
                       if name == "__dict__" and type(descriptor) is types.GetSetDescriptorType), None)
    attributes = dictionary.__get__(value, value_type) if dictionary is not None else None
    # Class hooks use their own copier. An explicit instance hook is also a
    # contract; looking it up must not invoke user __getattribute__/__getattr__.
    copier = dict.get(attributes, "__deepcopy__") if attributes is not None else None
    if copier is not None:
        return copier(memo)
    if issubclass(value_type, list):
        result = list.__new__(value_type)
    elif issubclass(value_type, dict):
        result = dict.__new__(value_type)
    else:
        result = object.__new__(value_type)
    memo[id(value)] = result
    # Read/write actual storage, bypassing user attribute and insertion hooks.
    # Empty dictionaries must be copied too: another field may alias that dict.
    if dictionary is not None:
        dictionary.__set__(result, copy.deepcopy(attributes, memo))
    for base in mro:
        for descriptor in type.__getattribute__(base, "__dict__").values():
            if type(descriptor) is types.MemberDescriptorType:
                try:
                    item = descriptor.__get__(value, value_type)
                except AttributeError:
                    continue
                descriptor.__set__(result, copy.deepcopy(item, memo))
    if issubclass(value_type, list):
        for item in list.__iter__(value):
            list.append(result, copy.deepcopy(item, memo))
    elif issubclass(value_type, dict):
        for key, item in dict.items(value):
            dict.__setitem__(result, copy.deepcopy(key, memo), copy.deepcopy(item, memo))
    return result


def _validate_branch(roots):
    pending = list(roots)
    seen = set()
    checked_types = set()
    record_copiers = {}
    references = {}
    hash_containers = []
    while pending:
        value = pending.pop()
        if id(value) in seen:
            continue
        seen.add(id(value))
        value_type = type(value)
        if issubclass(value_type, (type, types.ModuleType, types.CodeType,
                                  types.MethodDescriptorType, types.WrapperDescriptorType)):
            continue  # Shared immutable code and module/class globals.
        if any(value_type is known for known in _BRANCH_ATOMIC):
            continue
        if id(value_type) not in checked_types:
            if not any(value_type is known for known in _BRANCH_TYPES):
                mro = type.__getattribute__(value_type, "__mro__")
                hook_owner = next((base for base in mro if "__deepcopy__" in
                                   type.__getattribute__(base, "__dict__")), None)
                hook = (type.__getattribute__(hook_owner, "__dict__")["__deepcopy__"]
                        if hook_owner is not None else None)
                explicit_hook = (type(hook) is types.FunctionType
                                 and _model_class(hook_owner))
                if not explicit_hook:
                    for base in mro:
                        if any(base is known for known in (object, list, dict)):
                            continue
                        members = type.__getattribute__(base, "__dict__")
                        if (not type.__getattribute__(base, "__flags__") & (1 << 9)
                                or not _model_class(base) or "__new__" in members):
                            raise TypeError("unsupported branch state: " + value_type.__name__
                                            + "; define an explicit __deepcopy__")
                authored_protocol = any(_model_class(base)
                    for base in mro if base is not object
                    for name in ("__deepcopy__", "__reduce__", "__reduce_ex__",
                                 "__getstate__", "__setstate__")
                    if name in type.__getattribute__(base, "__dict__"))
                if not explicit_hook and not authored_protocol:
                    record_copiers[value_type] = _copy_record
            checked_types.add(id(value_type))
        if value_type is types.FunctionType:
            # The copier rejects these without evaluating their lazy contents.
            if (getattr(value, "__annotate__", None) is not None
                    or getattr(value, "__type_params__", ())):
                continue
            children = (value.__defaults__, value.__kwdefaults__, value.__closure__,
                        value.__dict__, value.__annotations__, value.__doc__, value.__module__,
                        value.__name__, value.__qualname__)
        else:
            children = gc.get_referents(value)
        references[id(value)] = tuple(id(child) for child in children)
        pending.extend(children)
        if issubclass(value_type, dict):
            hash_containers.append((id(value), tuple(id(key) for key in dict.keys(value))))
        elif issubclass(value_type, (set, frozenset)):
            iterator = set.__iter__ if issubclass(value_type, set) else frozenset.__iter__
            hash_containers.append((id(value), tuple(id(key) for key in iterator(value))))

    # A key reaching its containing hash table can be inserted before its fields
    # are restored. Reject before any copy hooks run; changing field order cannot
    # solve arbitrary cyclic graphs. Immutable scalar keys have no outgoing edges.
    for container, keys in hash_containers:
        pending_ids = [key for key in keys if key in references]
        visited = set()
        while pending_ids:
            identity = pending_ids.pop()
            if identity == container:
                raise TypeError("unsupported branch state: cyclic hash-container key")
            if identity not in visited:
                visited.add(identity)
                pending_ids.extend(references.get(identity, ()))
    return record_copiers


def clone_state(process, predicate):
    """One memo preserves aliases between process fields and predicate closures."""
    try:
        record_copiers = _validate_branch((process, predicate))
        previous = copy._deepcopy_dispatch
        dispatch = dict(previous)
        dispatch.update(record_copiers)
        try:
            copy._deepcopy_dispatch = dispatch
            return copy.deepcopy((process, predicate))
        finally:
            copy._deepcopy_dispatch = previous
    except MemoryError:
        raise
    except Exception as error:
        raise TypeError("cannot clone Python branch state: " + str(error)) from error


def _check_runtime():
    if (sys.implementation.name != "cpython"
            or not (3, 9) <= sys.version_info[:2] <= (3, 14)):
        raise RuntimeError("reel-py requires CPython 3.9 through 3.14")
    # Check private copy integration on our own objects before importing models.
    # A future incompatible stdlib must fail initialization, never share a branch.
    class Probe:
        def __init__(self):
            self.values = []
            self.append = self.values.append
            self.predicate = lambda count: len(self.values) == count
            self.attributes = self.__dict__
            self.metadata = self.predicate.__dict__
            self.predicate.owner = self

    source = Probe()
    try:
        cloned, predicate = clone_state(source, source.predicate)
        cloned.append(1)
        if (source.values or cloned.values != [1] or not predicate(1)
                or cloned.attributes is not cloned.__dict__
                or cloned.metadata is not predicate.__dict__
                or predicate.owner is not cloned):
            raise RuntimeError("branch aliases or isolation were not preserved")
        for value in (weakref.ref(source), property(lambda _: source)):
            try:
                clone_state(value, None)
            except TypeError:
                pass
            else:
                raise RuntimeError("unsupported references were not rejected")
    except Exception as error:
        raise RuntimeError("unsupported CPython deepcopy behavior: " + str(error)) from error


def _audited_layout(value_type):
    """Only layouts whose shallow size and references cover their allocations."""
    if any(value_type is known for known in (types.FunctionType, types.CellType,
           types.MethodType, types.BuiltinFunctionType, functools.partial, random.Random)):
        return True
    for base in type.__getattribute__(value_type, "__mro__"):
        if any(base is known for known in (object, list, tuple, dict, set, frozenset,
               int, float, complex, str, bytes, bytearray)):
            continue
        members = type.__getattribute__(base, "__dict__")
        # A Python record can add fields/slots, but an unknown C base may own
        # buffers not exposed by getsizeof or tp_traverse (e.g. StringIO).
        allocator = members.get("__new__")
        if (not type.__getattribute__(base, "__flags__") & (1 << 9)
                or (allocator is not None
                    and type(allocator) is not types.FunctionType
                    and type(allocator) is not staticmethod)):
            return False
    return True


def retained_size(roots, limit):
    """Count retained Python object allocations; immutable code/globals are shared.

    getsizeof reports Python allocation sizes, not RSS/allocator arenas. Only
    audited cache users opt into this traversal. Oversized graphs skip caching.
    """
    pending = list(roots)
    seen = set()
    # Conservative allowance for the state record and Rust cache bookkeeping.
    size = 512
    if size > limit:
        return None
    while pending:
        value = pending.pop()
        identity = id(value)
        if identity in seen:
            continue
        seen.add(identity)
        value_type = type(value)
        if issubclass(value_type, (type, types.ModuleType, types.CodeType)):
            continue
        if any(value_type is known for known in
               (type(None), bool, int, float, complex, str, bytes, bytearray)):
            size += sys.getsizeof(value)
            if size > limit:
                return None
            continue
        if any(value_type is known for known in (list, tuple, set, frozenset, dict, collections.defaultdict)):
            size += sys.getsizeof(value)
            if size > limit:
                return None
            if value_type is dict or value_type is collections.defaultdict:
                pending.extend(value.keys())
                pending.extend(value.values())
                if value_type is collections.defaultdict:
                    pending.append(value.default_factory)
            else:
                pending.extend(value)
            continue
        if not _audited_layout(value_type):
            return None
        # Do not execute user introspection hooks just to maintain an optional
        # byte budget. Unsupported size/attribute descriptors disable caching.
        mro = type.__getattribute__(type(value), "__mro__")
        for base in mro:
            members = type.__getattribute__(base, "__dict__")
            if "__sizeof__" in members:
                if type(members["__sizeof__"]) is not types.MethodDescriptorType:
                    return None
                break
        size += sys.getsizeof(value)
        if size > limit:
            return None
        if value_type is types.FunctionType:
            if (getattr(value, "__annotate__", None) is not None
                    or getattr(value, "__type_params__", ())):
                return None
            pending.extend((value.__defaults__, value.__kwdefaults__, value.__closure__,
                            value.__dict__, value.__annotations__,
                            value.__doc__, value.__module__, value.__name__, value.__qualname__))
        elif value_type is types.BuiltinFunctionType:
            pending.append(getattr(value, "__self__", None))
        else:
            # Materialize normal managed-instance dictionaries so their table
            # allocation is included as well as the referenced field values.
            for base in mro:
                members = type.__getattribute__(base, "__dict__")
                if "__dict__" in members:
                    if type(members["__dict__"]) is not types.GetSetDescriptorType:
                        return None
                    break
            try:
                attributes = object.__getattribute__(value, "__dict__")
            except (AttributeError, TypeError):
                pass
            else:
                pending.append(attributes)
            pending.extend(gc.get_referents(value))
    return size


def retained_state_size(roots, rng, limit):
    # Worker RNGs always originate from random.getstate(): MT words are at most
    # 32 bits and the final word is its <=624 position. Charge every word at the
    # largest size without walking/checking 625 immutable integers on each miss.
    if rng[0] == 3 and type(rng[1]) is tuple and len(rng[1]) == 625:
        rng_bytes = (sys.getsizeof(rng) + sys.getsizeof(rng[0]) + sys.getsizeof(rng[1])
                     + len(rng[1]) * sys.getsizeof(0xffffffff) + sys.getsizeof(rng[2]))
        size = retained_size(roots, limit - rng_bytes)
        return None if size is None else size + rng_bytes
    return retained_size(tuple(roots) + (rng,), limit)


class _KeyTooLarge(Exception):
    pass


class _BoundedKey(io.BytesIO):
    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def write(self, data):
        if self.tell() + len(data) > self.limit:
            raise _KeyTooLarge()
        return super().write(data)


class _ValueRecord:
    pass


_RECORD_LAYOUT_FIELDS = ("__basicsize__", "__itemsize__", "__dictoffset__", "__weakrefoffset__")
_RECORD_LAYOUT = tuple(type.__getattribute__(_ValueRecord, name) for name in _RECORD_LAYOUT_FIELDS)


def _value_record_class(value_type):
    """Exclude extension storage even when a native type has a Python __dict__."""
    if tuple(type.__getattribute__(value_type, name) for name in _RECORD_LAYOUT_FIELDS) != _RECORD_LAYOUT:
        return False
    module_name = type.__getattribute__(value_type, "__module__")
    if module_name in (__name__, "anysystem", "reel_py"):
        return True
    module = sys.modules.get(module_name)
    origin = vars(module).get("__file__") if module is not None else None
    return isinstance(origin, str) and origin.endswith((".py", ".pyc"))


def value_state_key(process, process_class, predicate, rng, limit):
    """Exact builtin value graphs only; never invoke serialization/user hooks.

    Pickle preserves mutable aliases, cycles, dictionary order and float bits.
    NaNs are excluded: pickle does not preserve scalar identity, which matters
    for a NaN used both as a dictionary key and as a lookup argument.
    Unknown layouts use ordinary transition caching without state merging.
    """
    if (predicate is not None or type(process) is not process_class
            or type(process_class) is not type):
        return None
    descriptor = None
    for base in type.__getattribute__(process_class, "__mro__"):
        members = type.__getattribute__(base, "__dict__")
        if base is not object and (not type.__getattribute__(base, "__flags__") & (1 << 9)
                or not _model_class(base) or not _value_record_class(base)
                or "__new__" in members or "__slots__" in members):
            return None
        if descriptor is None and "__dict__" in members:
            descriptor = members["__dict__"]
    if type(descriptor) is not types.GetSetDescriptorType:
        return None
    attributes = descriptor.__get__(process, process_class)
    pending = [attributes]
    seen = set()
    size = 0
    while pending:
        value = pending.pop()
        identity = id(value)
        if identity in seen:
            continue
        seen.add(identity)
        value_type = type(value)
        # Reject oversized builtin containers before copying their references
        # into the traversal worklist. Unknown objects must not run __sizeof__.
        if any(value_type is known for known in
               (type(None), bool, int, float, complex, str, bytes, bytearray,
                dict, list, tuple, set, frozenset, collections.defaultdict)):
            size += sys.getsizeof(value)
            if size > limit:
                return None
        if value_type is float:
            if math.isnan(value):
                return None
        elif value_type is complex:
            if math.isnan(value.real) or math.isnan(value.imag):
                return None
        elif any(value_type is known for known in
                 (type(None), bool, int, str, bytes, bytearray)):
            pass
        elif value_type is dict or value_type is collections.defaultdict:
            if value_type is collections.defaultdict and not any(
                    value.default_factory is known for known in
                    (None, set, list, dict, int, float, str)):
                return None
            pending.extend(value.keys())
            pending.extend(value.values())
        elif any(value_type is known for known in (list, tuple, set, frozenset)):
            pending.extend(value)
        else:
            return None
    # random.getstate() supplies the builtin MT tuple; its Gaussian cache can
    # contain user data after setstate(), so accept only the ordinary scalar case.
    if rng[2] is not None and (type(rng[2]) is not float or math.isnan(rng[2])):
        return None
    try:
        stream = _BoundedKey(limit)
        pickler = pickle.Pickler(stream, protocol=4)
        pickler.dispatch_table = {}  # Ignore reducers registered by imported helpers.
        pickler.dump((attributes, rng))
        key = stream.getvalue()
    except (_KeyTooLarge, RecursionError, pickle.PickleError, TypeError):
        return None
    return key if len(key) <= limit else None


class StateInterner:
    """A bounded value-to-lineage index; entries never pin live Python states."""
    ENTRY_LIMIT = 4096
    BYTE_LIMIT = 8 * 1024 * 1024
    KEY_LIMIT = 256 * 1024

    def __init__(self):
        self.entries = collections.OrderedDict()
        self.bytes = 0
        self.hits = 0

    def intern(self, process, process_class, predicate, rng, lineage):
        key = value_state_key(process, process_class, predicate, rng, self.KEY_LIMIT)
        if key is None:
            return lineage
        canonical = self.entries.get(key)
        if canonical is not None:
            self.entries.move_to_end(key)
            self.hits += 1
            return canonical
        # Charge key allocation and an allowance for the ordered-map entry/value.
        size = sys.getsizeof(key) + 256
        while self.entries and (len(self.entries) >= self.ENTRY_LIMIT
                                or self.bytes + size > self.BYTE_LIMIT):
            old, _ = self.entries.popitem(last=False)
            self.bytes -= sys.getsizeof(old) + 256
        if size <= self.BYTE_LIMIT:
            self.entries[key] = lineage
            self.bytes += size
        return lineage


class Worker:
    def __init__(self, shim_source):
        self.shim_source = shim_source
        self.api = None
        self.process_class = None
        self.seed = 0
        self.states = {}
        self.next_state = 0
        self.next_lineage = 0
        self.lineages = {}
        self.state_size_limit = 0
        self.interner = None
        self.counters = {"constructors": 0, "clones": 0, "callbacks": 0, "predicate_calls": 0}

    def _lineage(self):
        lineage = self.next_lineage
        self.next_lineage += 1
        return lineage

    def _release(self, state):
        self.states.pop(state, None)
        self.lineages.pop(state, None)

    def _insert(self, process, predicate, rng, lineage):
        state = self.next_state
        self.next_state += 1
        self.states[state] = (process, predicate, rng)
        try:
            self.lineages[state] = lineage
            result = self._metadata(state)
        except BaseException:
            self._release(state)
            raise
        result["state"] = state
        return result

    def _canonical_lineage(self, process, predicate, rng):
        return self.interner.intern(process, self.process_class, predicate, rng, self._lineage())

    def _metadata(self, state, measure=True):
        process, predicate, rng = self.states[state]
        size = None
        if measure and self.lineages[state] is not None:
            try:
                size = retained_state_size((process, predicate), rng, self.state_size_limit)
            except Exception:
                pass
        return {"has_predicate": predicate is not None,
                "lineage": self.lineages[state], "retained_bytes": size}

    @staticmethod
    def _message(encoded):
        if not isinstance(encoded, dict) or not isinstance(encoded.get("kind"), str) or not isinstance(encoded.get("data"), str):
            raise TypeError("message must contain string kind and JSON string data")
        return sys.modules["anysystem"].Message.from_json(encoded["kind"], encoded["data"])

    def request(self, request):
        request["_context"] = None
        for state in request.get("release", []):
            self._release(state)
        op = request["op"]
        request["_phase"] = "execution"
        if op == "init":
            _check_runtime()
            if self.process_class is not None:
                raise RuntimeError("worker already initialized")
            self.seed = request["seed"]
            self.state_size_limit = request.get("state_size_limit", 0)
            if self.state_size_limit:
                self.interner = StateInterner()
            self.api = types.ModuleType("anysystem")
            sys.modules["anysystem"] = self.api
            sys.modules["reel_py"] = self.api
            exec(compile(self.shim_source, "<reel-py-api>", "exec"), self.api.__dict__)
            path = os.path.abspath(request["path"])
            sys.path.insert(0, os.path.dirname(path))
            random.seed(self.seed)
            spec = importlib.util.spec_from_file_location("_reel_py_solution", path)
            module = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = module
            spec.loader.exec_module(module)
            self.process_class = getattr(module, request["class_name"])
            return {}
        if self.process_class is None:
            raise RuntimeError("worker is not initialized")
        if op in ("create", "create_start"):
            args = request["args"]
            if not isinstance(args, list):
                raise TypeError("constructor args must be a JSON array")
            material = json.dumps(args, ensure_ascii=True, separators=(",", ":"))
            branch_seed = int.from_bytes(hashlib.sha256(
                str(self.seed).encode() + b"\0" + material.encode()).digest(), "big")
            time = request.get("time")
            if time is not None and (isinstance(time, bool) or not isinstance(time, (int, float)) or not math.isfinite(time)):
                raise ValueError("model clock must be finite or null")
            random.seed(branch_seed)
            request["_phase"] = "callback"
            self.counters["constructors"] += 1
            process = self.process_class(*args)
            predicate = actions = None
            if op == "create_start":
                ctx = self.api.Context(time)
                request["_context"] = ctx
                self.counters["callbacks"] += 1
                callback = getattr(process, "on_start", None)
                if callback is not None:
                    callback(ctx)
                actions, predicate = ctx._actions(), ctx._predicate
            rng = random.getstate()
            cache = self.interner is not None and request.get("cache", True)
            lineage = self._canonical_lineage(process, predicate, rng) if cache else None
            result = self._insert(process, predicate, rng, lineage)
            if actions is not None:
                result["actions"] = actions
            return result
        if op == "clone":
            process, predicate, rng = self.states[request["state"]]
            process, predicate = clone_state(process, predicate)
            self.counters["clones"] += 1
            return self._insert(process, predicate, rng, self.lineages[request["state"]])
        if op in ("step", "fork_step"):
            state = request["state"]
            process, predicate, rng = self.states[state]
            method = request["method"]
            time = request.get("time")
            if time is not None and (isinstance(time, bool) or not isinstance(time, (int, float)) or not math.isfinite(time)):
                raise ValueError("model clock must be finite or null")
            # Decode the transport input before running copy hooks or user code.
            # A malformed external message is not a model callback failure.
            if method in ("on_message", "on_local_message"):
                message = self._message(request["message"])
                if method == "on_message":
                    sender = request["sender"]
                    if not isinstance(sender, str):
                        raise TypeError("sender must be a string")
            elif method == "on_timer":
                timer = request["timer"]
                if not isinstance(timer, str):
                    raise TypeError("timer must be a string")
            elif method != "on_start":
                raise ValueError("unknown callback: " + str(method))
            request["_phase"] = "clone"
            if op == "fork_step":
                process, predicate = clone_state(process, predicate)
                self.counters["clones"] += 1
            cache = self.lineages[state] is not None
            if op == "step" and cache:
                # Even a callback that fails after partial mutation cannot leave
                # its handle associated with the pre-callback snapshot lineage.
                self.lineages[state] = self._lineage()
            ctx = self.api.Context(time, predicate)
            request["_context"] = ctx
            random.setstate(rng)
            request["_phase"] = "callback"
            self.counters["callbacks"] += 1
            if method == "on_start":
                callback = getattr(process, method, None)
                if callback is not None:
                    callback(ctx)
            elif method == "on_message":
                process.on_message(message, sender, ctx)
            elif method == "on_local_message":
                process.on_local_message(message, ctx)
            else:
                process.on_timer(timer, ctx)
            actions = ctx._actions()
            rng = random.getstate()
            lineage = self._canonical_lineage(process, ctx._predicate, rng) if cache else None
            if op == "fork_step":
                result = self._insert(process, ctx._predicate, rng, lineage)
                result["actions"] = actions
                return result
            self.states[state] = (process, ctx._predicate, rng)
            self.lineages[state] = lineage
            # Mutable step replies are not inserted into the Rust transition cache.
            result = self._metadata(state, measure=False)
            result["actions"] = actions
            return result
        if op == "predicate":
            process, predicate, rng = self.states[request["state"]]
            self.counters["predicate_calls"] += 1
            if predicate is None:
                return {"accepted": True}
            random.setstate(rng)
            return {"accepted": self.api._matches_predicate(
                predicate, self._message(request["message"]), request["sender"])}
        if op == "stats":
            return dict(self.counters, live_states=len(self.states),
                        semantic_merges=self.interner.hits if self.interner else 0)
        if op == "release":
            for state in request.get("ids", []):
                self._release(state)
            return {}
        raise ValueError("unknown worker operation: " + str(op))


def _read_exact(stream, length):
    chunks = bytearray()
    while len(chunks) < length:
        chunk = stream.read(length - len(chunks))
        if not chunk:
            if not chunks:
                return None
            raise EOFError("truncated protocol frame")
        chunks.extend(chunk)
    return bytes(chunks)


def _write_all(stream, frame):
    remaining = memoryview(frame)
    while remaining:
        written = stream.write(remaining)
        if not written:
            raise BrokenPipeError("worker protocol output closed")
        remaining = remaining[written:]


def _observed_clock(worker, request, result):
    ctx = request.pop("_context", None)
    if ctx is None:
        return False
    if ctx._time_read:
        return True
    saved = weakref.ref(ctx)
    del ctx
    ctx = saved()
    if ctx is None:
        return False
    # A cycle in callback scratch space can survive until GC. Only the saved
    # process and predicate can expose this clock to another model transition.
    state = result.get("state", request.get("state"))
    process, predicate, _ = worker.states[state]
    pending = [process, predicate]
    seen = set()
    while pending:
        value = pending.pop()
        if value is ctx:
            return True
        if id(value) in seen:
            continue
        seen.add(id(value))
        if issubclass(type(value), (type, types.ModuleType, types.CodeType)):
            continue
        if type(value) is types.FunctionType:
            # Code and module globals are shared, immutable model inputs.
            builtins = getattr(value, "__builtins__", None)
            pending.extend(ref for ref in gc.get_referents(value)
                           if ref is not value.__globals__ and ref is not builtins)
        else:
            pending.extend(gc.get_referents(value))
    return False


def main():
    worker = Worker(sys.argv[1])
    protocol_input = os.fdopen(os.dup(0), "rb", buffering=0)
    protocol_output = os.fdopen(os.dup(1), "wb", buffering=0)
    # User code can print or os.write(1, ...), without corrupting protocol frames.
    with open(os.devnull, "r+b", buffering=0) as sink:
        for descriptor in (0, 1, 2):
            os.dup2(sink.fileno(), descriptor)
    while True:
        header = _read_exact(protocol_input, 4)
        if header is None:
            return
        length = struct.unpack(">I", header)[0]
        if length > MAX_FRAME:
            return
        payload = _read_exact(protocol_input, length)
        if payload is None:
            return
        request = None
        result = None
        try:
            request = json.loads(payload)
            result = worker.request(request)
            fields = dict(result, ok=True)
            fields["time_read"] = _observed_clock(worker, request, result)
            actions = fields.get("actions")
            if hasattr(actions, "_encoded"):
                # Context encoded each action once at send time. Its immutable
                # snapshots can be embedded without encoding payloads again.
                del fields["actions"]
                encoded = json.dumps(fields, ensure_ascii=True, allow_nan=False,
                                     separators=(",", ":"))
                response = (encoded[:-1] + ',"actions":[' + ','.join(actions._encoded) + ']}').encode()
            else:
                response = json.dumps(fields, ensure_ascii=True,
                                      allow_nan=False, separators=(",", ":")).encode()
            if len(response) > MAX_FRAME:
                raise MemoryError("worker response exceeds frame limit")
        except BaseException as exception:
            # A fused successor has no Rust owner until its complete response
            # arrives. Reclaim it if response encoding/size validation fails.
            if (isinstance(request, dict) and request.get("op") in ("fork_step", "create_start", "create", "clone")
                    and isinstance(result, dict) and "state" in result):
                worker._release(result["state"])
            # One complete response, no partially published callback actions.
            error = traceback.format_exc(limit=12)[-32768:]
            error = error.encode("utf-8", "backslashreplace").decode("utf-8")
            if isinstance(exception, MemoryError):
                kind = "resource"
            elif isinstance(request, dict) and request.get("_phase") == "callback":
                kind = "callback"
            else:
                kind = "execution"
            ctx = request.get("_context") if isinstance(request, dict) else None
            response = json.dumps({"ok": False, "error": error, "kind": kind,
                                   "time_read": ctx is not None and ctx._time_read}, ensure_ascii=True).encode()
        _write_all(protocol_output, struct.pack(">I", len(response)) + response)


if __name__ == "__main__":
    main()
