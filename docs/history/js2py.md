# Js2Py, the engine used until core 1.1.1

[Documentation index](../README.md)

Historical note: nothing here is needed to run Automato. The core evaluates `js:`/`jsf:` snippets with QuickJS only, see [Scripting](../scripting.md).

## History

- Until November 2026 the Python core used only [Js2Py](https://github.com/PiotrDabkowski/Js2Py), a JavaScript interpreter written in Python.
- In November 2026 QuickJS ([quickjs-ng](https://pypi.org/project/quickjs-ng/)) was added as an alternative, chosen with the `scripting-engine` key of the node configuration or the `AUTOMATO_SCRIPTING_ENGINE` environment variable. Js2Py was the default, and the fallback when the chosen engine could not be loaded.
- Core 1.1.2 (December 2026), after running QuickJS in production on every node, removed Js2Py, the key, the variable and the fallback. A `scripting-engine` key left in a configuration is ignored.

## Why it was removed

- It is unmaintained and tied to the Python bytecode: the PyPI release (0.74) works up to Python 3.11, a patched fork is needed up to 3.13, and neither works on 3.14 (see [Workarounds](#workarounds-for-new-python-versions)).
- The fork has the same version number as the PyPI release, so it had to be installed before the requirements, or pip kept the broken one.
- It is slow: on an armv7 router about 7.4 ms per evaluation, against 2.4 ms with QuickJS.
- It supports only ES5, and passes its own objects to the Python helpers instead of Python values.

Its advantage: it is pure Python, so it needs no wheel for the platform. Consider it (or another pure Python interpreter) only for a platform where `quickjs-ng` can't be built.

## Workarounds for new Python versions

### Why every Python release breaks it

Js2Py calls every function with two more arguments, `this` and `arguments`. The functions translated from JavaScript declare them, but many built-in ones, written in Python inside Js2Py, use the two names without declaring them: for these, Js2Py **rewrites the compiled bytecode** to add them (`fix_js_args()` and `append_arguments()` in `js2py/utils/injector.py`): it inserts the two local variables, turns the global accesses to those names into local ones (`LOAD_GLOBAL` to `LOAD_FAST`), and renumbers all the other variables. The bytecode is an internal detail of CPython and changes in every minor release, so this code must be adapted each time. At import Js2Py runs a check on itself: "Your python version made changes to the bytecode" comes from there.

Tested on 2026-12-24 with a small script (a function, `try`/`catch`, `map`):

| Python | Js2Py 0.74 (PyPI) | Fork `cc64a71` |
|---|---|---|
| 3.11 | works | works |
| 3.12 | fails (`KeyError`) | works |
| 3.13 | fails (bytecode check) | works |
| 3.14 | fails (bytecode check) | fails (`'int' object has no attribute 'to_primitive'`) |

### What the fork changes

The [fork of a-j-albert](https://github.com/a-j-albert/Js2Py) starts from the last upstream commit (`2e017b8`, November 2022, which already handles the 3.11 bytecode) and changes two files. The 3.12 fixes come from felixonmars.

- Python 3.12, `translators/translating_nodes.py`: `random.randrange(1e8)`, used to name the variable of a `catch`, becomes `randrange(int(1e8))`, as floats are no longer accepted.
- Python 3.12, `utils/injector.py`: `LOAD_ATTR` keeps a flag in the lowest bit of its argument, as `LOAD_GLOBAL` does since 3.11: the index of the name is the argument divided by 2.
- Python 3.13, `utils/injector.py`:
  - new instructions work on two variables at once (`LOAD_FAST_LOAD_FAST`, `STORE_FAST_LOAD_FAST`, `STORE_FAST_STORE_FAST`), with both indexes in one byte, 4 bits each. Both are renumbered, and the variables used by these instructions are moved right after the arguments, to keep their indexes below 16;
  - `dis` no longer lists the `CACHE` entries as instructions: they are written again after each instruction, and the self check fills the gaps in the same way;
  - the index of a closure variable (cell), beyond the local ones, is shifted by the number of added arguments.

Known weak points of the fork: a function with many variables used in pairs can still exceed the 4 bits, and the code that kept the names used by instructions other than `LOAD_GLOBAL` is commented out. The definitions of Automato never hit them, but it is a patch, not a complete port.

### What Automato did to install it

- The fork was pinned to a commit and installed from Git, so the Docker image needed `git`.
- It was installed **before** the requirements: it has the same version number as the PyPI release (0.74), so pip considers `Js2Py >= 0.60` satisfied. In the other order pip keeps the PyPI release, and the import fails.
- The Docker image was kept on Python 3.13. golconda, on Python 3.11, used the PyPI release with no patch.

## Differences from QuickJS

The QuickJS engine reproduces these behaviors of Js2Py on purpose, because definitions rely on them: Python `None` is `undefined`, object properties set to `undefined` are kept (as `None`), integral numbers are `int`.

Where they differed:

- the Python helpers received Js2Py values: `d()` always returned `-1`, `strftime()` without a format failed, `array_*()` failed;
- a `null` inside an object or a list (for example `{"battery": null}` in a JSON payload) was `undefined`; with QuickJS it is `null`, as in browsers. `== null` works on both, `=== null` and `typeof` do not;
- module exports values (for example `is_day`) kept the value of the last time the set of exports changed; with QuickJS they are updated at every call;
- both branches of a ternary in a `js:` expression could be evaluated (`js: false ? run() : null` called `run()`): the workaround was `jsf:` with an `if`;
- `script_exec` returned Js2Py objects, not Python values.
- the keys of an object converted to Python were in alphabetical order; with QuickJS they keep their order, as in JavaScript. It is visible where a whole object is written in a text (for example the sensor notification of `tasmota`).

## Getting it back

The last versions with both engines are core 1.1.1 (commit `d154b91`) and node 1.0.7 (commit `f5db875` of automato-node-py):

```sh
git show d154b91:src/automato/core/scripting_js2py.py   # the Js2Py engine
git show d154b91:src/automato/core/scripting_js.py      # the selector of the engine
git show d154b91:tests/test_scripting.py                # the same cases on both engines
```

The fork for Python 3.12 and 3.13, to install before the other requirements:

```sh
pip install 'Js2Py @ git+https://github.com/a-j-albert/Js2Py.git@cc64a715727f110b79310b8031e0ade9c501d5d3'
```
