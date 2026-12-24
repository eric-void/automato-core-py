# automato-core-py

Python implementation of Automato's shared core. Read `../AGENTS.md` and `../ARCHITECTURE.md` for workspace/protocol context.

## Layout

- `src/automato/core/system.py`: central entry registry, definition loading/export, MQTT topic matching, events/actions and lifecycle callbacks.
- `mqtt.py`: MQTT broker abstraction and message handling.
- `scripting_js.py`: evaluates embedded `js:`/`jsf:` definition snippets using QuickJS (`quickjs-ng`; Js2Py was removed in 1.1.2, see `docs/history/js2py.md`) and provides the script context/helper functions.
- `version.py`: core version; `MAJOR.MINOR` must match `../automato-core-js/src/automato/core/version.js` (see `../automato-core-js/docs/alignment.md#versions`). Bump `PATCH` in every change of `src/`, see the rule in `../AGENTS.md`.
- `notifications.py`, `utils.py`, `system_extra.py`: notification, shared utility, locale/logging support.
- `system_test.py`, `test.py`: core tests run by the node "live" test suite; docs contain glossary/event notes and examples.
- `tests/`: code-oriented unit tests (core without broker, see `tests/helpers.py`), run by `../automato-node-py/bin/unit-tests.sh`. The core must stay importable without the node package.

## Guidance

This is a protocol-defining implementation; changes to entry schemas, exported metadata, events/actions, topic matching or payloads can affect the node, JS core, clients and config. Keep JS behavior in `../automato-core-js/src/automato/core` aligned when the API/wire semantics are shared. The node adds runtime/module semantics around this core; avoid importing node-specific assumptions into it.

Dependencies listed in `requirements.txt` are paho-mqtt (>= 2.0; `mqtt.py` still accepts 1.x), quickjs-ng and python-dateutil. Use `PYTHONPATH=src` for source-tree imports where needed. Consult repository tests before changing behavior; do not assume stale docs are authoritative.
