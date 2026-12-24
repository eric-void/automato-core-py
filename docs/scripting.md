# Scripting in definitions

[Documentation index](README.md)

Definitions contain small JavaScript snippets: event expressions, action payloads, conditions, payload transformations, notification handlers. The same definition is read by Python nodes and JavaScript clients, so the language is JavaScript in both: the Python core runs it with [QuickJS](#engine-of-the-python-core), the JavaScript core natively.

## Two forms

| Prefix | Form | Example |
|---|---|---|
| `js:` | An expression, whose value is the result | `js:({value: payload['t'], 'value:unit': '°C'})` |
| `jsf:` | The body of a function, with `return` | `jsf:if (!payload) return null; return {value: payload.length}` |

A string without prefix is evaluated as an expression where code is expected (`"({value: payload})"`), but the prefix makes the intent clear. An object literal must be wrapped in parentheses in the `js:` form.

Init code of actions and passthroughs (`js:params['port'] = '1'`) is executed as statements: changes to `params` are kept.

## Variables

Variables available depend on where the code runs:

| Where | Variables |
|---|---|
| Publish rule `events`, `payload_transform`, `notify_handler`, `notify_if` | `topic`, `payload`, `matches` |
| Topic rule payload filter `[js: ...]` | `topic`, `payload`, `matches` |
| Event conditions `entry.event(...)` | `params`, `changed_params`, `keys` |
| Action `init`, `topic`, `payload` | `params` |

`payload` is the decoded payload: JSON objects and arrays are already parsed, other payloads are strings.

## Helper functions

Available in every snippet, in both cores:

| Function | Description |
|---|---|
| `now` | Current timestamp, in seconds |
| `d(duration)` | Seconds of a duration string: `d('10m')` is 600 |
| `t(value)` | Timestamp, in seconds, of a date (ISO 8601 string, seconds or milliseconds) |
| `strftime(timestamp, format)` | Formats a timestamp, default format `%Y-%m-%d %H:%M:%S` |
| `round(n, digits)` | Rounds a number |
| `array_sum(a)`, `array_avg(a)`, `array_min(a)`, `array_max(a)` | Aggregates of a list |
| `is_dict(v)`, `is_array(v)` | Type checks |
| `camel_to_snake_case(s)` | `powerFactor` → `power_factor` |
| `payload_transfer(base, payload, keys, empty_result)` | Copies `keys` of `payload` into a copy of `base`: a list of keys, or an object `{ key: new_name }` to rename them (an empty name keeps the key). Returns `empty_result` (default `null`, so no event) if no key is found |
| `uniqid()` | A random id |
| `print(v)` | Logs a value |
| `str(v)` | Converts to string (Python core only) |
| `_(text)` | Translation placeholder |

Nodes can add more variables through module **exports** (for example a module that keeps `is_day` updated).

## Writing portable snippets

The same snippet runs on the Python core (with [QuickJS](#engine-of-the-python-core)) and in browsers. To stay safe:

- use only syntax and methods supported by the browsers of your clients: QuickJS accepts ES2023 (arrow functions, spread, `?.`, `??`, ...), an old tablet may not;
- return plain objects, lists, strings and numbers;
- keep expressions short and deterministic: they run for every message on slow nodes too.

The parity test of [automato-core-js](https://github.com/eric-void/automato-core-js) runs the same definitions on both cores: add a case there when relying on a less common construct.

## Engine of the Python core

The Python core evaluates the snippets with [QuickJS](https://github.com/quickjs-ng/quickjs), through the [quickjs-ng](https://pypi.org/project/quickjs-ng/) package. It is a C extension: on a platform without a PyPI wheel it must be built (see [QuickJS on OpenWrt](https://github.com/eric-void/automato-node-py/blob/master/docs/installation.md#quickjs-on-openwrt)). Without it the node does not start.

How values cross the boundary between Python and JavaScript:

- a whole variable set to Python `None` (as an empty `payload`) is `undefined`; a `null` inside an object or a list (for example `{"battery": null}` in a JSON payload) is `null`, as in browsers. `== null` works for both;
- object properties set to `undefined` are returned as `None`, `NaN` and `Infinity` are kept;
- integral numbers are returned as `int`;
- the Python helpers receive Python values;
- module exports values (for example `is_day`) are updated at every call.

Until core 1.1.1 the default engine was Js2Py: see [Js2Py](history/js2py.md) for its history and differences.
