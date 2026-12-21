- [🟡 Dictionaries ](#dictionaries)
- [🟡 Loops \& list comprehension ](#loops)
- [🟡 Unpacking: `*` and `**` ](#unpacking)
- [🟡 Strings: `join`, f-strings, multi-line ](#strings)
- [🟡 Python vs. PySpark: where one ends ](#python-vs-pyspark)

<br><br>

# 🟡 Dictionaries <a id="dictionaries"></a><br>

A **dict** = pairs `key → value`.

```python
drop_rules = {
    "valid_id":    "customer_id IS NOT NULL",
    "valid_email": "email IS NOT NULL",
}
```

| Command | Result |
| --- | --- |
| `drop_rules["valid_id"]` | `'customer_id IS NOT NULL'` (value of one key) |
| `drop_rules.keys()` | `dict_keys(['valid_id', 'valid_email'])` |
| `drop_rules.values()` | `dict_values(['customer_id IS NOT NULL', 'email IS NOT NULL'])` |
| `drop_rules.items()` | `dict_items([('valid_id', 'customer_id IS NOT NULL'), ('valid_email', 'email IS NOT NULL')])`: pairs (tuples) |
| `list(drop_rules.values())` | `['customer_id IS NOT NULL', 'email IS NOT NULL']`: a real list |

- `.keys()`, `.values()`, `.items()` are **views**, not lists: you can loop over them, but they print as `dict_values([...])`. `list(...)` makes a list.
- A `dict_values` object is **one object**: put into a list without `*` it stays one item (see [Unpacking](#unpacking)).

<br><br>

# 🟡 Loops & list comprehension <a id="loops"></a><br>

**Loop over a dict: key and value at once**

```python
for k, v in drop_rules.items():
    print(k, v)
# valid_id customer_id IS NOT NULL
# valid_email email IS NOT NULL
```

`.items()` gives pairs `(key, value)`, `k, v` unpacks each pair into two variables.

**List comprehension = a loop that builds a list, in one line**

```python
[expression for item in collection]
```

```python
names = [k for k in drop_rules.keys()]                      # ['valid_id', 'valid_email']
upper = [v.upper() for v in drop_rules.values()]            # ['CUSTOMER_ID IS NOT NULL', 'EMAIL IS NOT NULL']
pairs = [f"{k}: {v}" for k, v in drop_rules.items()]        # ['valid_id: customer_id IS NOT NULL', ...]
```

The same as a normal loop:

```python
pairs = []
for k, v in drop_rules.items():
    pairs.append(f"{k}: {v}")
```

**Real example (quarantine, list of failed rules)**

```python
[sf.when(~sf.expr(rule), sf.lit(name)) for name, rule in all_rules.items()]
```

→ for every rule one `when` expression, i.e. a **Python list of Spark columns**.

<br><br>

# 🟡 Unpacking: `*` and `**` <a id="unpacking"></a><br>

| | Unpacks | Into |
| --- | --- | --- |
| `*` | anything you can loop over: list, tuple, `dict.values()` (on a dict itself → only the **keys**) | single items |
| `**` | a dict | `key: value` pairs |

**`*` inside a list**

```python
['_rescued_data IS NULL', drop_rules.values()]
# ['_rescued_data IS NULL', dict_values(['customer_id IS NOT NULL', 'email IS NOT NULL'])]   ← 2 items

['_rescued_data IS NULL', *drop_rules.values()]
# ['_rescued_data IS NULL', 'customer_id IS NOT NULL', 'email IS NOT NULL']                  ← 3 items
```

**`*` in a function call: list → separate arguments**

```python
sf.array(*[a, b, c])    # = sf.array(a, b, c)
```

**`**` inside a dict: merge dicts**

```python
all_rules = {"no_rescued": "_rescued_data IS NULL", **drop_rules}
# {'no_rescued': '_rescued_data IS NULL', 'valid_id': 'customer_id IS NOT NULL', 'valid_email': 'email IS NOT NULL'}
```

- `drop_rules` is **not changed**, a new dict is created.
- Same key twice → the **later** one wins.

<br><br>

# 🟡 Strings: `join`, f-strings, multi-line <a id="strings"></a><br>

**`join`: glue a list of strings with a separator**

```python
" AND ".join(drop_rules.values())
# 'customer_id IS NOT NULL AND email IS NOT NULL'
```

- The separator goes **between** items. `"AND".join(...)` without spaces → `'customer_id IS NOT NULLANDemail IS NOT NULL'`.
- Works on anything with strings you can loop over (`dict.values()` directly is fine). All items must be **strings**, otherwise `TypeError: sequence item 1: expected str instance, dict_values found`.

**f-string: insert values into text**

```python
cond = " AND ".join(drop_rules.values())
f"NOT ({cond})"                                   # 'NOT (customer_id IS NOT NULL AND email IS NOT NULL)'
"NOT ({})".format(cond)                           # the same, older style
f"NOT ({' AND '.join(drop_rules.values())})"      # expression directly inside { }
```

- Inside `{ }` you can write any Python expression.
- Inner quotes must differ from outer ones (`f"... {' AND '.join(...)} ..."`), at least before Python 3.12.

**Multi-line string: triple quotes**

```python
sql = f"""
    NOT ({cond})
    OR _rescued_data IS NOT NULL
"""
```

- Exactly **three** quotes: `"""`. With one `"` over several lines → `SyntaxError`. With four `""""` → one extra `"` ends up in the text.

<br><br>

# 🟡 Python vs. PySpark: where one ends <a id="python-vs-pyspark"></a><br>

Python **builds** things (text, lists), PySpark **runs** them on the data.

```python
.where(f"NOT ({' AND '.join(['_rescued_data IS NULL', *drop_rules.values()])})")
#        └────────────── pure Python: builds a SQL text ──────────────┘
# └ PySpark: .where gets the finished text and turns it into a condition
```

| Accepts SQL **text** | Needs a **Column** |
| --- | --- |
| `.where("...")` / `.filter("...")` | `sf.when(...)` |
| `.selectExpr("...")` | `sf.array(...)`, `sf.coalesce(...)`, most `sf.` functions |
| `sf.expr("...")`: text → Column | |

- **Python list** `[...]` ≠ **Spark array**. `sf.array(*python_list)` turns a list of columns into a Spark array column.
- Print what Python built before you run it: `print(f"NOT ({...})")` shows mistakes immediately, not only when the pipeline fails.
