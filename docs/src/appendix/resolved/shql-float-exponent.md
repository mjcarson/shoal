# 29. SHQL rejected exponent notation with a misleading error

Fixed on 2026-12-25. The page's old title is the defect: an exponent is part of a float now, and a float written wrong is refused by the form it should take.

## Symptom

No float could be written with an exponent, and none of the ways of writing one wrong said so:

| Query | Refused before with | Now |
| --- | --- | --- |
| `WHERE rating = 1e9` | `Unexpected trailing input: 'e9'` | The float `1e9` |
| `WHERE rating = 5.` | `Unexpected trailing input: '.'` | `a float has digits on both sides of its point`, on `5.`, and `5.0` offered |
| `WHERE rating = .5` | `Expected a value for field 'rating'`, on the rest of the query | The same, on `.5`, and `0.5` offered |

A write said `Expected a value` for `1e9` and `.5`, pointing at the first character, and took the `5` of `5.` and blamed the point, as a `SELECT` did.

## Cause

`float_number` (`shoal-proto/src/shared/queries/parser.rs`) took digits, a point and digits. Where that failed, `number` fell back to the integer the text begins with, so
`1e9` was a whole `1` and a leftover `e9`, which the end-of-input check blamed as though it had nothing to do with the number. The grammar took a prefix of what was meant.

Completion made the same cut. Its tokens ended a number at the `e`, so `2.5e-3` was a number, a name and a number, and nothing was offered after one.

## Evidence

**Reproduced**, by tests written first and run at 67603fbf:

```text
Failed to parse 'SELECT * FROM Movie WHERE rating = 1e9 LIMIT 1': SHQL parse error at positions 36-46: Unexpected trailing input: 'e9 LIMIT 1'

SELECT * FROM Movie WHERE rating = .5 AND id = 1: SHQL parse error at positions 35-48: Expected a value for field 'rating', which must be a
quoted string, a number, a boolean, or null

assertion `left == right` failed: SELECT * FROM Movie WHERE id = 1e9
  left: Nothing
 right: Continuation
```

The item said `5.` failed with `Expected a value`. Run, it was trailing input as `1e9` was: `Unexpected trailing input: '.'`. `1e400` was too, `'e400'`.

## The fix

- **`float_number` takes an exponent**, `e` or `E`, a sign and digits, after a point's digits or with no point at all. `1e9` is a float however whole it is.
- **A float written wrong is refused before a value is read.** [`RefusedNumber`](code:shoal-proto/src/shared/queries/parser.rs::RefusedNumber) reads the whole number at the front
  of the text and says which of three things is wrong with it: no digits on a side of its point, no digits in its exponent, or larger than an `f64` holds. A read's values and
  a write's both ask it, so an `IN` list, a range, an `IF` and a cell being edited in shoalctl are refused alike, and the number alone is blamed.
- **`.5` and `5.` carry [the fix](../../api/shql.md#the-fix-a-refusal-carries)** they imply, `0.5` and `5.0`, unless something else is wrong with the number too.
- **Completion's tokens keep an exponent with its number**, its sign included.
- **shoalctl holds back a number a digit more would make whole** while it is typed (`number_goes_on` in `shoalctl/src/components/tab/diagnosis.rs`): a `5.`, a `1e` or a `1e-` at the
  cursor. A `.5` is marked at once, since nothing typed after it mends it.

## Alternatives rejected

- **An exponent in `float_number` and nothing else**, as the item suggested. `1e400` is a float in form that no `f64` holds, so it would have fallen back to the integer `1` and
  blamed `e400`: the same defect, one number further on. `5.` and `1e` would have stayed as they were.
- **Taking `.5` and `5.` as floats.** `5.` is how `5.5` looks half typed, and a statement prints one way. The refusal offers the number that was meant.
- **Reading `1e9` as an integer where its field is one.** The parser knows no field's type, and `1.5e0` would then depend on its digits.
- **Printing a float by its exponent.** What is printed parses back as it was before, so nothing that compares a statement's text changes.

## Invariants to uphold

- **A number is refused before `value` is asked for one.** `number` still falls back to an integer, so whatever reads a value elsewhere must ask `RefusedNumber::read` first.
- **`RefusedNumber::read` refuses nothing `value` would read whole**, nor any text with no digit in it.
- **A new form of literal is changed in four places**: the parser, `RefusedNumber` where it is a number's, completion's `tokenize`, and shoalctl's rule for what is half typed.
- **A statement is printed with no exponent**, though one is read.

## Still open

- A whole number's field refuses `1e9` as a type mismatch, on all of `1e9`. It says what the type is and does not offer `1000000000`.
- The fix of `5.` is `5.0` whatever its field, since the parser knows no types, so a whole number's field then refuses that by its type.
- ~~An integer past a `u64` is still refused as `Expected a value`, with nothing said of its size.~~ One is read since [F183](../../features/shql-wide-integers.md), and one past a `u128` is refused as larger
  than any integer type holds.

## Tests

| Test | What breaks without the fix |
| --- | --- |
| `parses_floats_with_an_exponent` (`shoal-proto/src/shared/queries/parser/tests.rs`) | No exponent is read, of either case or sign, in a comparison, an `IN` list or a range |
| `a_malformed_float_is_refused_by_the_form_it_takes` (same) | A malformed float is blamed on what follows its integer, with nothing said of its form and no fix. It fails too if `1e400` falls back to `1` |
| `a_malformed_write_is_refused_where_it_is_wrong` (`shoal-proto/src/shared/queries/parser/write/tests.rs`) | A write says only that it expected a value |
| `a_literal_on_its_own_is_the_whole_text` (same) | A cell's literal takes no exponent, or is printed with one |
| `an_exponent_is_part_of_its_number` (`shoal-proto/src/shared/queries/parser/complete/tests.rs`) | Nothing is offered after a number with an exponent |
| `a_float_binds_with_its_exponent` (`shoal-client-check/tests/client_half.rs`) | `1e9` and `2.5e-3` bind to no filter and set no field, and `.5` names no form |
| `no_beginning_of_a_good_statement_is_a_mistake` (`shoalctl/tests/diagnosis.rs`) | A write that gives a float its exponent does not run. Without `number_goes_on`, a `1e-` is marked while it is typed |
| `a_mistake_is_marked_where_it_is` (same) | Only the point of a `.5` is marked. It fails too if a whole number is held back as half typed |
| `a_statement_inside_another_is_fixed_in_place` (`shoalctl/tests/fixes.rs`) | `.5` under an `EXPLAIN` and `5.` under a `WATCH` are offered no fix |

## Related

- [27. SHQL could not express a string containing a single quote](shql-quote-escape.md), the other literal the grammar lacked
- [49. The commonest parse errors were blamed on the whole query](coarse-parse-error-spans.md)
- [SHQL](../../api/shql.md)
