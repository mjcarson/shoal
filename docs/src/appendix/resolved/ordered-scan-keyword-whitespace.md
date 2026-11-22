# 437. An ordered SCAN whose keyword came after whitespace that is not ASCII panicked its parser

## Symptom

SHQL's ordered `SCAN <table> UNDER .. [FROM ..] [TO ..]` ([F169](../../features/shql-ordered-scan.md)) was parsed by
looking for each keyword past any whitespace, then reading its clause. A statement whose `UNDER`, `FROM` or `TO` came
after whitespace that is not ASCII, an ideographic space or a no-break space, **panicked the parser** on a slice inside
a character, in the client that parsed it, shoalctl's query tab among them.

## Cause

The caller found a keyword with `str::trim_start`, which skips every Unicode whitespace, and `ordered_clause` skipped
only ASCII whitespace before slicing the keyword's length off its input. Past a multibyte space the slice began inside
the character.

## Evidence

**Reproduced before the fix**, found by M27's review (2026-11-22). `an_ordered_scans_keyword_after_unicode_whitespace_never_panics`
parses five such statements:

```text
panicked at shoal-proto/src/shared/queries/parser.rs:1731:20:
start byte index 5 is not a char boundary; it is inside '\u{3000}' (bytes 3..6 of string)
```

## The fix

`ordered_clause` skips the whitespace its caller skipped, by `trim_start`, and checks the keyword is there
(`starts_with_keyword`, which slices only on a character's boundary) before it takes the keyword's length; a statement
whose keyword is not there is refused by name with where it went wrong.

## Alternatives rejected

- **ASCII whitespace alone in both places**: a statement typed with a no-break space, which a terminal's paste
  produces, would be refused as an unknown keyword rather than read.

## Invariants to uphold

- **A keyword is sliced off only where it was found**, past the same whitespace its finder skipped.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_scans_keyword_after_unicode_whitespace_never_panics` (`shoal-proto/src/shared/queries/parser/tests.rs`) | A keyword after an ideographic or no-break space panics the parser |

## Related

- [F169](../../features/shql-ordered-scan.md), the statement.
