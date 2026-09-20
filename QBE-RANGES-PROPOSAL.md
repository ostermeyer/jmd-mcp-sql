# QBE ranges — approved contract

Status: approved by Andreas and implemented on 2026-09-20.
This decision supersedes the initial AND-only proposal.

## Need and scope

Cowork's analysis pass needed comparable date windows and resorted to regular
expressions over ISO date strings. Repeated JMD keys cannot express two bounds.
The solution uses familiar SQL predicates in a JMD field value:

```jmd
#? Products
UnitPrice: BETWEEN 10 AND 50
```

```jmd
#? Orders
OrderDate: >=1997-01-01 AND <1997-05-01
ShipCountry: Germany
```

The freshly fetched JMD specification at
dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9 defines document structure and
leaves filter semantics to the application (section 13, appendix A.1).
This extends the server's application dialect, not JMD grammar. No library
or specification release is required.

## Semantics

- BETWEEN is inclusive. NOT BETWEEN and the existing ! negation apply SQL
  three-valued logic. SQLite evaluates BETWEEN directly.
- AND combines ordered comparisons on the same column. Either bound order
  and further ordered comparisons are accepted; the parser does not invent
  restrictions on the number or orientation of SQL comparisons.
- Each field resolves through the existing column namespace. Different
  fields still combine with AND. The existing ! prefix negates the complete
  predicate for that field.
- Keywords are case-insensitive. Endpoint values are JMD scalars bound as SQL
  parameters, never interpolated SQL expressions or column references.
- Connector words inside double-quoted endpoints remain literal. For example,
  name: BETWEEN "A AND B" AND "Z OR Z".
  Outer JMD quoting only encodes the whole field value; consistent with the
  existing library dialect, it does not disable operators.
- SQLite determines affinity, collation, NULL results and reversed bounds.
  A NULL endpoint is bound as NULL, without a server-side ordering rule.
  The existing single-comparison refusal for >null is unchanged.
- Date values receive no implicit conversion. Half-open fixed-width ISO text
  periods avoid assumptions about timestamp precision or the end of a day.
- Missing operands, malformed quoted endpoints and unsupported connectors in
  ranges receive a structured invalid_predicate error before SQL execution.
- No general OR/grouping grammar, field-to-field comparisons or date arithmetic
  is introduced. Multi-query analysis and local calculation remain normal.

SQLite references:
[BETWEEN](https://www.sqlite.org/lang_expr.html#the_between_operator),
[expressions and parameters](https://www.sqlite.org/lang_expr.html),
[date/time storage](https://www.sqlite.org/datatype3.html#date_and_time_datatype).

## Compatibility

Existing equality, contains and regex expressions keep their meaning. A
comparison containing an unquoted AND connector now uses the range grammar;
quote an operand to compare with text containing AND or OR. A literal equality
value beginning with BETWEEN now belongs to the new predicate vocabulary,
consistent with the existing operator-prefix dialect.

JMD duplicate-key, scalar and document-boundary validation remains in the
general parser. The range adapter receives decoded scalar values and delegates
ordinary predicates to the library. No raw SQL filter route is added.

## Qualification

Independent parameterized SQLite oracles cover numeric/text/date values,
inclusive/exclusive and reversed bounds, NULL rows and bounds (including
negation), quoted connector words, escaped quotes and injection-like values.
The same cases exercise plain, joined, grouped and joined/grouped reads.
Additional checks cover count, pagination and combination with other fields.
Malformed ranges are refused before SELECT and leave subsequent reads usable.

Capabilities and README expose both range forms. The spelling is grounded in
SQL and an observed analysis need; independent LLM usability qualification of
the new syntax remains outstanding.
