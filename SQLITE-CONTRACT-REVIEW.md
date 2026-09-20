# SQLite contract review

Status: historical baseline audit and qualified implementation follow-ups.
The finding tables describe the audited baseline. The native-operation
proposals below are discussion material, not an approved implementation plan.
Audit date: 2026-09-18. Design refinement: 2026-09-19.
Owner of API decisions: Andreas.

## Current design direction

Andreas clarified that this is a JMD demonstration server oriented toward
generic SQL concepts, using SQLite for straightforward execution. QBE is
central. It supplies focused datasets which the LLM may combine and evaluate
across several calls; complex joins and grouping are optional conveniences.
Northwind's employee-of-the-month analysis exemplifies that workflow.
A comprehensive SQLite wrapper or SQL-in-JMD interface is not the goal.

Discovery uses read("# Capabilities") as a data document through the existing
read tool. Entity schemas remain #! documents. No describe tool is added.
Instructions and each tool description stay within 500 characters; returned
capabilities and schemas provide the detailed contract.

The earlier native-operation discussion must be assessed under this direction.
It identifies real semantic distinctions and defects, but does not mandate a
public JMD counterpart for every SQLite operation.

## Scope and verified baseline

The audit began from the SQLite-client premise, subsequently refined above.
SQLite remains the execution reference for the operations actually exposed.
Existing conveniences must be identified as client policy rather than
attributed to SQLite.

Fresh origin fetches at the beginning of this audit established:

| Repository | Branch / upstream | Commit | Ahead / behind |
| --- | --- | --- | --- |
| jmd-mcp-sql | main / origin/main | aa2e10aa73ed9316b3e0cc1852ff50865956cfb1 | 0 / 0 |
| jmd-spec | main / origin/main | dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9 | 0 / 0 |
| jmd-impl | main / origin/main | 4bdbb40ed5825b14604f0255434087b7d9ca0f18 | 0 / 0 |

All three worktrees were clean at baseline; no SQL submodules participate.
The SQL runtime dependency is the locked published jmd-format 0.10.3, not the
local jmd-impl checkout. The observations below used SQLite 3.53.1 through the
development environment. This is not a new release qualification.

Inputs: source review, the current fetched JMD specification, official SQLite
documentation, and Cowork's report
`~/.local/share/jmd-mcp-sql/qualification/REPORT-cowork-2026-09-18.md`.
Cowork IDs F01–F23 are retained below. N01–N07 are additional isolated probes.
The probes used fresh in-memory databases and did not modify Cowork fixtures,
runtime clones, Desktop registrations, or application source.

## Governing distinction

1. **Database semantics:** use the selected SQLite statement and its actual
   constraints, conflict handling, expressions, and transaction behavior.
2. **Transport:** represent that operation unambiguously in JMD, bind values,
   quote identifiers, preserve result values, and produce structured errors.
3. **Client policy:** defaults, automatic name guessing, schema reconciliation,
   regex implementations, pagination, and call-level transactions are choices.
   Do not conceal them behind claims of native SQLite behavior.

JMD v0.3.2 §§13–14 explicitly leave query and schema value semantics to the
application. The conventional filter and type languages are non-normative.
Consequently, compatibility with JMD does not require translating SQLite types
through a smaller, lossy generic type system. Canonical syntax and frontmatter
placement still apply.

There is one genuine contract tension to resolve: JMD §15 describes deletion by
resource identifiers and a complete deleted-resource response; SQLite DELETE
selects a set of rows. We must decide how the native operation is represented.
Accepting arbitrary predicates while pretending that exactly one resource was
deleted is not a satisfactory interpretation of either contract.

## Native operation mapping to discuss

| Area | Current behavior | SQLite-aligned direction |
| --- | --- | --- |
| Open | Python connection, schema inspection, then replace active connection | Preserve failed-open isolation; expose effective SQLite version and relevant connection settings. |
| Read / query | Data equality shortcut or QBE translated to a SELECT subset | State the supported SELECT subset; preserve SQL predicates and values without dropped conditions. |
| Write data | Always INSERT OR REPLACE, described as upsert | Distinguish INSERT, UPDATE, INSERT ... ON CONFLICT, and REPLACE explicitly. |
| Bulk write | One INSERT OR REPLACE per input row in a client transaction | State whether a call is one statement or a transaction of statements; preserve that distinction. |
| Delete | Equality predicates, fetch one old row, delete all matches | Agree on identifier versus set selection; return an accurate result for the chosen operation. |
| Schema write | CREATE if absent; otherwise additive ALTER; optional rebuild | Explicit CREATE / supported ALTER operations; treat rebuild as a separate multi-statement procedure. |
| Schema read | Approximate JMD types plus reconstructed constraint sections | Preserve authoritative SQL definitions and exact metadata; never imply lossless reconstruction from an approximation. |
| Result rows | Post-write rowid lookup or pre-delete fetch; several read shapes | Define one transport convention around actual statement results, including zero and multiple rows. |
| Errors | Safe structured boundary, sometimes generic SQLite diagnosis | Add known operation/object context and SQLite codes; keep exception stringification out. |

INSERT, UPDATE, and UPSERT are not interchangeable. UPDATE changes its SET
targets; UPSERT selects a DO UPDATE or DO NOTHING branch after a uniqueness
conflict, which need not involve the primary key.
See [INSERT](https://www.sqlite.org/lang_insert.html),
[UPDATE](https://www.sqlite.org/lang_update.html), and
[UPSERT](https://www.sqlite.org/lang_upsert.html).

REPLACE's removal of conflicting rows is intentional SQLite behavior. The
client issue is choosing it implicitly for every write and calling it upsert.
No automatic primary-key merge or duplicate-input rejection has been approved.
See [conflict resolution](https://www.sqlite.org/lang_conflict.html).

RETURNING is a useful native reference for mutation results, but not a promise
of the final database snapshot: it excludes later AFTER-trigger modifications
and does not describe every indirect effect. It also has restrictions for
virtual tables. The current post-write SELECT is not equivalent to RETURNING.
See [RETURNING](https://www.sqlite.org/lang_returning.html).

## Reassessment of Cowork's 23 findings

Classification: **defect** means an incorrect or misleading client operation;
**decision** means an unresolved API policy; **native** means SQLite behavior;
**scope** means an unsupported capability must be documented or rejected.
An item may span more than one category.

| ID | Classification | Assessment and disposition |
| --- | --- | --- |
| F01 | Native + decision | REPLACE deletes rows conflicting on UNIQUE as well as primary keys. Do not change SQLite's operation; remove the implicit operation choice through the agreed API. |
| F02 | Decision | Current bulk responses SELECT each row immediately after its insertion; they are not merely input echoes. Later rows can replace earlier ones. Native multi-row REPLACE RETURNING also reported both rows in our probe although only the second survived. A final-state-only result would be another policy, not a correction mandated by SQLite. |
| F03 | Report expectation corrected | One unique[] entry describes one constraint: `- a, b` produces UNIQUE(a,b). Two entries produce two constraints. Creation, schema read, and replay preserved the composite constraint in the probe. Explain the grouping; do not “fix” it into a different meaning. |
| F04 | Defect | Advertised `^pattern` no longer selects regex in jmd-format 0.10.3; `~re:` does. Align parser support and descriptions. Python full-match regex is itself an explicit client extension. |
| F05 | Defect | Unescaped quotes in introspection PRAGMA identifiers break schema access for the database. Shared identifier quoting or parameterized table-valued PRAGMAs must cover introspection as well as writes. |
| F06 | Defect in rebuild workflow + decision | Rebuild retains only dependencies redeclared by the caller. The helper is not native ALTER and does not implement SQLite's documented reconstruction procedure faithfully. Decide its scope and preservation contract. |
| F07 | Defect, high priority | Rebuild drops an existing `<table>__rebuild` object. A staging name collision must not authorize deleting an unrelated table. |
| F08 | Defect | Tool/document modes are insufficiently checked. A query document must not silently become inserted data; accepted modes must be explicit at each boundary. |
| F09 | Connection-policy decision | Declaring REFERENCES does not itself enable enforcement. Report effective foreign_keys and choose the connection policy explicitly; neither always-on nor always-off follows merely from “SQLite client.” |
| F10 | Validation defect; feature works | UNINDEXED modifies a declared FTS5 column. With order_ref declared, output contains `"order_ref" UNINDEXED`. A name appearing only in unindexed[] is currently ignored; reject that unresolved reference rather than invent a column. |
| F11 | Native + decision | REPLACE does not mean a partial UPDATE. Omitted values follow insertion/default rules. Expose UPDATE for that intention rather than reinterpret REPLACE. |
| F12 | Defect + scope | Ambiguous join diagnostics suggest qualification the namespace cannot resolve. Support the chosen qualified-reference form or stop recommending an unusable remedy. |
| F13 | Scope / documentation | Expression and AS support differs between ordinary projections and aggregate/join paths. Describe the actual subset; extend it using SQL semantics only after the representation is agreed. |
| F14 | Defect | Accepted join debug controls produce no useful debug output. Implement the advertised diagnostics or explicitly reject unsupported channels. |
| F15 | Decision + translation gap | Binding NULL to `= ?` produces SQL's unknown truth value, not an IS NULL test. Represent null predicates distinctly; do not call native equality defective or silently guess the user's operator. |
| F16 | Defect | count is activated by key presence even when false. Honor its documented value or reject an invalid value. |
| F17 | Decision + validation | Clamping page numbers and treating page-size 0 as unbounded are pagination policies, not SQLite LIMIT semantics. Define and validate the adapter; do not equate LIMIT 0 with unlimited. |
| F18 | Transport decision | Single, multiple, empty, and paged results use different shapes. Consistency is a JMD API decision, not a database behavior change. |
| F19 | Serialization defect | Schema output is manually assembled and does not canonically quote keys that need quoting. Roundtrip through the current JMD parser must preserve names and declarations. |
| F20 | Defect + scope | Existing-column changes are silently skipped by additive ALTER. Reject an unsupported requested change or execute its explicit native operation; a success response must not imply that it happened. |
| F21 | Introspection defect | Views and FTS shadow tables lose object-kind distinctions in the listing. Describe their actual kinds; any visibility filter is a separate documented choice. |
| F22 | Diagnostic gap | Safe generic SQLITE_ERROR text can be unhelpful. Add context already known by the client, without parsing or exposing str(exc), repr(exc), or exception args. |
| F23 | Error-classification decision | NOTADB identifies a bad database input, not automatically a server malfunction. Map it with operation context; HTTP-like status is a client convention, SQLite codes remain authoritative. |

SQLite exposes a REGEXP hook but supplies no default regex implementation;
our Python implementation therefore needs an explicit dialect contract.
SQL NULL and LIKE behavior likewise must not be hidden by misleading shorthand.
See [expressions](https://www.sqlite.org/lang_expr.html).
FTS5 UNINDEXED is a column option, as verified by our declared-column probe;
see [FTS5](https://www.sqlite.org/fts5.html#the_unindexed_column_option).

Foreign-key enforcement is a per-connection setting. Inspect it rather than
assuming its default, and apply configuration before transactions.
See [foreign keys](https://www.sqlite.org/foreignkeys.html).

SQLite's documented generalized schema-change procedure accounts for
dependencies and a noncolliding replacement name. Our helper omits essential
parts. Native ALTER capabilities also depend on runtime version: current docs
include SET/DROP NOT NULL added in 3.53.0, so the old blanket claim that SQLite
cannot alter an existing constraint is inaccurate.
See [ALTER TABLE](https://www.sqlite.org/lang_altertable.html).

## Additional confirmed defects and policies

All seven observations below were reproduced independently in fresh databases.

| ID | Setup / operation | Observed result | Consequence |
| --- | --- | --- | --- |
| N01 | Write into `item(key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID` | Error 400 / SQLITE_ERROR, but the inserted row is committed and in_transaction is false. | The response falsely suggests a failed write. Commit precedes the failing rowid-based echo lookup. |
| N02 | Rows (1,x), (2,x), (3,y); delete body `bucket: x` | Response contains only row 1; rows 1 and 2 are deleted. | Reported cardinality/content does not describe the mutation. Fix depends on the agreed delete representation, not on assuming a unique match. |
| N03 | Generated column `doubled AS (value * 2)` | SELECT * returns doubled=14, schema omits it, explicit select rejects it. | Introspection incorrectly restricts legal query columns. |
| N04 | Table Orders exists; request targets Order | Delete succeeds against Orders while its response is labeled Order. | Singular/plural guessing changes object identity. This is a client policy to remove under the proposed exact SQL-name mapping. |
| N05 | Real rowid column; write id=1,rowid=2, then id=2,rowid=99 | Second response reports the first row; both rows exist. | A user-defined rowid shadows the identifier assumed by the echo lookup. |
| N06 | Columns a,b with PRIMARY KEY(b,a); read schema and recreate | Recreated key order is (a,b). | SchemaInspector converts the PK ordinal to bool, losing key order. |
| N07 | TEXT DEFAULT 'CURRENT_TIMESTAMP'; read schema and recreate | Original inserts the literal text; recreated table inserts a timestamp. | Default serialization loses the distinction between SQL expressions and string literals. |

WITHOUT ROWID is an ordinary supported SQLite table form; last-insert-rowid
does not describe its inserts. See
[WITHOUT ROWID](https://www.sqlite.org/withoutrowid.html).
DELETE can affect a set; a preselected single row cannot stand for that set.
See [DELETE](https://www.sqlite.org/lang_delete.html).

For introspection, table_xinfo includes generated/hidden columns, table_list
distinguishes table/view/shadow/virtual, and the PK metadata contains ordinals.
Preserve that information rather than reconstructing it from a boolean.
See [PRAGMA metadata](https://www.sqlite.org/pragma.html#pragma_table_xinfo).

## Further source-level issues and limits

These observations are established in source review; their full behavioral
matrix was not exercised by the probes and they must not be counted as new
end-to-end test results.

- `_filters._condition_to_sql` returns an empty predicate for unknown operators;
  its caller omits them. This can broaden a query. Unsupported semantics should
  fail explicitly. Determine which inputs the current parser can deliver.
- `schema.resolve` combines plural guessing with incomplete case handling.
  SQL identifier resolution and grammatical singular/plural inference are
  different operations.
- `_schema_indexes._render_column_def` uses readonly to imply PRIMARY KEY and
  defaults an unrecognized type to TEXT. `_sql` also collapses declared SQLite
  types into generic types. That cannot be a lossless schema representation.
- `_ddl._quote_default` accepts a few keyword defaults and otherwise quotes
  strings; expression/literal distinctions need a faithful representation.
- The rebuild helper copies only common-named columns. With no common columns,
  it does not copy rows at all. Rename/data-migration semantics cannot be
  inferred from a replacement schema.
- Data write/delete reject every view before SQLite can decide. Views with
  INSTEAD OF triggers can support these operations. This is a client limitation,
  not a universal SQLite prohibition.
- Join output uses row dictionaries; duplicate result-column names need an
  explicit representation/alias policy to avoid losing values. This remains a
  targeted qualification item, not an independently reproduced finding here.
- The schema model does not preserve all features of external databases,
  including declared type spelling, generated definitions, table options,
  collations, and complete constraint detail. Schema read must not be advertised
  as a general-purpose lossless migration format in its present form.

SQLite type affinity is not equivalent to a rigid generic field type.
See [datatypes](https://www.sqlite.org/datatype3.html).
Views may be mutation targets through INSTEAD OF triggers.
See [CREATE TRIGGER](https://www.sqlite.org/lang_createtrigger.html).

## Decisions proposed for the API discussion

These are proposals, not newly approved behavior.

1. **Make native operations explicit.** Require an operation selection for
   writes rather than inferring insert/update/replace from key presence.
   Keep SQLite's vocabulary and conflict targets. The precise JMD control
   names and backward compatibility remain to be agreed.
2. **Expose SQL schema facts directly.** Keep original SQL definitions and
   structured SQLite metadata available. A summary may be convenient but must
   not silently serve as the source for destructive schema reconstruction.
   Separate CREATE and ALTER intentions instead of choosing from existence.
3. **Describe real mutation results.** Use native RETURNING where applicable,
   with its actual limitations, or an explicitly documented alternative.
   Do not require a final-state snapshot, a universal rowid, or an invented
   duplicate-primary-key policy. Resolve delete identifiers versus predicates
   together with single/collection response shapes.
4. **Make connection and transaction scope explicit.** Configure/report
   foreign_keys and relevant runtime capabilities. Preserve the existing
   atomic bulk contract while it remains the public contract; a future native
   conflict-policy API must describe its interaction with call-level rollback.
5. **Reduce implicit interpretation.** Remove grammatical table-name guessing;
   reject unsupported operators/options and ineffective schema changes.
   Define the accepted SQL expression subset and the optional regex extension.
6. **Treat rebuild as a migration procedure.** Decide whether to retain this
   helper at all. If retained, specify copied data, dependencies, transaction
   boundaries, and collision handling before implementing it further.

JMD still requires a representation; SQLite cannot choose the JMD field names,
output envelopes, or MCP tool split for us. “SQLite client” determines the
semantic reference, not every detail of the transport contract.

## Implementation order after the decisions

1. Correct misleading success/error outcomes and unintended object effects:
   N01/N05, N02, F07, identifier quoting, and tool-mode validation.
2. Implement the agreed mutation mapping and result contract; qualify native
   conflict behavior, triggers, zero/multiple results, and transaction failure.
3. Repair faithful introspection/schema transport: N03/N06/N07, object kinds,
   canonical identifiers, defaults, and explicit unsupported-schema handling.
4. Align query controls, supported expressions, diagnostics, and documentation.

Qualification should compare a JMD operation with its declared SQL equivalent
on independently initialized databases. Compare both results and persisted
state, including failures and later commits. Do not write regression tests
that merely entrench today's undocumented conveniences.

## Reproduction and validation

`sqlite_contract_probe.py` contains the exact setups and JMD inputs for N01–N07
and the F02/F03/F10 counterchecks. It prints observations as JSON lines; it is
not a passing conformance test suite and does not encode proposed semantics.

Run from this checkout:

```bash
uv run --locked ruff check .
uv run --locked mypy jmd_mcp_sql tests sqlite_contract_probe.py
uv run --locked python sqlite_contract_probe.py
```

The equivalent temporary-script run passed Ruff and strict Mypy on 41 source
files before executing. Exec run:
`7a9bbfba9557bbb6634002c08ac20b6d1aa885c9290864a5fbd74b1190232ed9`.
Exit 0, no stderr; SQLite 3.53.1. Exit 0 means observation collection completed,
not that the observed behavior was correct. N07's timestamp naturally varies.

The initial audit changed no application behavior. Subsequent implementation
is recorded below; running the probe against the working tree now reflects
those fixes rather than reproducing every original defect.

## Implementation follow-up: identifiers and operation boundaries

Andreas accepted SQLite-valid identifiers, including embedded double quotes,
and requested continuation. No restrictive identifier whitelist was introduced.
Before implementation, origin was fetched again for all three repositories:
the exact commits and ahead/behind counts above were unchanged. The SQL
checkout contained only the two untracked audit artifacts at that point.

Implemented and qualified in the development checkout:

- F05: shared SQL identifier quoting now covers table_info and both affected
  index_info paths, including SQLite-generated unique-index names.
- F19: table, database, index, trigger, view, and virtual-table schema responses
  use the JMD serializer instead of interpolating names and values into text.
- Stored-DDL parsing handles doubled double quotes in trigger, view, virtual
  table, and column names. Quoted names no longer split at embedded commas;
  virtual column names are distinguished from UNINDEXED modifiers and options.
- N06: primary-key ordinals are preserved and emitted in their declared order.
- F07: rebuild no longer drops an existing staging object. CREATE reports the
  collision and the transaction rolls back, preserving the original objects.
- F08: read accepts data/query/schema; write accepts data/schema; delete accepts
  delete/schema. Other modes produce a structured invalid_document_mode error
  before any database operation.

Validation: Ruff clean; strict Mypy clean on 43 files; **237 tests passed**,
including 23 added regression cases. The tests compare parsed JMD and native
SQLite metadata/data, exercise schema replay, and verify preservation after
a rejected mode or a rebuild collision with either a table or a view.
Final qualification run:
`a4cd69d980b3ce09b6bdce3ad2ae2e8cdea2328c19b8ff07f3846a9bcebc396b`.
All modified production modules remain below 500 lines. The previously
documented, unchanged _data_ops.py remains at 515 lines.

Remaining API boundary: a SQLite-valid name can contain a newline or have
leading/trailing whitespace, while a JMD root label cannot preserve all such
names. Database discovery now preserves those names as scalar values; direct
addressing needs an agreed representation beyond the current label shortcut.
Comma-separated column lists and dotted references have similar ambiguity.
This follow-up does not claim universal lossless identifier addressing or a
complete SQL DDL parser.

The operation-selection/result contract, rowid-dependent echoes (N01/N05),
delete cardinality (N02), generated-column metadata (N03), default-expression
roundtrips (N07), and the other open findings remain as listed above. A passing
suite for this slice does not close them. No commit, push, rollout, or new
version was made.

## Implementation follow-up: QBE analysis and Capabilities

On 2026-09-19, fresh origin fetches immediately before this work confirmed:

| Repository | Branch / upstream | Exact commit | Ahead / behind |
| --- | --- | --- | --- |
| jmd-mcp-sql | main / origin/main | aa2e10aa73ed9316b3e0cc1852ff50865956cfb1 | 0 / 0 |
| jmd-spec | main / origin/main | dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9 | 0 / 0 |
| jmd-impl | main / origin/main | 4bdbb40ed5825b14604f0255434087b7d9ca0f18 | 0 / 0 |

The existing uncommitted identifier/boundary slice was retained. SQL has no
participating submodules; the runtime dependency remains the locked published
jmd-format 0.10.3. No dependency or release version was changed.

Implemented:

- read("# Capabilities") provides a database-independent data document through
  the existing tool. It documents operation shapes, supported controls and
  QBE syntax, responses, schema conventions, analysis workflow and known limits.
  A real Capabilities table remains queryable with #? and inspectable with #!.
- The control catalogue derives from the same registry that supplies accepted
  frontmatter names to data/query and schema validation. Unknown schema controls
  are observable on reads/writes and refused on deletes.
- All four tool descriptions point to Capabilities. Actual emitted lengths:
  instructions 420; open 276; read 315; write 300; delete 294 characters.
- Simple, joined and aggregate reads share execution, count/paging, sorting
  validation and SQL/plan/timing diagnostics. count: false is honored; true
  retains the established count-only versus grouped-count distinction.
- QBE field projection works across query paths, including aggregate aliases.
  Joined-table columns are validated in the complete join namespace. Unsupported
  nested QBE predicates fail instead of silently becoming broader reads.
- Status and diagnostic metadata use JMD serialization, preserving scalar
  values, arbitrary diagnostic keys and multiline text. open rejects misplaced
  path metadata and incompatible document shapes.
- The Northwind regression combines employee names, paged monthly orders and
  batched detail queries outside the server. An independent SQL aggregate
  verifies the result. NORTHWIND-WALKTHROUGH.md explains the workflow and keeps
  the employee-selection criteria with the analyst.

Qualification: Ruff clean; strict Mypy clean on 50 source files; **264 tests
passed**. Full gate run:
f58b5af7e06a96979ac389266834b7142509d1d576155f91fb1bb21c66e8637c.
All production modules are now below 500 lines; _data_ops.py shrank to 429.

An isolated stdio MCP diagnostic launched the development checkout's absolute
.venv/bin/jmd-mcp-sql entry point directly, with only HOME, LOGNAME, PATH, SHELL
and USER. It used an already-created disposable pytest database. initialize,
tools/list (exactly open/read/write/delete) and read("# Capabilities") succeeded;
the response was a data document with no MCP error. The client closed the
process normally. MCP-client run: bc60bd9815f947508216bcb7202c5307.
No client registration or runtime clone was changed.

This qualifies the discovery/read slice, not the entire earlier audit.
Write operation selection, mutation echoes, delete cardinality, generated
columns, default reconstruction, NULL predicate support, schema dependency
preservation and identifier-addressing limitations remain open. Aggregates and
joins retain their documented subset; this is not a complete SQL compiler.
No commit, push, rollout or publication was performed.

## Implementation follow-up: QBE predicates and result namespaces

The preceding slice was subsequently committed on Andreas's request as
2ef0a38231e52ffdffdc88c80eaf7154d8a86166. Before this follow-up,
fresh origin fetches established the following baseline on 2026-09-19:

| Repository | Branch / upstream | Exact local commit | Ahead / behind |
| --- | --- | --- | --- |
| jmd-mcp-sql | main / origin/main | 2ef0a38231e52ffdffdc88c80eaf7154d8a86166 | 1 / 0 |
| jmd-spec | main / origin/main | dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9 | 0 / 0 |
| jmd-impl | main / origin/main | 4bdbb40ed5825b14604f0255434087b7d9ca0f18 | 0 / 0 |

SQL origin/main remained aa2e10aa73ed9316b3e0cc1852ff50865956cfb1,
an ancestor of the local commit; there was no divergence. The SQL worktree
was clean. No submodules participate; the locked runtime dependency remains
published jmd-format 0.10.3. No dependency or release version changed.

Implemented:

- A shared column namespace now validates projections, filters, sorting,
  grouping and aggregate results. Aggregate names are retained during
  compilation instead of reconstructed from SQL text.
- Joined keys are coalesced only when every occurrence is constrained equal.
  Other ambiguous names and duplicate aggregate outputs fail explicitly.
  Count-only queries need not materialize ambiguous data columns.
- Result dictionaries are built by position. SQLite Row's case-insensitive
  named lookup can otherwise return the wrong value for case-distinct output
  names. Duplicate exact output names are rejected before conversion.
- HAVING terms are validated completely, including malformed/empty terms,
  unknown outputs and placement without aggregation. Conditions refer to
  compiled result expressions, avoiding aliases that shadow source columns.
- Regex patterns are compiled before SQL execution, including against empty
  tables. Invalid patterns never fall back to equality. NULL regex operands
  retain SQL unknown truth values.
- Null equality uses IS NULL, negation uses SQL NOT, and null alternatives
  explicitly include IS NULL. Quoted "null" remains text. Ordering against
  null is refused. Exact data lookups share null equality; mutation predicates
  retain their previous contract pending the mutation discussion.
- Contains escapes LIKE's wildcard characters, so percent and underscore
  are literal substring characters. SQLite's default ASCII case folding is
  documented; general Unicode case folding is not claimed.
- Arithmetic uses a bounded syntax tree with resolved identifiers and trusted
  operators, replacing text substitution. Original Unicode identifier spelling
  is preserved despite Python AST normalization. This retains the existing
  joined-aggregate subset; it does not introduce arbitrary SQL expressions.
- Query structure now goes through the general JMD parser before the library's
  conventional filter parser. This preserves quoted field names, rejects
  duplicate fields and multiple roots, and correctly distinguishes an empty
  body value (empty string) from null. Bare true flags belong to frontmatter,
  not to the query body. Nested relational predicates remain unsupported.
- Wildcard projection cannot suppress validation of an explicit unknown field.
  Capabilities, README and CHANGELOG describe the resulting contract.

The structural interpretation follows JMD v0.3.2 section 13 and the adopted
conventional filter language in appendix A. SQLite remains the execution
reference for NULL, NOT and LIKE; see
[expressions](https://www.sqlite.org/lang_expr.html).
The optional regex dialect is Python
[regular expressions](https://docs.python.org/3/library/re.html), full-match.

Qualification: Ruff clean; strict Mypy clean on 56 source files; **374 tests
passed**. Final full gate run:
a946c3430940cf8583c42e3eace75d834b16ea85c7bf34e339ebac09685d7367.
The 110 additional cases cover ordinary, joined, grouped and joined/grouped
queries, empty inputs, invalid predicates, ambiguous names, aggregate aliases,
literal wildcards, Unicode identifiers and preservation of result values.
All production modules remain below 500 lines; the largest is _ddl.py at 483.

This closes the selected QBE predicate/namespace slice. It does not close the
mutation operation/result contract, rowid-dependent echoes, delete cardinality,
generated-column discovery, default reconstruction, schema dependencies or
the previously documented identifier-addressing limits. Comma-separated
control lists remain a limited grammar, not a general SQL expression parser.
No jmd-impl source, runtime clone or client configuration was changed.
This follow-up remains uncommitted; no push, rollout or publication occurred.


## Cowork follow-up: consistency and schema discovery (2026-09-20)

Before implementation, fresh origin fetches confirmed these exact baselines:

| Repository | Branch / upstream | Local commit | Ahead / behind |
| --- | --- | --- | --- |
| jmd-mcp-sql | main / origin/main | bd002752f89633e41d87064252b868a7365808d5 | 2 / 0 |
| jmd-spec | main / origin/main | dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9 | 0 / 0 |
| jmd-impl | main / origin/main | 4bdbb40ed5825b14604f0255434087b7d9ca0f18 | 0 / 0 |

SQL origin/main remained aa2e10aa73ed9316b3e0cc1852ff50865956cfb1,
an ancestor of HEAD. The SQL worktree was clean. There are no participating
submodules. The runtime dependency remains locked jmd-format 0.10.3; no
dependency, published-state or version-selection work was involved.

Andreas agreed that the independent Cowork pass supports the intended
multi-query/local-analysis workflow. Fetching 136 projected rows and calculating
locally is not by itself a server defect or a reason to implement full SQL.
He then approved the concrete API correction: tables[] and table-count contain
only tables; views[] lists views separately in both open and #! Database.

Implemented and qualified:

- U-3: single-table and joined aggregates use the same existing expression
  compiler. No additional arithmetic operators or function grammar were added.
  Native SQLite comparisons cover sum/avg/min/max, arithmetic, NULLs, HAVING,
  output sorting and invalid expressions on both paths.
- U-5: CHECK extraction now scans stored SQL tokens and nesting, independent of
  column/table placement, while ignoring quoted content and SQL comments.
  General expressions retain their SQL text. Only complete, safely representable
  string IN-lists become enum shorthand; another constraint on the same column
  is retained. Commas, pipes, spaces, apostrophes or parentheses in enum values
  no longer get approximated by splitting a regex capture.
- CHECK replay handles a trailing SQL line comment before the closing
  parenthesis. This related renderer issue became visible in the new
  column/table constraint roundtrip tests.
- U-6: a shared object-name partition supplies open, database schema discovery
  and unknown-object errors. Views remain queryable. Both overview arrays are
  present even when one is empty; table-count counts tables only.
- U-4/U-7/N-1: Capabilities and README explain actual names in comma-separated
  controls, external-DDL cache refresh by reopening the path, and repetition of
  one-side measures under a one-to-many join.
- U-1/U-2: existing filter/expression limits and the local-computation workflow
  are explicit. QBE-RANGES-PROPOSAL.md contains an unimplemented API proposal,
  including compatibility considerations. No range, cross-column predicate or
  date-arithmetic syntax was introduced.

The constraint tests compare native SQLite acceptance/rejection before and
after schema replay. They include nested calls, comments, named constraints,
quoted names, enum punctuation, multiple checks and equivalent column/table
declarations. This is focused CHECK preservation, not a complete DDL parser
or a claim that general schema replay is lossless.
Reference: [SQLite CREATE TABLE](https://www.sqlite.org/lang_createtable.html)
and [SQL comments](https://www.sqlite.org/lang_comment.html).

Final qualification: Ruff clean, strict Mypy clean on 59 files, **404 tests
passed** (30 added cases). Exec run:
87993db0b36323bfd7580bfc4166fb51e887e14ebf3a4e53ee7165ee431820af.
All production modules are under500lines; the largest is _ddl.py at432.

An isolated direct-entry-point MCP smoke used the registered development
executable, the existing Northwind qualification database and only Desktop's
five environment variables. open("# Database") returned table-count13,
13 tables and17 views, isErrorfalse. Exactly four tools were advertised.
Instructions/tool lengths remain420 /276 /315 /300 /294 characters.
Run aa0aae1caf19481abcc2e38f42be289f ended normally via client close.
No Desktop process was restarted and no registration or runtime clone changed.

### Schema-name collision found during the 404-test follow-up

The following records the pre-decision finding. The approved namespace fix
and its qualification are recorded in the next section.

A real column named check collides with the check[] metadata section because
both occupy the same JMD object namespace. Minimal source:

```sql
CREATE TABLE Collision ("check" TEXT, n INTEGER CHECK(n > 0));
```

read("#! Collision") cannot contain both the scalar check declaration and the
check array. The metadata assignment overwrites the column declaration; replay
can therefore omit a real column. Isolated in-memory reproduction
aeeab3dc7e2a4d0cb35b469c2f26c391c386be5a201884b18dd62767212c0097
confirmed a successful creation response followed by replayed-columns ['n'].
The same structural question applies to other schema section names. The compound lexical test initially exposed this
collision alongside the trailing-comment renderer issue; its CHECK-token
quoting case now uses an uppercase column name to isolate lexical behavior
from the separate, documented API limitation.

No identifier whitelist, reserved-name policy or replacement schema structure
was silently introduced. Capabilities and README disclose the limitation.
A faithful representation or an explicit refusal policy needs a separate
decision. The earlier mutation-result, generated-column, default-expression
and dependency-preservation findings remain open.

All changes in this follow-up are saved but uncommitted. No push, publication
or production rollout occurred. Claude Desktop remains registered from the
Workspace checkout by Andreas's qualification exception; a subsequent restart
will load these development changes.

## Approved schema namespaces and SQL ranges — 2026-09-20

Andreas concluded both API discussions and authorized implementation.

### Verified baseline

Fresh origin fetches before implementation confirmed:
- SQL main bd002752f89633e41d87064252b868a7365808d5, tracking origin/main
  aa2e10aa73ed9316b3e0cc1852ff50865956cfb1; ahead 2, behind 0. Upstream is an
  ancestor; no divergence.
- Spec main/origin/main dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9,
  ahead 0, behind 0.
- Implementation main/origin/main 4bdbb40ed5825b14604f0255434087b7d9ca0f18,
  ahead 0, behind 0.
- No participating submodules. Runtime dependencies remain locked to published
  jmd-format 0.10.3. This slice changes neither dependencies nor release state.

The existing uncommitted 404-test follow-up was retained throughout.

### Implemented contract

All table columns are under ## columns. Table constraints are under
## constraints, with arrays at depth three, e.g. ### check[].
The separation applies to ordinary and virtual tables, schema discovery and
create/add/rebuild inputs. Virtual-table and inline DDL metadata remain at the
root. Dedicated Index/Trigger/View resource documents retain their own shape.
Legacy flat declarations receive explicit placement guidance. Public JMD has
no dunder aliases or identifier whitelist.

The new tests replay metadata-like column names alongside actual composite
primary keys, UNIQUE, CHECK and foreign keys, and compare SQLite enforcement.
FTS module metadata and inline Index/Trigger arrays cannot consume column names.
Existing schema tests and the diagnostic probe use the approved new format.

QBE accepts inclusive BETWEEN / NOT BETWEEN, existing ! negation, and
AND-combined ordered comparisons on one field. Operands are bound scalars;
SQLite decides affinity, collation, NULL logic and reversed bounds. Quoted
operands retain connector words and escaped quotes. No date conversion,
field-reference operands or raw SQL predicate route was introduced.
See QBE-RANGES-PROPOSAL.md for the approved contract and compatibility details.

Capabilities, README and CHANGELOG now explain the scopes and range syntax.
The executable Capabilities example uses a half-open Northwind month.

### Qualification

Final gate:
714398a3e061633a49108c4b3b62e7b7ab18e8f934eb698d6ca17d711fa4b381

Ruff clean; strict Mypy clean on 62 files; **549 tests passed**.
145 cases were added beyond the preceding 404-test state. Independent SQL
oracles exercise ordinary, joined, grouped and joined/grouped ranges; malformed
predicates fail before SELECT. Count, pagination, additional fields, NULL
endpoints and negation are covered. All production modules remain below 500
lines (largest: _ddl.py, 432).

Direct MCP smoke d3a8dd21e08d4256bec6d5ad4ef0d039 used the Workspace executable
without uv and an empty base environment with only HOME, LOGNAME, PATH, SHELL,
USER. A July 1997 half-open Orders query returned total 33 and the first three
rows (10585, 10586, 10587), isError false. The process closed normally.
Exactly four tools were advertised. Instructions / open / read / write /
delete lengths were 420 / 276 / 315 / 300 / 294, all below 500 characters.

Changes are saved and uncommitted. No push, deployment, Desktop restart,
registration change or message to Cowork occurred. Independent LLM usability
qualification of the new syntax remains outstanding. Previously deferred
mutation-result, generated-column, default-expression and dependency behavior
is not claimed resolved by this slice.

### Commit gate and Cowork handoff — 2026-09-20

Andreas requested a fresh commit for Claude's next qualification and authorized
a detailed Memory Message, including his decision about QBE expressiveness.
Fresh origin fetches reconfirmed all three exact baselines above, with no
remote changes or divergence. All editor buffers were saved. Mandatory
pre-commit Ruff and strict Mypy passed in run
a0c0921a8c8adbd13e891f76d0fe081bcdf22514348035540ec368cb637f47e7.
The unchanged implementation already passed the 549-test gate recorded above.

The Desktop registration was read back: it still uses the absolute Workspace
entry point without uv and the Northwind qualification database. Its actual
Memory incarnation remains claude. The handoff will identify the resulting
commit and require a Desktop restart before testing, followed by discovery
and behavior checks for stale server processes. The test assignment and
commit identity will be recorded in the existing QBE qualification Initiative.
