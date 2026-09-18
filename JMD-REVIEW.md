# JMD alignment review

Review and implementation date: 2026-09-18. Andreas authorized the first
implementation slice, explicitly requiring removal of exception stringification.
The dependency, error-boundary, parser-compatibility, modularization and
state-preservation work described below is implemented and uncommitted.
The broader result/control API decisions remain open. No client registration,
runtime deployment, release, commit or push was performed.

## Implemented slice and qualification

- Use published jmd-format>=0.10.3 and MCP>=1.26,<2; remove the editable sibling
  override and sibling Mypy search path. uv.lock changes with the declaration.
  A locked sync succeeds and installs JMD 0.10.3 / MCP 1.26.0.
- Centralize tool exception boundaries in _errors.py. Expected RequestError
  fields, JMD parser location/category, and SQLite result codes remain data.
  No str(exc), repr(exc), exception interpolation, or exception args are used
  for public responses. Unknown exceptions retain tracebacks in the server log
  and return a constant status-500 internal_error document.
- Adapt table schemas to the current specialized JMD parser: column declarations
  are parsed separately from SQL-specific generic data-array sections.
  After repairing the initial Mypy issue, the original suite had 25 failures
  and 159 passes against JMD 0.10.3; the adaptation restores all 184 tests.
- Validate the entire bulk-insert batch before writing; use a connection
  transaction to roll back failures during execution. Establish and inspect
  a replacement database connection before closing the active one.
- Split schema operations by table/index/trigger/view/rebuild responsibilities,
  query operations by dispatch/join/aggregation/result/namespace responsibilities,
  and the large translator test module by test topic. All modules are below
  750 lines. _data_ops.py remains 515 lines because its ordinary single/bulk
  CRUD paths share dispatch, validation and rendering; its contract will be
  revisited with the result/control API rather than fragmented in this slice.
- CI installs from uv.lock and runs Ruff and strict Mypy before pytest.
  The matrix remains Python 3.10–3.13.

Local qualification uses Python 3.13.15, JMD 0.10.3 and MCP 1.26.0:
Ruff clean; strict Mypy clean across 40 files; **214 tests passed** (30 new).
Run: 4ab52952bb72152d9cb5ad8cdeb6e761d466bf46b8428ce0d2c18fc3f88633a4.
The other CI Python versions have not been executed locally.

The new tests cover all four exception boundaries, structured parser/domain/
SQLite fields, absence of exception-text rendering, failed-open preservation,
bulk prevalidation, execution rollback, and successful replacement/commit.
MCP smoke qualification starts the absolute development .venv entry point
without uv and with only HOME, LOGNAME, PATH, SHELL and USER. Initialization,
all four tools, and a schema read succeeded against a temporary database
(run e74d826f703a4dbb87838a50cdb3e668); a second run exercises the structured
duplicate-key response (ef808f2d08bc4b05bcb2859954339374). These are short-lived
diagnostic targets, not client registrations.

A fresh final SQL origin fetch still reports main at
1e2a50c7cd10aa89be640be91636a873bafb5ed3, tracking origin/main,
ahead 0 / behind 0. Spec and implementation were freshly fetched before this
slice at the exact commits below. No release version was selected.

The remaining sections preserve the initial review findings and proposed
sequence. Statements about the unchanged checkout describe that initial
baseline; the items above supersede its dependency, error, module and
state-preservation findings.

## Verified baseline

- Repository: https://github.com/ostermeyer/jmd-mcp-sql
- Development checkout: /home/andreas/Workspace/jmd-mcp-sql
- Fresh clone and origin fetch: main at
  1e2a50c7cd10aa89be640be91636a873bafb5ed3, tracking origin/main,
  ahead 0 / behind 0. No divergence. No submodules.
- The active Sublime project already includes the Workspace root, so the
  new checkout is in its visible collaboration and search scope.
- Latest GitHub release and PyPI version: 0.11.0. Remote v0.11.0 points to
  c5044d69f91bd83b7c945cf32f559df8d480dac7; the review concerns main,
  not an assumption that the release tag and main are identical.
- Freshly fetched spec: dc516e5ba8f9a7b8b0baa12048fdd30b1c16e8c9.
  The core spec at this commit was read during the preceding Exec work;
  its verified upstream baseline has not changed.
- Freshly fetched implementation: 4bdbb40ed5825b14604f0255434087b7d9ca0f18.
  Latest published jmd-format on PyPI: 0.10.3.
- Historical upstream CI for this exact SQL main commit succeeded:
  https://github.com/ostermeyer/jmd-mcp-sql/actions/runs/27027548631.
  Its logs are no longer available (GitHub HTTP 410), so neither test counts
  nor historical resolved dependency versions were independently recovered.

## Architecture and existing capabilities

Four stdio FastMCP tools: open, read, write, delete. The server owns one active
SQLite connection and an SQLTranslator. TranslatorContext carries connection
and schema cache; operation modules implement data, query and schema behavior.

The existing surface is substantial: exact lookup, QBE operators, projection,
pagination, joins, grouping and aggregates, bulk insert/delete, table creation
and additive alteration, explicit table rebuilds, indexes, triggers, views,
and virtual tables. SQL values are parameterized and most identifiers use a
shared quoting helper. DDL includes explicit SQL fragments for constraints,
views and triggers; that is part of the existing capability, not a newly
proposed restriction.

SchemaInspector supplies lazy introspection and name resolution. Tool
descriptions and schema reads support discovery. Tests cover the translator,
opening databases and the different DDL objects.

## Dependency and quality findings

1. pyproject.toml declares jmd-format>=0.4 but overrides it with the editable
   sibling ../jmd-impl. uv.lock records that sibling as 0.6.2; the actual sibling
   is now 0.10.3. uv sync --locked refuses to proceed because the lock needs
   updating. No lock rewrite was performed.

2. mcp>=1.0 resolves to mcp 2.2.0 in a fresh diagnostic installation today.
   Importing mcp.server.fastmcp.FastMCP raises ModuleNotFoundError. The installed
   SDK's error identifies the MCPServer rename and other v2 API changes.
   The repository lock records MCP 1.26.0. A fresh unbounded install is
   therefore not startup-compatible with the current server source.

3. A diagnostic .venv was created without rewriting project metadata.
   It was explicitly switched to the published jmd-format 0.10.3 wheel
   (uv --no-sources), MCP 1.26.0, Ruff 0.15.10, Mypy 1.20.0 and pytest 9.0.3.
   This is an isolated compatibility probe, not a successful locked install;
   transitive packages were resolved during installation.

4. Ruff passes. Strict Mypy reports one issue across 23 files:
   tests/test_schema_ddl.py:29 returns row[0] (Any) from a str-returning helper.
   The test suite and runtime behavior probes were not executed because the
   workspace requires clean Ruff and Mypy before tests. No annotation or
   source fix was silently introduced. A real string assertion in that helper
   is a small first implementation step.

5. CI runs pytest on Linux/Python 3.10-3.13, installs from unconstrained project
   dependencies, and does not run Ruff or Mypy. Release builds publish to
   GitHub and PyPI independently of a quality job in that workflow.

Relevant diagnostic runs:
- Locked install refusal: ef43328a029374df2f0c80cf110b808a6093b914e1aaabe19ba4b32821c1d40d
- MCP 2.2.0 import failure: e978c0932431016604f79fe5b3ab0fa64bdc3eb68a0a8aa8b1362feb1422a348
- Recorded MCP/tool versions plus JMD 0.10.3 static checks:
  b6e94afe3ae6e28a6e3d92045fa2d4df0c3ff786e29ec9beb429e7c6c3162d78

## JMD contract work

- Dispatch in translator.py uses jmd_mode followed by permissive fallthrough.
  Unsupported tool/mode combinations are not uniformly rejected at the
  boundary. open_database also does not validate the root label/mode/shape.
- Parsing is distributed across JMDParser, JMDQueryParser, JMDSchemaParser,
  JMDDeleteParser and separate token-based label extraction. Schema writes
  parse the same source repeatedly. A parsed envelope should provide the
  common root, mode, shape and frontmatter facts once.
- Frontmatter allowlists exist, but _check_frontmatter checks only unknown
  frontmatter keys. It does not distinguish misplaced known body fields from
  genuinely unknown controls. With observable tolerance, a column filter in
  frontmatter can be ignored instead of applied. Validation needs the actual
  table schema; SQL column names must not be normalized into API key names.
- Ordinary row output uses serialize, while database status, debug headers,
  schema output and metadata prefixes are manually concatenated. Those paths
  need canonical emission and round-trip checks for quoting, whitespace,
  special names and multiline text.
- Paginated results are objects containing data[], unlike plain multi-row
  reads. Single/multiple/empty results also change shape or become 404.
  Recommend one data-mode # Table[] for result sets with pagination metadata
  in frontmatter; discuss the separate single-record lookup contract.
- count is activated by key presence, so count: false still enters count mode.
  Numeric controls use int conversions and silently clamp page to one.
  Bounds, booleans, integer validation, defaults and stable ordering need an
  explicit consistent contract.
- server.py converts broad exceptions to message: str(exc), usually status
  400; open even maps every ValueError to path_denied. Preserve structured
  parser and SQLite/domain information, render expected errors at the
  boundary, and log unexpected failures with a stable public error response.

## State and mutation findings from source review

These are code-path findings; runtime reproductions are still required after
the static quality gate is repaired.

- Bulk insertion writes each valid item before validating subsequent items.
  An invalid later record returns an Error without rollback. The shared
  connection can retain pending earlier writes; a later successful operation
  commits that connection. SQLite exceptions also reach a server catch with
  no rollback. See _data_ops.py:362-424 and server.py:350-356.
- _open_db closes the current translator before connecting to the new path.
  A failed connect leaves the previous translator pointing at its closed
  connection. See server.py:104-115. Prepare and validate the replacement
  connection first, then swap it into active state.
- write is documented and implemented as INSERT OR REPLACE, including partial
  records. Its replacement semantics deserve explicit discussion before
  changing it to update/upsert behavior.
- Foreign-key declarations are supported, but normal startup does not enable
  PRAGMA foreign_keys. A test enables it explicitly. Decide whether enforcement
  belongs to the server's connection policy; do not silently switch it.
- Rebuild uses a deterministic <table>__rebuild name and drops an existing
  object at that name as supposed staging residue. It also drops indexes and
  triggers unless redeclared. Clarify preservation, collision handling and
  destructive-change authorization as a separate DDL contract.
- SchemaInspector._load interpolates table names into PRAGMA without the
  shared identifier escaping helper; quoted table names need coverage.
- Default startup writes northwind.db inside the installed package directory.
  A runtime rollout should keep demo/user data outside the code checkout and
  configure an absolute direct .venv entry point, as with Exec.

## Required modularization

Line counts from the unchanged checkout:

| Module | Lines |
| --- | ---: |
| jmd_mcp_sql/_schema_ops.py | 1263 |
| jmd_mcp_sql/_query_ops.py | 850 |
| tests/test_translator.py | 1202 |

These exceed the workspace's mandatory 750-line threshold. Split along
existing responsibilities: DDL object kinds and rebuild transactions; simple
queries, joins and aggregates; matching test topics. Preserve the thin
translator and explicit context pattern.

## Proposed sequence for joint agreement

1. Restore reproducible installation and qualification: published JMD 0.10.3,
   dependency/lock together, a deliberate MCP v1 bound or separate v2
   migration, the test helper's type assertion, then the unchanged suite.
   Recommend keeping MCP v1 for the initial JMD alignment to avoid mixing two
   protocol/library migrations.
2. Agree on result envelopes, single vs collection reads, frontmatter roles,
   tolerance policy, pagination/count and structured errors. Dynamic SQL
   identifiers remain exact database identifiers.
3. Align input/output boundaries and add focused contract regression tests,
   with required module splits along the existing architecture.
4. Resolve mutation atomicity and failed-open state preservation before
   qualifying write behavior. Discuss replacement, FK and rebuild semantics
   explicitly rather than folding them into syntax cleanup.
5. Add current CI quality gates and direct-entry Desktop-environment smoke
   qualification. Choose a release version only after the accepted API
   changes and fresh publication checks. Runtime registration/deployment
   remains a later, explicitly requested step.

No release version or new public API has been selected in this review.
