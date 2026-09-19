# Northwind: employee-of-the-month analysis with QBE

The server returns useful datasets. The analyst chooses a period, defines
criteria, combines the data and explains a recommendation. Revenue alone is
one possible criterion, not a built-in definition of employee performance.

## Discover the data

Send these documents to `read`, one call at a time:

```jmd
# Capabilities
```

```jmd
#! Database
```

Inspect `#! Employees`, `#! Orders` and `#! Order Details` to learn the
column names, types and keys. Controls go before the root heading; data
and predicates go below it. Server capabilities are a data document;
table schemas use schema mode.

## Choose a period and collect small datasets

For this worked example, use July 1997 and compare discounted order revenue.
Read the employee names:

```jmd
#? Employees
EmployeeID: ?
FirstName: ?
LastName: ?
```

Read orders for the chosen month, projecting the identifiers needed to
connect orders to employees:

```jmd
sort: OrderID
page-size: 20
page: 1

#? Orders
OrderID: ?
EmployeeID: ?
OrderDate: ~1997-07
```

Northwind stores these dates in an ISO-style textual representation, so this
month substring selects the example period. Check the representation when
using another database.

The response places `total`, `page`, `pages` and `page-size` in frontmatter,
with rows in `data[]`. Fetch each remaining page using the same filter and
sort. Keep the `OrderID → EmployeeID` mapping from all pages. Stable paging
assumes the underlying data does not change between calls.

Fetch order details for manageable batches of the returned order IDs.
For illustration only, replace these sample numbers with IDs from the
preceding responses:

```jmd
select: OrderID, UnitPrice, Quantity, Discount
sort: OrderID, ProductID
page-size: 50
page: 1

#? Order Details
OrderID: 10248|10249|10250
```

Complete pagination for each batch too. Use `field: ?` for projection or
the `select` control; predicates can constrain fields omitted from the result.

## Combine and evaluate outside the server

For each detail row, calculate:

```text
net line revenue = UnitPrice × Quantity × (1 − Discount)
```

Associate the row with an employee through its OrderID. Sum revenue by
employee, count that employee's distinct orders, then attach the employee
name. Decide which measures support the recommendation. For example,
compare total revenue with average order value and order volume, and state
what these measures do not establish about effort, quality or profitability.

The LLM can perform several QBE calls and combine their results itself;
joins and group-by are optional conveniences. There is no employee-scoring
operation on the server.

The regression test `test_northwind_analysis_in_separate_queries` executes
this workflow with paged orders and batched detail queries. It compares the
externally calculated revenue with an independent SQL aggregate as a test
oracle. SQL is not sent through the MCP interface.
