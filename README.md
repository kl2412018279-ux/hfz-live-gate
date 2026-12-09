# HFZ Finance BI (SQL Server + Power BI)

Finance and sales reporting for a sample manufacturer: **P&L, Budget vs Actual, Sales and regional drill-down**, built on **SQL Server and Power BI**, with **dynamic row-level security** so each regional manager sees only their own region from the same report.

| Layer | Tech | What it does |
|---|---|---|
| **SQL views** | SQL Server 2025, T-SQL, recursive CTEs | Turns the raw AdventureWorksDW tables into clean, business-named views. Flattens the account and organisation hierarchies so Power BI can drill them. |
| **Semantic model** | Power BI, star schema, DAX, calculation group | Two fact tables (Finance P&L, Internet Sales) with shared dimensions. All measures in one `_Measures` table. Time intelligence written once in a calculation group. |
| **Report** | Power BI Desktop, 6 pages | Overview KPIs, P&L statement, Budget vs Actual, Sales, a drill-through Region Detail page and Time Analysis. |
| **Security** | Dynamic RLS (`USERPRINCIPALNAME()`) | Each regional manager sees only their region. Finance HQ sees everything. |
| **Delivery** | PBIP + Git, Power BI Service | Report and model saved as text (PBIP) so every change shows up in Git. Published to the Power BI Service. |

> Built with Microsoft's AdventureWorksDW sample data. "HFZ" is a fictional demo name.

---

## Screenshots

| | |
|---|---|
| ![Overview](screenshots/01-overview.png) | ![Model](screenshots/02-model.png) |
| Overview: KPI cards, rolling 12-month profit, profit by region | Star schema: two fact tables, shared Date dimension |
| ![P&L](screenshots/03-pnl.png) | ![Budget vs Actual](screenshots/04-budget-vs-actual.png) |
| Expandable P&L statement, negatives in red | Budget vs Actual with variance waterfall by department |
| ![Sales](screenshots/05-sales.png) | ![Time Analysis](screenshots/06-time-analysis.png) |
| Sales with decomposition tree | Calculation group: Current / YTD / Last Year / YoY % |
| ![RLS test](screenshots/07-rls-europe.png) | ![Power BI Service](screenshots/08-service.png) |
| RLS tested with *View as* (Europe manager) | Published to the Power BI Service |

---

## The business problem

Finance managers want one place to answer:

| Question | Where the report answers it |
|---|---|
| How much profit did we make, and is it growing? | Overview, Time Analysis |
| Did we hit the budget? Which departments caused the gap? | Budget vs Actual |
| Which products and markets drive sales? | Sales (decomposition tree) |
| What is happening inside one region? | Region Detail (drill-through) |
| Can each regional manager see only their own numbers? | Row-level security |

---

## Architecture

```mermaid
flowchart LR
    A[(SQL Server 2025<br/>AdventureWorksDW2022)] --> B[SQL views<br/>fin / sales / sec schemas]
    B --> C[Power BI semantic model<br/>star schema, Import mode]
    C --> D[DAX measures<br/>+ calculation group]
    C --> E[Dynamic RLS<br/>UserRegion table]
    D --> F[Report: 6 pages]
    E --> F
    F --> G[Power BI Service]
```

---

## 1. SQL layer

`sql/finance_views.sql`

Three schemas keep things organised: `fin` (finance), `sales`, and `sec` (security).

| View / table | Purpose |
|---|---|
| `fin.DimDate` | Calendar with Year, Quarter, Month name and Month number |
| `fin.DimAccount` | Account hierarchy flattened to **Account L1–L4** with a recursive CTE |
| `fin.DimOrganization` | Organisation hierarchy flattened to **Region** and **Country** |
| `fin.DimDepartment`, `fin.DimScenario` | Department groups; Actual / Budget scenarios |
| `fin.FactFinance` | P&L amounts with a **P&L sign** column (revenue +, expenditure −) |
| `sales.DimProduct`, `sales.DimTerritory`, `sales.FactInternetSales` | Product category tree, sales territories, order lines |
| `sec.UserRegion` | Maps a user's email to the region they may see |

Why the P&L sign column matters: with revenue positive and expenses negative, **profit is just a SUM**. No special logic is needed in DAX.

```sql
CASE a.AccountType
    WHEN 'Revenue'      THEN  f.Amount
    WHEN 'Expenditures' THEN -f.Amount
    ELSE 0
END AS [PnL Amount]
```

---

## 2. Data model

| Fact table | Dimensions |
|---|---|
| **Finance** (Actual and Budget P&L amounts) | Date, Account, Organization, Department, Scenario |
| **Sales** (internet sales orders) | Date, Product, Territory |

Design choices:

- **Star schema**, single-direction relationships (8 in total).
- **Date** is marked as the date table; Month name sorts by Month number.
- All measures live in a dedicated **`_Measures`** table.
- **`UserRegion`** has no relationships and is hidden; it is only read by the RLS rules.
- Numeric key columns set to *Summarize by: None* so they are never added up by accident.

---

## 3. DAX

`dax/measures.dax` (paste into DAX query view to recreate and test)

| Group | Measures |
|---|---|
| P&L | Actual, Budget, Variance, Variance %, Revenue, Expenses, Net Margin % |
| Time intelligence | Actual YTD, Actual LY, YoY %, Actual Rolling 12M |
| Sales | Sales, Product Cost, Gross Profit, Gross Margin %, Orders, Sales LY, Sales YoY % |
| Helper | Selected Region (dynamic title) |

```DAX
Actual = CALCULATE ( SUM ( Finance[PnL Amount] ), Scenario[Scenario] = "Actual" )

Actual Rolling 12M =
    CALCULATE ( [Actual], DATESINPERIOD ( 'Date'[Date], MAX ( 'Date'[Date] ), -12, MONTH ) )
```

### Calculation group: `Time Intelligence`

Four items written **once** that work with **any** measure:

| Item | Logic |
|---|---|
| Current | `SELECTEDMEASURE()` |
| YTD | `CALCULATE ( SELECTEDMEASURE(), DATESYTD ( 'Date'[Date] ) )` |
| Last Year | `CALCULATE ( SELECTEDMEASURE(), SAMEPERIODLASTYEAR ( 'Date'[Date] ) )` |
| YoY % | (current − last year) ÷ last year, with a **dynamic format string** `"0.0%"` |

Without the calculation group, YTD / LY / YoY for 10 measures would need 30 extra measures.

---

## 4. Report pages

| Page | What it shows |
|---|---|
| **Overview** | KPI cards (profit, revenue, net margin, YoY), rolling 12-month profit trend, revenue vs expenses, profit by region |
| **P&L** | Expandable profit and loss statement by year, negatives in red |
| **Budget vs Actual** | 2011 actual vs budget by month, variance waterfall by department, variance table with icons |
| **Sales** | Sales, gross margin, orders, YoY; sales by category; decomposition tree (region → country → category → subcategory) |
| **Region Detail** | Drill-through: right-click a region anywhere to see its countries and trend |
| **Time Analysis** | Field parameter + calculation group: Current / YTD / Last Year / YoY % for any measure |

---

## 5. Row-level security

| Role | Rule | Sees |
|---|---|---|
| **Regional Manager** | Organization and Territory filtered by the signed-in user's email | Only their region |
| **Finance HQ** | No filter | Everything |

```DAX
[Region] = LOOKUPVALUE ( UserRegion[Region], UserRegion[UserEmail], USERPRINCIPALNAME() )
```

The Territory table uses different region names from finance (`Europe` vs `European Operations`), so its rule translates them with `SWITCH`.

### Tests

| # | Test (View as) | Expected | Result |
|---|---|---|---|
| 1 | Europe manager | Only European countries and sales | ✅ |
| 2 | North America manager | Only North America | ✅ |
| 3 | Pacific manager | Only Pacific | ✅ |
| 4 | Finance HQ | All regions | ✅ |

> In the Power BI Service the workspace owner always sees all data. RLS applies to viewers the report is shared with.

---

## 6. Performance tuning

Measured with Performance Analyzer before and after:

| Metric | Before | After | Change |
|---|---|---|---|
| Model file size | 1,449 KB | 1,273 KB | **−12%** |
| Slowest visual ("Profit – rolling 12 months") | 428 ms | 251 ms | **−41%** |

| Change | Why it helped |
|---|---|
| Turned off **Auto date/time** | A proper Date table already exists; the hidden per-column calendars wasted memory |
| Removed unused columns (`CustomerKey`, `SalesOrderLineNumber`, `Level`) | Smaller model, faster refresh |
| Rolling 12M chart changed from **daily** (~1,400 points) to **monthly** (~48 points) | Same trend, far less to calculate |

---

## What broke and how it was fixed

| Problem | Cause | Fix |
|---|---|---|
| Database restore failed | The `.bak` was *moved* from Downloads and kept permissions only my user could read | `icacls /reset` gave it the folder's normal permissions so the SQL Server service could read it |
| "Incorrect syntax near VIEW" | A missing `GO` joined two `CREATE VIEW` statements into one batch | Each view in its own batch |
| Budget vs Actual looked empty for most years | Budget data only exists for 2010–2011 in the sample | Page locked to 2011; other years use year-over-year comparison |
| RLS hid all sales for Europe | Finance and sales use different region names | `SWITCH` in the Territory rule translates the names |
| "Update model with changes (0)" in DAX query view | Bulk update did not pick up the measures | Added each measure with its own *Update model* link |

---

## Known limitations

- 2014 is a partial year (data ends in January 2014).
- Scheduled refresh in the Power BI Service would need an **on-premises data gateway**, because the source is a local SQL Server.
- Currency is USD, as in the Microsoft sample.

---

## Repo layout

```
hfz-finance-bi/
├─ HFZ-Finance-BI.pbip              open this in Power BI Desktop
├─ HFZ-Finance-BI.Report/           report pages and visuals (text)
├─ HFZ-Finance-BI.SemanticModel/    tables, measures, relationships, RLS (TMDL text)
├─ sql/finance_views.sql            views + security table
├─ dax/measures.dax                 all measures, calc group, RLS rules
└─ screenshots/
```

## How to run it

1. Install SQL Server Developer and SSMS, and restore **AdventureWorksDW2022.bak** from Microsoft's sample releases.
2. Run `sql/finance_views.sql` in SSMS.
3. Open `HFZ-Finance-BI.pbip` in Power BI Desktop → **Refresh**.

## Tools

SQL Server 2025 · SSMS · T-SQL (views, recursive CTEs) · Power BI Desktop · Power Query · DAX · Calculation groups · Field parameters · Row-level security · Performance Analyzer · Power BI Project (PBIP) · Git/GitHub · Power BI Service
