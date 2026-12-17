# C4 Documentation — Iterative Biproportional Fitting

| Item | Value |
|---|---|
| Scope | The iterative spatial fitting of industry power, gas and petrol (`calculate_iteratively_industry_regional_consumption`) |
| Focus | How the two margins (UGR per branch, JEVI per district) are reconciled with employees as the allocation key |
| Out of scope | Temporal disaggregation, applications, efficiency factors, households, EVs |
| Unit of output | MWh per year per `regional_id` per industry branch (88 × 400) |
| Related docs | [C4 power disaggregation](c4-power-disaggregation.md), [consumption](consumption.md), [employees](tables/employees.md), [JEVI](tables/jevi.md) |

> **Scope note:** this document isolates one function so the fitting logic can be read on its own. It is not a replacement for the system-wide C4 document; it zooms into the component that `c4-power-disaggregation.md` calls the "bi-proportional-style calibration".

The function under study:

```
calculate_iteratively_industry_regional_consumption(
    sector_energy_consumption_ugr,              # 88 × N, national per WZ + carrier
    regional_energy_consumption_jevi,           # 400 × carriers, district totals
    employees_by_industry_sector_and_regional_ids,  # 88 × 400
    self_generation=True,
) -> [power 88×400, gas 88×400, petrol 88×400]
```

Source: `src/data_processing/consumption.py:634-1211`, called from `src/pipeline/pipe_consumption.py:210-217`.

---

## 1. Level 1 — System Context

### 1.1 Context diagram

```mermaid
C4Context
    title System Context — Iterative industry fitting

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")

    Person(analyst, "Analyst", "Runs the pipeline")
    System(fit, "Iterative fitting", "Reconciles branch and district totals")
    System_Ext(ugr, "GENESIS UGR", "Branch totals")
    System_Ext(jevi, "OpenFFE JEVI (15)", "District totals")
    System_Ext(emp, "OpenFFE employees (18/27)", "Branch × district key")
    SystemDb(cache, "Data store", "Caches and outputs")

    Rel(analyst, fit, "runs")
    Rel(fit, ugr, "branch margin")
    Rel(fit, jevi, "district margin")
    Rel(fit, emp, "allocation key")
    Rel(fit, cache, "reads/writes")
```

### 1.2 Actors and external systems

| Element | Type | Role in the fitting |
|---|---|---|
| Analyst / model user | Person | Selects year, carrier, sector, `self_generation`; triggers `get_consumption_data`. |
| Iterative fitting | Software system | Initialises a branch × district matrix, then alternates district and branch scaling. |
| GENESIS UGR | External source | Fixes each branch's **national** annual total (row margin). |
| OpenFFE JEVI (`id_spatial=15`) | External source | Fixes each district's **industry** total per carrier (column margin). |
| OpenFFE employees (`id_spatial=18/27`) | External source | Provides the spatial allocation key: employees per branch per district. |
| Model data store | Data store | Caches inputs and writes the 88 × 400 result. |

**Key context fact:** JEVI (the district table) has **no branch dimension**. Its payload is `internal_id = [energy_carrier, quality_flag]` per district. Therefore only the column (district) margin is observed; the row (branch) margin comes from UGR, and employees must decide the branch × district split.

---

## 2. Level 2 — Container

### 2.1 Container diagram

```mermaid
C4Container
    title Container view — Where the fitting sits

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")

    Person(analyst, "Analyst", "Runs pipelines")

    Container_Boundary(repo, "Repository") {
        Container(entry, "Entry points", "Python", "Scripts, notebooks")
        Container(pipeline, "Pipeline", "Python", "get_consumption_data")
        Container(processing, "Data processing", "Python", "Iterative fitting")
        Container(access, "Data access", "Python", "UGR, JEVI, employees")
        Container(config, "Configuration", "YAML", "Year bounds, paths")
    }

    ContainerDb(stores, "Data store", "CSV / JSON", "Inputs, cache, outputs")

    Rel(analyst, entry, "runs")
    Rel(entry, pipeline, "calls")
    Rel(pipeline, processing, "fits")
    Rel(processing, access, "loads")
    Rel(processing, config, "reads")
    Rel(pipeline, stores, "caches")
    Rel(access, stores, "reads")
```

### 2.2 Container responsibilities

| Container | Code location | Responsibility for the fitting |
|---|---|---|
| Entry points | `src/execution/`, notebooks | Select year/carrier and start a run. |
| Pipeline | `src/pipeline/pipe_consumption.py` | Build inputs, call the fitting, cache `con_{year}_{carrier}.csv`. |
| Data processing | `src/data_processing/consumption.py` | Implements the iterative algorithm (this document). |
| Data access | `src/data_access/api_reader.py`, `local_reader.py` | Fetch UGR, JEVI and employee matrices. |
| Configuration | `src/configs/base_config.yaml` | UGR year bounds (2000–2020), cache paths, region normalization target. |
| Data store | `data/api_cache`, `data/processed`, `data/output` | Input caches and the spatial result. |

### 2.3 Input year resolution

| Input | Native range | Pipeline behaviour |
|---|---|---|
| UGR | 2000–2020 (local GENESIS snapshot) | years > 2020 use 2020 + activity driver |
| JEVI (`id_spatial=15`) | 2003–2017 | clamped to `[2003, 2017]` |
| Employees historical (`id_spatial=18`) | 2008–2018 | ≤ 2008 uses 2008; 2009–2018 direct |
| Employees future (`id_spatial=27`) | 2012–2035 | 2019–2029 direct; ≥ 2030 uses 2030 + activity driver |

---

## 3. Level 3 — Component

### 3.1 Component diagrams

The component view is split into two smaller diagrams so relation labels do not overlap: initialisation (runs once) and the iteration loop (repeats). The exact inner order is in the Level 4 flowchart.

#### 3.1.1 Initialisation

```mermaid
C4Component
    title Component view — Initialisation

    UpdateLayoutConfig($c4ShapeInRow="2", $c4BoundaryInRow="1")

    Container_Boundary(initb, "Initialisation") {
        Component(prep, "Input preparation", "Python", "UGR totals, JEVI target, employees")
        Component(intsel, "Intensive selector", "Python", "24 power branches")
        Component(init, "Initialiser", "Python", "spez = UGR / Σ employees")
    }

    ComponentDb(stores, "Inputs", "CSV / JSON", "UGR, JEVI, employees")

    Rel(stores, prep, "reads")
    Rel(prep, intsel, "branch totals")
    Rel(intsel, init, "selected WZ")
    Rel(prep, init, "spez, employees")
```

#### 3.1.2 Iteration loop

```mermaid
C4Component
    title Component view — Iteration loop

    UpdateLayoutConfig($c4ShapeInRow="2", $c4BoundaryInRow="1")

    Container_Boundary(loopb, "Iteration loop") {
        Component(ctrl, "Controller", "Python", "8 outer × up to 9 inner")
        Component(dist, "District sweep", "Python", "Columns to JEVI; floor ≥ 10")
        Component(branch, "Branch sweep", "Python", "Rows to UGR; floor ≥ 10")
        Component(asm, "Assembler", "Python", "spez × employees")
        Component(val, "Validator", "Python", "No NaN; UGR total ±1%")
    }

    Rel(ctrl, dist, "district pass")
    Rel(dist, branch, "scaled spez")
    Rel(branch, ctrl, "row residual")
    Rel(ctrl, asm, "done / capped")
    Rel(asm, val, "88 × 400")
```

### 3.2 Component responsibilities

| Component | Code | Purpose |
|---|---|---|
| Input preparation | `consumption.py:660-735, 860-876` | Build `sv_LK_real` (JEVI power/gas/petrol vector), `bze_je_lk_wz` (88 × 400 employees), `spez_sv` (national intensity per WZ), `df_ec` (UGR totals) and the intensive-branch district target. |
| Intensive selector | `consumption.py:777-857` | Power: `[5–20, 22–25, 27–29, 33]` (24 branches). Gas/petrol use their own lists. |
| Initialiser | `consumption.py:763-776` | Replicate `spez` across districts; compute `sv_lk_wz = employees × spez`. |
| District sweep | `consumption.py:903-931` | Per-district factor `target/model` where normalised error > 0.1; one factor per district, shared by all intensive branches. |
| Branch sweep | `consumption.py:937-979` | Per-branch factor `UGR/model` where normalised error > 0.01; one factor per branch, shared by all districts. |
| Specific-consumption floor | `consumption.py:923, 973` | `spez[spez < 10] = 10` (MWh/employee/year) for the intensive branches only. |
| Iteration controller | `consumption.py:754-756, 899, 903, 937` | `iterations_power = 8`; inner loops capped at 9 scaling passes (`i < 10`, `k < 10`). |
| Assembler | `consumption.py:1156-1175` | Replace intensive rows of `spez_*_lk` with the fitted values; rebuild absolute matrices. |
| Validator | `consumption.py:1177-1209` | No NaN; national total matches UGR within `rtol=0.01`. |

### 3.3 The two margins

| Margin | Source | Expression | Dimension constrained |
|---|---|---|---|
| Row (branch) | UGR | `Σ_region X(wz, region) = UGR_carrier(wz)` | national total per WZ |
| Column (district) | JEVI | `Σ_wz X(wz, region) = target(region)` | district total over intensive branches |

The district target is not raw JEVI: the model subtracts the employee-based estimate of the five non-intensive industry branches (`21, 26, 30, 31, 32`):

```
target(region) = JEVI_carrier(region)
               − Σ_{wz ∈ non-intensive} employees(wz, region) × spez(wz)
```

### 3.4 Initialisation (satisfies UGR exactly)

```
spez(wz)          = UGR_carrier(wz) / Σ_region employees(wz, region)
spez_lk(wz, region) = spez(wz)                      # identical in every district
X0(wz, region)    = employees(wz, region) × spez(wz)
```

Because `Σ_region employees(wz, region)` is constant per branch,

```
Σ_region X0(wz, region) = UGR_carrier(wz)
```

so the row margin is exact at the start; the district margin is not.

---

## 4. Level 4 — Code

### 4.1 Algorithm flow

```mermaid
flowchart TD
    A["Inputs<br/>UGR, JEVI, employees"] --> B["spez = UGR / Σ employees"]
    B --> C["Replicate spez<br/>to all districts"]
    C --> D["X = employees × spez"]
    D --> E["Select 24 intensive WZ"]
    E --> F["target = JEVI<br/>− non-intensive estimate"]
    F --> G{"outer &lt; 8?"}

    G -- "yes" --> H["District sweep"]
    H --> I["model(r) = Σ_wz X"]
    I --> J["f(r) = target/model<br/>if abs(err) > 0.1, else 1"]
    J --> K{"all f(r) = 1?"}
    K -- "yes" --> P0
    K -- "no" --> L{"i &lt; 10?"}
    L -- "yes" --> M["scale columns<br/>floor ≥ 10<br/>renormalise"]
    M --> I
    L -- "no" --> P0["Branch sweep"]

    P0 --> Q["model(wz) = Σ_r X"]
    Q --> R["g(wz) = UGR/model<br/>if abs(err) > 0.01, else 1"]
    R --> S{"all g(wz) = 1?"}
    S -- "yes" --> V["next outer pass"]
    S -- "no" --> T{"k &lt; 10?"}
    T -- "yes" --> U["scale rows<br/>floor ≥ 10"]
    U --> Q
    T -- "no" --> V

    V --> G
    G -- "no" --> W["Write fitted spez<br/>into 88×400"]
    W --> X2["total = spez × employees"]
    X2 --> Y["Validate: no NaN<br/>UGR total ±1%"]
```

### 4.2 Pass order (power block, `et == 2`)

| Step | What happens | Code |
|---|---|---|
| 1 | Compute the mean JEVI target (normalisation base) | `895` |
| 2 | **District sweep** — model district totals over the intensive branches | `906` |
| 3 | Normalised error `(target − model) / mean` | `907-909` |
| 4 | Factor `target/model` only where `abs(error) > 0.1`, else 1 | `911-916` |
| 5 | If not converged and `i < 10`: scale `spez` by the district factor | `919-922` |
| 6 | Apply floor `spez < 10 → 10` | `923` |
| 7 | Renormalise `spez` by `Σtarget / Σmodel` | `924-928` |
| 8 | Recompute `X = employees × spez` | `929` |
| 9 | **Branch sweep** — model branch totals over districts | `932-934` |
| 10 | Normalised error `(UGR − model) / mean(UGR)` | `951-953` |
| 11 | Factor `UGR/model` only where `abs(error) > 0.01`, else 1 | `955-960` |
| 12 | If not converged and `k < 10`: scale `spez` by the branch factor | `967-972` |
| 13 | Apply floor `spez < 10 → 10` | `973` |
| 14 | Recompute `X = employees × spez` | `974` |
| 15 | Repeat outer pass until 8 passes are consumed | `899` |

### 4.3 The floor

- Operates on **specific consumption** (`spez`), not on absolute MWh.
- Applied **twice per outer pass**: after the district scaling (before renormalisation) and after the branch scaling.
- In the district sweep the following renormalisation can push cells back below 10; in the branch sweep the floor is the last operation, so the floor holds at the end of each outer pass.
- Flooring adds energy, so it opposes both margins; if it binds widely, exact matching becomes infeasible. Cells with zero employees stay at zero absolute consumption.
- The same constant 10 is reused for gas and petrol.

### 4.4 Convergence and known quirks

| Item | Behaviour |
|---|---|
| Outer loop | Exactly 8 passes (`iterations_power = 8`). |
| District inner loop | Up to 9 scaling passes; the convergence check is `Σ factors == 401`, but the frame has 400 districts, so for power the check never fires and the loop runs to the `i < 10` cap. Gas/petrol use `== 400`, which is correct. |
| Branch inner loop | Up to 9 scaling passes; the check `Σ factors == len(sv_wz)` can terminate early. |
| Renormalisation denominator | The district renormalisation divides by the model total computed **before** the current scaling, not after, so it is a legacy global correction rather than an exact `Σtarget` normalisation. |
| Final validation | Only `rtol=0.01` on the **collapsed** national total and a no-NaN check. Per-branch and per-district residuals are not validated. |
| Non-fitted rows | The five non-intensive industry branches and all CTS branches keep the initial uniform `spez`, i.e. pure employee-share allocation. |

---

## 5. Why this is "biproportional-style", not exact RAS

Ignoring the floor and tolerance cut-offs, the fitted block has the multiplicative form

```
spez_final(wz, region) ≈ spez_initial(wz) × a(wz) × b(region)
```

- `b(region)` is shared by all intensive branches in a district (JEVI has no branch dimension).
- `a(wz)` is shared by all districts for a branch (UGR fixes the national total).
- The floor breaks the product form cell by cell, and the tolerance cut-offs mean some factors stay at 1.

This is why the method can match both margins only approximately and why the code validates the aggregate total rather than each margin.

---

## Appendix — Synthetic two-branch illustration

Suppose two branches and two districts, one carrier:

| Input | A | B |
|---|---|---|
| UGR (MWh) | 100 | 300 |
| Employees branch 1 | 10 | 40 |
| Employees branch 2 | 30 | 20 |

Initialisation:

```
spez(1) = 100 / 50 = 2 MWh/emp
spez(2) = 300 / 50 = 6 MWh/emp

X0:
         A        B      Σ (UGR)
wz 1    20       80      100  ✓
wz 2   180      120      300  ✓
Σ      200      200
```

The row margins already match UGR. If the JEVI targets were, say, 150 (A) and 250 (B), the district sweep would scale column A down and column B up, then the branch sweep would restore the row sums; the final `spez` would differ between A and B, no longer being 2 and 6 uniformly.
