# C4 Documentation — Electricity (Power) Spatial and Temporal Disaggregation

| Item | Value |
|---|---|
| Scope | Electricity (`power`) only: private households, CTS, industry; EV charging as a household sub-domain |
| Out of scope | Gas, petrol, hydrogen, fuel-switch (`pipe_heat`), COP/heat-pump modelling |
| Model | C4 levels 1–4 (Context, Container, Component, Code) |
| Unit of spatial output | MWh per year per `regional_id` (400 AGS/NUTS-3 districts) |
| Unit of temporal output | MWh per time step per `regional_id` (15 min for households/CTS/industry, 10 min for EVs) |
| Verified against | `main` @ `008d8f7` |
| Audience | Developers, thesis reviewers, maintainers of the disaggregator |

> **C4-as-code note:** the diagrams below use Mermaid C4 syntax and render on GitHub/GitLab and in IDEs with Mermaid support. Every diagram is followed by a table so the information remains readable in plain text.

---

## 1. Level 1 — System Context

### 1.1 What the system does

The **DISS Power Disaggregator** turns official, national/annual electricity statistics into:

1. **Spatial disaggregation** — annual electricity consumption per economic sector (88 WZ branches; 29 assigned to industry, 58 to CTS, WZ 35 to neither) and per district (400 `regional_id`s). Private households and EVs are disaggregated spatially from bottom-up district data.
2. **Temporal disaggregation** — 15-minute (or 10-minute for EVs) load time series per district and per sector/branch.

It is a batch, file-based Python system: inputs are CSV/XLSX/NetCDF files plus the OpenFFE API; outputs and intermediate results are cached as CSV files.

### 1.2 Context diagram

```mermaid
C4Context
    title System Context — Power disaggregation

    Person(analyst, "Analyst / Model user", "Runs execution scripts and notebooks, configures years, sectors and scenarios")

    System(disagg, "DISS Power Disaggregator", "Spatially and temporally disaggregates annual electricity consumption for households, CTS and industry")

    System_Ext(openffe, "OpenFFE / opendata.ffe API", "JEVI manufacturing consumption (spatial 15), employees (18/27), household consumption by size (55), income")
    System_Ext(genesis, "GENESIS UGR database", "National energy use per production range and carrier, 2000-2020")
    System_Ext(kba, "KBA / UGR EV statistics", "EV registrations, commercial-vehicle shares, mileage, EV scenarios")
    System_Ext(rawfiles, "Static model inputs", "VDEW load profiles, decomposition factors, efficiency rates, activity drivers, charging profiles")

    SystemDb(cache, "Model data store", "data/raw, data/api_cache, data/processed, data/output")

    Person(consumer, "Downstream consumer", "Thesis notebooks, comparison/evaluation, GIS/load-flow models")

    Rel(analyst, disagg, "Runs pipelines with year, sector, carrier, scenario")
    Rel(disagg, openffe, "HTTPS/JSON", "Reads statistics")
    Rel(disagg, genesis, "Reads CSV snapshot")
    Rel(disagg, kba, "Reads CSV snapshots")
    Rel(disagg, rawfiles, "Reads CSV/XLSX/NetCDF")
    Rel(disagg, cache, "Reads inputs, writes caches and results")
    Rel(consumer, cache, "Reads disaggregated CSVs")
    Rel(consumer, disagg, "Calls pipeline functions directly")
```

### 1.3 Actors and external systems

| Element | Type | Responsibility / data exchanged |
|---|---|---|
| Analyst / model user | Person | Selects `year`, `sector` (`cts`/`industry`), `energy_carrier` (`power`), `self_generation`, EV scenario; runs entry scripts or notebooks. |
| DISS Power Disaggregator | Software system | Implements spatial and temporal allocation, efficiency/activity effects, caching, validation. |
| OpenFFE API | External system | `demandregio_spatial` tables: `id_spatial=15` JEVI industry consumption by district (2003–2017); `id_spatial=18` historical employees (≤2018); `id_spatial=27` future employees (2018–2035); `id_spatial=55` household electricity by size (1990–2060); income per capita. |
| GENESIS UGR 85121 | External data source | National final-energy use per production range (48) and carrier, 2000–2020, snapshot `data/raw/dimensionless/ugr_2000to2020.csv`. |
| KBA / UGR EV statistics | External data source | Registered EVs per district, commercial shares, average km, EV stock scenarios, UGR mobility electricity. |
| Static model inputs | External data source | VDEW power SLPs, decomposition factors, efficiency enhancement rates, activity drivers, EV charging profiles, regional AGS change tables. |
| Model data store | Data store | `data/raw` (immutable inputs), `data/api_cache` (API responses), `data/processed` (derived intermediates), `data/output` (final pipeline outputs). |
| Downstream consumer | Person/system | Reads output CSVs or imports pipeline functions in notebooks (`comparison.ipynb`, `evaluation.ipynb`). |

---

## 2. Level 2 — Container

### 2.1 Container diagram

```mermaid
C4Container
    title Container view — Power disaggregation

    Person(analyst, "Analyst / Model user", "Runs scripts and notebooks")

    Container_Boundary(repo, "DISS disaggregator repository") {
        Container(entry, "Entry points", "Python scripts, notebooks", "execution_*.py, generate_regional_ts.py, test.py, *.ipynb")
        Container(pipeline, "Pipeline layer", "Python — src/pipeline", "Public use-cases: consumption, applications, temporal, household temporal, EV regional/temporal")
        Container(processing, "Data-processing layer", "Python — src/data_processing", "Allocation algorithms, effects, load profiles, EV and household logic")
        Container(access, "Data-access layer", "Python — src/data_access", "OpenFFE client, local file readers, cache readers")
        Container(config, "Configuration", "Python + YAML + CSV", "Paths, mappings, hard-coded factors")
        Container(utils, "Utilities", "Python — src/utils", "Logging, region-id fixing, calendar masks, plotting helpers")
    }

    ContainerDb(raw, "Raw data store", "CSV / XLSX / NetCDF / GeoJSON", "data/raw")
    ContainerDb(apicache, "API cache", "CSV", "data/api_cache/open_ffe")
    ContainerDb(processed, "Processed cache", "CSV", "data/processed")
    ContainerDb(output, "Output store", "CSV", "data/output")

    System_Ext(openffe, "OpenFFE API", "Statistics API")

    Rel(analyst, entry, "Runs")
    Rel(entry, pipeline, "Calls")
    Rel(pipeline, processing, "Calls")
    Rel(processing, access, "Loads data through")
    Rel(processing, config, "Reads paths/mappings")
    Rel(pipeline, config, "Reads cache paths")
    Rel(access, openffe, "HTTPS/JSON")
    Rel(access, apicache, "Reads/writes")
    Rel(access, raw, "Reads")
    Rel(pipeline, processed, "Reads/writes derived caches")
    Rel(pipeline, output, "Reads/writes final caches")
```

### 2.2 Container responsibilities

| Container | Code location | Responsibility | Key public functions |
|---|---|---|---|
| Entry points | `src/execution/`, `generate_regional_ts.py`, `test.py`, `*.ipynb` | Select parameters and invoke pipelines; produce thesis figures/tables. | `execution_consumption.main`, `execution_application.main`, `execution_temporal.main`, `execution_ev.main`, `generate_regional_ts.py` |
| Pipeline layer | `src/pipeline/` | Use-case orchestration, caching, input validation, sanity checks. | `get_consumption_data`, `disagg_applications_efficiency_factor`, `disaggregate_temporal`, `temporal_disaggregation_households_slp`, `electric_vehicle_consumption_by_regional_id`, `electric_vehicle_consumption_by_region_id_and_temporal_resolution` |
| Data-processing layer | `src/data_processing/` | Algorithms: UGR resolution, iterative regional fitting, application shares, efficiency, SLP generation, EV stock/consumption, household extraction. | `get_ugr_data_ranges`, `resolve_ugr_industry_sector_ranges_by_employees`, `calculate_iteratively_industry_regional_consumption`, `dissaggregate_for_applications`, `apply_efficiency_factor`, `disaggregate_temporal_industry`, `disaggregate_temporal_power_CTS`, `get_CTS_power_slp` |
| Data-access layer | `src/data_access/` | Read/write CSV/XLSX caches; call OpenFFE; hide file formats. | `load_raw_ugr_data`, `load_decomposition_factors_power`, `load_power_load_profile`, `load_consumption_data_cache`, `get_manufacturing_energy_consumption`, `get_historical_employees`, `get_future_employees`, `get_power_consumption_by_HH_size` |
| Configuration | `src/configs/` | Cache paths/file patterns, year bounds, mappings (WZ↔CTS/industry, WZ↔SLP, state codes), factor tables. | `load_config`, `base_config.yaml`, `mappings.py`, `data.py` |
| Utilities | `src/utils/` | Cross-cutting helpers. | `fix_region_id`, `create_weekday_workday_holiday_mask`, `get_15min_intervals_per_year`, `translate_application_columns` |
| Raw data store | `data/raw/` | Immutable external inputs. | — |
| Processed cache | `data/processed/` | Derived intermediates to avoid recomputation (UGR, employees, SLPs, EV). | — |
| Output store | `data/output/` | Final spatial and temporal consumption CSVs. | — |

### 2.3 Primary data flow

```mermaid
flowchart LR
    UGR["UGR: 48 national ranges"] --> WZ88["88 WZ sectors"]
    EMP["Employees 88 x 400"] --> WZ88
    WZ88 --> REG["Spatial: 88 WZ x 400 districts"]
    JEVI["JEVI: district totals"] --> REG
    REG --> APP["Applications: WZ x application x district"]
    EFF["Efficiency rates"] --> APP
    APP --> TEMP["Temporal: 15-min x district x WZ"]
    SLP["SLP / shift profiles"] --> TEMP
    HH["Households table 55"] --> HHT["Household 15-min x district"]
    H0["H0 SLP"] --> HHT
    EVS["EV stock / UGR mobility"] --> EVR["EV annual x district"]
    EVP["Charging profiles 10-min"] --> EVT["EV 10-min x district x location"]
    EVR --> EVT
```

---

## 3. Level 3 — Component

### 3.1 Spatial disaggregation (CTS and industry)

```mermaid
C4Component
    title Component view — Spatial disaggregation of power for CTS and industry

    Container_Boundary(spatial, "Spatial disaggregation") {
        Component(pc, "pipe_consumption", "Python", "Cache-aware public API; returns 88 x 400 annual MWh")
        Component(cons, "consumption", "Python", "UGR preprocessing, employee resolution, self-generation, iterative JEVI fitting")
        Component(emp, "employees", "Python", "Historical/future employees per WZ and district")
        Component(app, "application", "Python", "Application shares and application-level split")
        Component(eff, "effects", "Python", "Efficiency enhancement and activity driver effects")
        Component(pa, "pipe_applications", "Python", "Combines spatial consumption with application split and efficiency")
    }

    ContainerDb(api, "OpenFFE API", "HTTPS")
    ContainerDb(raw, "Raw inputs", "CSV/XLSX")
    ContainerDb(out, "Output caches", "CSV")

    Rel(pc, cons, "Calls")
    Rel(pc, emp, "Calls")
    Rel(pc, eff, "Calls activity driver")
    Rel(cons, emp, "Uses employee distribution")
    Rel(cons, api, "JEVI manufacturing consumption")
    Rel(cons, raw, "UGR snapshot, decomposition factors")
    Rel(pa, pc, "Gets 88 x 400 consumption")
    Rel(pa, app, "Splits by application")
    Rel(pa, eff, "Applies efficiency")
    Rel(pc, out, "Reads/writes con_{year}_power.csv")
    Rel(pa, out, "Reads/writes con_eff_{year}_{sector}_power.csv")
```

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `pipe_consumption.get_consumption_data(year, "power", force_preprocessing, self_generation)` | Cache-aware entry point for spatially disaggregated annual consumption. | Year, carrier, flags. | `DataFrame` index `industry_sector` (88), columns `regional_id` (400), MWh/a. |
| `consumption.get_ugr_data_ranges(year)` | Reads GENESIS UGR snapshot, maps GENISIS codes to 48 internal ranges, converts TJ→MWh. | `data/raw/dimensionless/ugr_2000to2020.csv`, `src/configs/genisis_wz_dict.csv`. | 48 × 3 (power, gas, petrol). |
| `employees.get_employees_per_industry_sector_and_regional_ids(year)` | Historical employees to 2018, synthetic future employees to 2035 (clamped). | OpenFFE spatial 18/27, regional normalization. | 88 × 400 employees. |
| `consumption.resolve_ugr_industry_sector_ranges_by_employees(...)` | Splits each 48-range value across the 88 WZ by employee share. | UGR ranges + employees. | 88 × 3 national MWh. |
| `consumption.calculate_self_generation(...)` | Derives `power_incl_selfgen` / `power_no_selfgen` (and gas equivalents). | UGR data, power decomposition factors, total gas self-consumption. | 88 × N columns for power/gas. |
| `consumption.calculate_iteratively_industry_regional_consumption(...)` | Bi-proportional-style calibration: national WZ totals (UGR) and district totals (JEVI), using employees as allocation key; applies minimum specific consumption of 10 MWh/employee and 8 outer iterations × up to 9 inner iterations. | UGR by WZ, JEVI district totals, employees. | 88 × 400 matrices for power, gas, petrol. |
| `pipe_applications.disagg_applications_efficiency_factor(...)` | Produces application-level annual consumption with efficiency effects; validates total preservation. | Sector, carrier, year. | `DataFrame` index `regional_id`; MultiIndex columns `(industry_sector, application)`. |
| `application.dissaggregate_for_applications(...)` | Multiplies sector/district consumption by application shares; process heat is split into four temperature bands for industry. | 88/29/58 × 400 consumption, decomposition factors. | Application-level consumption. |
| `effects.apply_efficiency_factor(...)` | Applies compound efficiency factor from 2019 onward. | Application-level consumption, efficiency rates. | Efficiency-adjusted consumption. |

**Spatial allocation rules**

- **CTS**: `consumption_cts(wz, region) = consumption_cts(wz) × employees(wz, region) / employees(wz, total)`, i.e. employee-share allocation.
- **Industry, energy-intensive branches**: iterative adjustment of specific consumption (MWh/employee) until both the UGR sector total and the JEVI district total are met within tolerance (outer loop `rtol=0.01` at the end; inner loops stop at normalized relative error thresholds of 0.1 and 0.01).
- **Industry, non-energy-intensive branches**: employee distribution with the same specific-consumption floor.
- **Self-generation**: included for power by default (`self_generation=True`); the flag only has a fully implemented effect for power/industry.

### 3.2 Spatial disaggregation (private households)

```mermaid
C4Component
    title Component view — Spatial disaggregation of household power

    Container_Boundary(hh, "Household spatial branch") {
        Component(phh, "pipe_household_temporal", "Python", "Temporal entry point that embeds the spatial result")
        Component(hhproc, "households", "Python", "Extracts district x household-size annual consumption")
        Component(api, "api_reader", "Python", "OpenFFE table 55 and income")
        Component(fix, "utils.fix_region_id", "Python", "Converts AGS to 8-digit regional_id")
    }

    ContainerDb(out, "Output", "15-min time series")
    Rel(phh, hhproc, "Calls")
    Rel(hhproc, api, "Table 55, income")
    Rel(hhproc, fix, "Normalizes region ids")
    Rel(phh, out, "Returns annual x district scaled to 15 min")
```

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `households.households_power_consumption(year, use_cache, scenario_id=2, weight_by_income)` | Loads OpenFFE table 55, keeps household sizes 1–4 (internal ids 2–5), filters scenario 2 after 2017, converts kWh→MWh. | OpenFFE spatial 55, optional income per capita. | `DataFrame` index `regional_id`, columns household size, MWh/a. |
| `households.adjust_by_income(df, year)` | Optional income weighting; income data are only available up to 2016, so later years are clamped to 2016. | District income. | Income-weighted consumption. |
| `pipe_household_temporal.temporal_disaggregation_households_slp(...)` | Sums household sizes to annual district consumption and immediately builds the 15-min series; **no separate spatial artifact is cached**. | Year, `weight_by_income`; `by`/`scale_by_pop` are accepted but currently unused. | 15-min × `regional_id`. |

**Note:** the function name/docstring says “spatial disaggregation”, but its return value is the temporal series. Spatial disaggregation is implicit in the OpenFFE table 55 district values. The top-down population variant is not implemented.

### 3.3 Spatial disaggregation (electric vehicles)

```mermaid
C4Component
    title Component view — Spatial disaggregation of EV power

    Container_Boundary(ev, "EV spatial branch") {
        Component(pev, "pipe_ev_regional_consumption", "Python", "Scenario orchestration and cache")
        Component(evp, "electric_vehicles", "Python", "Stock, mileage, consumption, regional distribution")
        Component(kba, "KBA / UGR inputs", "CSV", "Registrations, commercial share, scenarios, mobility")
    }

    ContainerDb(out, "Output cache", "CSV")
    Rel(pev, evp, "Calls")
    Rel(evp, kba, "Reads")
    Rel(pev, out, "Reads/writes electric_vehicle_consumption_by_regional_id_*.csv")
```

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `pipe_ev_regional_consumption.electric_vehicle_consumption_by_regional_id(year, szenario, s2_szenario)` | Public cache-aware entry point. Scenarios: `KBA_1`, `KBA_2` (`ambit`/`trend`/`regio`), `UGR`. | Year 2017–2045 for KBA, 2014–2045 for UGR. | `DataFrame` index `regional_id`, column `power[mwh]`. |
| `electric_vehicles.registered_electric_vehicles_by_regional_id(year)` | Historical EV stock per district. | KBA registrations. | EV count per district. |
| `electric_vehicles.share_of_commercial_vehicles_by_regional_id(year)` | Private share = `1 − commercial share`. | Commercial share table. | Share per district. |
| `electric_vehicles.s1_future_ev_stock_15mio_by_2030(...)` | `KBA_1`: 15 mio EVs by 2030, only EVs by 2045. | Political target, baseline stock. | National EV stock. |
| `electric_vehicles.s2_future_ev_stock(year, szenario)` | `KBA_2`: literature scenarios. | `predicted_evs_s2.csv`. | National EV stock. |
| `electric_vehicles.get_normalized_ev_distribution_by_region()` | Regional allocation key from latest historical KBA stock. | Latest registrations. | Normalized shares summing to 1. |
| `electric_vehicles.regional_dissaggregation_ev_consumption(...)` | Distributes national EV consumption by normalized regional stock. | National consumption, shares. | District consumption. |
| `electric_vehicles.calculate_avg_km_by_car(year)` / `calculate_avg_mwh_per_km()` | Mileage and efficiency assumptions. | `avg_km_by_car.csv`. | Scalars. |

**EV spatial formula**

```
EV_consumption(region) = EV_stock(region) × (1 − commercial_share(region))
                         × avg_km_per_car × avg_MWh_per_km
```

For future KBA years the national stock is projected first, then distributed by the normalized regional stock and finally multiplied by the private share. The UGR branch starts from UGR mobility electricity in private households and uses the same normalized regional stock.

### 3.4 Temporal disaggregation (CTS and industry)

```mermaid
C4Component
    title Component view — Temporal disaggregation of power for CTS and industry

    Container_Boundary(tmp, "Temporal disaggregation") {
        Component(pt, "pipe_temporal", "Python", "Cache-aware orchestration per sector/carrier")
        Component(tp, "temporal", "Python", "Shift profiles, VDEW SLPs, year index, dispatch by sector")
        Component(app, "application/effects", "Python", "Supplies application-level annual consumption")
        Component(map, "configs.mappings", "Python", "WZ to shift profile, WZ to CTR SLP, state codes")
    }

    ContainerDb(proc, "Processed cache", "CSV")
    ContainerDb(out, "Output cache", "CSV")

    Rel(pt, app, "Calls disagg_applications_efficiency_factor")
    Rel(pt, tp, "Calls sector-specific disaggregation")
    Rel(tp, map, "Uses mappings")
    Rel(tp, proc, "Reads shift-profile cache")
    Rel(pt, out, "Reads/writes con_disagg_temp_{year}_{sector}_power.csv")
```

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `pipe_temporal.disaggregate_temporal(energy_carrier, sector, year, ...)` | Public entry point; validates, caches, dispatches, enforces total preservation and no-NaN. | Carrier, sector, year 2000–2045, `float_precision=10`, `save_to_cache`. | 15-min × MultiIndex `(regional_id, industry_sector)`. |
| `temporal.disaggregate_temporal_industry(...)` | Industry: multiplies annual regional/WZ consumption by a normalized shift profile. | Annual 88×400 (aggregated to WZ), `low=0.5`. | 35040/35136 × (400×industry sectors). |
| `temporal.get_shift_load_profiles_by_year(year, low)` | Builds and caches normalized 15-min shift profiles for all 16 states. | Year, low-load level, holidays. | MultiIndex `(state, shift_profile)` × 15-min. |
| `temporal.get_shift_load_profiles_by_state_and_year(...)` | Generates S1/S2/S3 shift profiles honouring state holidays and special days. | State, year, low. | Normalized profiles (`S1_WT`, `S1_WT_SA`, `S1_WT_SA_SO`, S2/S3 variants). |
| `mappings.shift_profile_industry()` | Assigns one shift profile per WZ 5–33. | — | `{wz: profile_name}`. |
| `temporal.disaggregate_temporal_power_CTS(...)` | CTS: multiplies annual regional/WZ consumption by the WZ-specific VDEW SLP of the state. | Annual 58×400, year. | 15-min × `(LK, WZ)`. |
| `temporal.get_CTS_power_slp(state, year)` | Builds state/year-specific normalized 15-min SLPs. | State, year, holidays (`holidays.DE`). | Columns `H0,L0,L1,L2,G0..G6`, each summing to 1. |
| `mappings.load_profiles_cts_power()` | Assigns a VDEW profile to each CTS WZ. | — | `{wz: 'G3'|'G1'|...}`. |
| `temporal.make_year_index(year, "15min", tz)` | Creates the exact year index (35040/35136 rows). | Year, frequency, timezone. | `DatetimeIndex`. |

**Temporal allocation rules**

- **Industry (power)**: `load(wz, region, t) = annual(wz, region) × shift_profile(state(region), profile(wz), t)`. `low=0.5` is passed by `pipe_temporal` (the function docstring mentions 0.35 but the pipeline call uses 0.5).
- **CTS (power)**: `load(wz, region, t) = annual(wz, region) × SLP(state(region), year, profile(wz), t)`. Profiles are resolved per quarter/hour/day-type combination using `WIZ` (winter), `SOZ` (summer) and `UEZ` (transition) seasons, and workday/Saturday/Sunday/holiday masks.
- **Aggregation before temporal allocation**: `consumption_data.T.groupby(level=0).sum().T` collapses the application dimension; the temporal step works at WZ level.
- **DST**: the year index is created in UTC and converted to `Europe/Berlin` (`get_timezone("DE")`), so a local year contains 35040 or 35136 steps.

### 3.5 Temporal disaggregation (private households)

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `pipe_household_temporal.temporal_disaggregation_households_slp(by, year, weight_by_income, scale_by_pop)` | Sums annual household consumption across sizes, maps districts to federal states, multiplies by the state's H0 profile. | Year, optional income weighting. | 15-min × `regional_id`. |
| `temporal.get_CTS_power_slp(state, year)` | Reused as the H0 profile provider. | State, year. | Normalized H0 15-min series. |
| `utils.create_weekday_workday_holiday_mask` | Not used in the household SLP path (the SLP function builds its own masks); used by EV profiles. | — | — |

**Household temporal formula**

```
load(region, t) = annual_households(region) × H0_slp(state(region), t)
```

Special handling: the function merges Eisenach (`16056`) into Wartburgkreis (`16063`) after disaggregation and asserts that the total annual and disaggregated sums match.

### 3.6 Temporal disaggregation (electric vehicles)

| Component | Purpose | Inputs | Outputs |
|---|---|---|---|
| `pipe_ev_temporal.electric_vehicle_consumption_by_region_id_and_temporal_resolution(year, szenario, s2_szenario)` | Cache-aware entry point; iterates over states and applies a normalized annual charging profile. | Year, scenario. | 10-min × MultiIndex `(regional_id, charging_location)`. |
| `electric_vehicles.get_normalized_yearly_ev_charging_profile(year, state, charging_location)` | Builds a normalized 10-min year from workday/weekend daily profiles and state holidays. | State, year, `all` or `home`. | 10-min profile summing to 1. |
| `electric_vehicles.disaggregate_temporal_ev_consumption_for_state(...)` | Multiplies each district's annual EV consumption by the state's annual charging profile. | Annual EV consumption, state, profile. | 10-min × district × charging location. |

**EV temporal rules**

- `KBA_1`/`KBA_2` use `charging_location="all"` (home + work + public).
- `UGR` uses `charging_location="home"` because it already represents household electricity.
- Resolution is **10 minutes** (144 steps/day), not 15 minutes.
- Sum preservation is asserted before caching.

---

## 4. Level 4 — Code

### 4.1 Call graph — spatial power for CTS/industry

```mermaid
flowchart TD
    A["get_consumption_data(year, 'power')"] --> B{"cache exists?"}
    B -- yes --> Z["Return con_{year}_power.csv"]
    B -- no --> C["get_consumption_data_historical_and_future(year, self_generation)"]
    C --> D["get_ugr_data_ranges(year)"]
    C --> E["apply_activity_driver(...) if year > 2020"]
    C --> F["get_employees_per_industry_sector_and_regional_ids(year)"]
    C --> G["resolve_ugr_industry_sector_ranges_by_employees(...)"]
    C --> H["calculate_self_generation(...)"]
    C --> I["get_regional_energy_consumption(year) (JEVI)"]
    C --> J["calculate_iteratively_industry_regional_consumption(...)"]
    J --> K["88 x 400 power, gas, petrol"]
    K --> L["cache con_{year}_power.csv"]
```

### 4.2 Call graph — temporal power for CTS/industry

```mermaid
flowchart TD
    A["disaggregate_temporal('power', sector, year)"] --> B{"cache exists?"}
    B -- yes --> Z["Return con_disagg_temp_{year}_{sector}_power.csv"]
    B -- no --> C["disagg_applications_efficiency_factor(sector, 'power', year)"]
    C --> D["get_consumption_data_per_indsutry_sector_energy_carrier(...)"]
    D --> E["get_consumption_data(...)"]
    C --> F["dissaggregate_for_applications(...)"]
    F --> G["get_application_dissaggregation_factors(...)"]
    C --> H["apply_efficiency_factor(...)"]
    A --> I["aggregate applications by WZ"]
    I --> J{"sector"}
    J -- industry --> K["disaggregate_temporal_industry(low=0.5)"]
    K --> L["get_shift_load_profiles_by_year(year)"]
    L --> M["get_shift_load_profiles_by_state_and_year(state)"]
    J -- cts --> N["disaggregate_temporal_power_CTS"]
    N --> O["get_CTS_power_slp(state, year)"]
    O --> P["load_power_load_profile(profile)"]
    K --> Q["sanity: sum preserved, no NaN"]
    N --> Q
    Q --> R["cache temporal CSV"]
```

### 4.3 Function reference — spatial

| Function | Signature (abridged) | Input shape | Output shape | Key invariant |
|---|---|---|---|---|
| `get_consumption_data` | `(year: int, energy_carrier: str, force_preprocessing=False, self_generation=True)` | — | `88 × 400` | Valid year 2000–2050; carrier ∈ {power, gas, petrol}; no NaN. |
| `get_consumption_data_per_indsutry_sector_energy_carrier` | `(year, cts_or_industry, energy_carrier, ...)` | — | `29 × 400` or `58 × 400` | `cts_or_industry` ∈ {cts, industry}. |
| `get_consumption_data_historical_and_future` | `(year, self_generation=True)` | — | `(power 88×400, gas 88×400, petrol 88×400)` | No NaN in all three. |
| `get_ugr_data_ranges` | `(year, force_preprocessing=False)` | Raw UGR CSV | `48 × 3` | Year 2000–2020; TJ→MWh. |
| `resolve_ugr_industry_sector_ranges_by_employees` | `(ugr_ranges, employees)` | `48 × 3`, `88 × 400` | `88 × 3` | Range totals preserved by employee share. |
| `calculate_self_generation` | `(ugr_data, total_gas_self, decomp_power, year_for_projection)` | `88 × 3` | `88 × N` + factors | Self-generation split per WZ. |
| `get_regional_energy_consumption` | `(year)` | — | `400 × M` | JEVI 2003–2017 clamped; 402→400 normalization. |
| `calculate_iteratively_industry_regional_consumption` | `(sector_ugr, jevi, employees, self_generation=True)` | `88 × N`, `400 × M`, `88 × 400` | `[88×400, 88×400, 88×400]` | UGR total preserved within `rtol=0.01`; no NaN. |
| `filter_consumption_data_per_cts_or_industry` | `(consumption_data, cts_or_industry)` | `88 × 400` | `29/58 × 400` | Sector mapping from `dict_cts_or_industry_per_industry_sector()`. |
| `dissaggregate_for_applications` | `(consumption_data, year, sector, energy_carrier)` | `29/58 × 400` | `400 × (WZ×application)` | Sum before = sum after. |
| `get_application_dissaggregation_factors` | `(sector, energy_carrier)` | — | `WZ × application` shares | Power industry: 11 applications; power CTS: 8. |
| `apply_efficiency_factor` | `(consumption_data, sector, energy_carrier, year)` | Application-level | Same shape | 1.0 for year ≤ 2019; compound afterwards. |
| `disagg_applications_efficiency_factor` | `(sector, energy_carrier, year, ...)` | — | Application-level | Sum preserved. |

### 4.4 Function reference — temporal

| Function | Signature (abridged) | Input shape | Output shape | Key invariant |
|---|---|---|---|---|
| `disaggregate_temporal` | `(energy_carrier, sector, year, force_preprocessing=False, float_precision=10, save_to_cache=True, self_generation=True)` | — | `T × (400 × WZ)` | Year 2000–2045; sum preserved; no NaN. |
| `disaggregate_temporal_industry` | `(consumption_data, year, low=0.5, force_preprocessing=False)` | `400 × WZ` | `T × (400 × WZ)` | Every SLP column sums to 1; total preserved. |
| `get_shift_load_profiles_by_year` | `(year, low=0.5, force_preprocessing=False)` | — | `T × (16 states × 9 shifts)` | Each column sums to 1. |
| `get_shift_load_profiles_by_state_and_year` | `(state, low=0.5, year=2015)` | — | `T × 9` | State must be one of 16 abbreviations. |
| `disaggregate_temporal_power_CTS` | `(consumption_data, year)` | `400 × 58` | `T × (LK × WZ)` | Sum preserved. |
| `get_CTS_power_slp` | `(state, year)` | — | `T × 11` | `T` matches `make_year_index`; each profile sums to ~1. |
| `make_year_index` | `(year, freq, tz)` | — | `DatetimeIndex` | 35040 rows (35136 in leap years) for 15 min. |
| `get_normalized_yearly_ev_charging_profile` | `(year, state, charging_location)` | Daily 10-min profiles | `52560 × 3` (or ×1) | Sum = 1; 144 steps/day. |
| `temporal_disaggregation_households_slp` | `(by, year, weight_by_income=False, scale_by_pop=False)` | OpenFFE table 55 | `T × 400` | Total annual = total disaggregated. |

### 4.5 DataFrame contracts

| Artifact | Index | Columns | Values |
|---|---|---|---|
| UGR ranges | 48 production ranges | `power[MWh]`, `gas[MWh]`, `petrol[MWh]` | MWh/a |
| Employees | 88 WZ | 400 `regional_id` | persons |
| Spatial consumption | 88 WZ | 400 `regional_id` | MWh/a |
| Filtered consumption | 29 (industry) or 58 (CTS) WZ | 400 `regional_id` | MWh/a |
| Application consumption | 400 `regional_id` | MultiIndex `(industry_sector, application)` | MWh/a |
| Temporal industry/CTS | `DatetimeIndex` (15 min) | MultiIndex `(regional_id, industry_sector)` | MWh per 15 min |
| Household temporal | `DatetimeIndex` (15 min) | `regional_id` | MWh per 15 min |
| EV spatial | `regional_id` | `power[mwh]` | MWh/a |
| EV temporal | `DatetimeIndex` (10 min) | MultiIndex `(regional_id, charging_location)` | MWh per 10 min |

### 4.6 Formula summary

**Spatial**

```
# Resolve 48 UGR ranges to 88 WZ
consumption(wz) = consumption(range) * employees(wz) / sum(employees in range)

# CTS allocation
consumption(wz, region) = consumption(wz) * employees(wz, region) / employees(wz)

# Industry energy-intensive branches
repeat up to 8 outer iterations:
    adjust specific consumption so that
        sum_region(consumption(wz, region)) ≈ UGR(wz)
        sum_wz(consumption(wz, region))  ≈ JEVI(region)
    enforce specific consumption >= 10 MWh/employee

# Application split
consumption(wz, app, region) = consumption(wz, region) * share(wz, app)
# process heat for industry: split into <100C, 100-200C, 200-500C, >500C

# Efficiency (year > 2019)
factor = (1 - rate_2035) ^ min(year - 2019, 16)
       * (1 - rate_2045) ^ max(year - 2035, 0)
```

**Temporal**

```
# Industry
load(wz, region, t) = annual(wz, region) * shift_profile(state(region), profile(wz), t)

# CTS
load(wz, region, t) = annual(wz, region) * slp(state(region), year, profile(wz), t)

# Households
load(region, t) = annual(region) * H0_slp(state(region), t)

# EVs
load(region, loc, t) = annual(region) * charging_profile(state(region), loc, day_type(t), t)
```

**EV spatial**

```
EV_consumption(region) = EV_stock(region) * (1 - commercial_share(region))
                         * avg_km_per_car * avg_MWh_per_km
```

---

## 5. Cache and configuration reference

| Config key (`base_config.yaml`) | Path / pattern | Written by | Content |
|---|---|---|---|
| `consumption_data_cache_dir` / `_file` | `data/output/consumption/consumption_data/con_{year}_{energy_carrier}.csv` | `get_consumption_data` | 88 × 400 annual MWh |
| `consumption_data_with_efficiency_factor_cache_dir` / `_file` | `data/output/applications/disagg_applications_efficiency_factor/con_eff_{year}_{sector}_{energy_carrier}.csv` | `disagg_applications_efficiency_factor` | Application-level annual MWh |
| `consumption_disaggregate_temporal_cache_dir` / `_file` | `data/output/temporal/consumption_disaggregate_temporal/con_disagg_temp_{year}_{sector}_{energy_carrier}.csv` | `disaggregate_temporal` | 15-min time series |
| `shift_load_profiles_cache_dir` / `_file` | `data/processed/temporal/shift_load_profiles_by_year/shift_load_profiles_{year}.csv` | `get_shift_load_profiles_by_year` | State × shift 15-min profiles |
| `preprocessed_dir` | `data/processed/ugr/ugr_preprocessed_{year}.csv` | `get_ugr_data_ranges` | 48 × 3 national ranges |
| `employees_processed_dir` / `_pattern` | `data/processed/employees/employees_preprocessed_{year}.csv` | `get_employees_per_industry_sector_and_regional_ids` | 88 × 400 employees |
| `electric_vehicle_consumption_by_regional_id_cache_dir` / `_file` | `data/processed/electric_vehicles/electric_vehicle_consumption_by_regional_id/electric_vehicle_consumption_by_regional_id_{year}_{szenario}_{s2_szenario}.csv` | `electric_vehicle_consumption_by_regional_id` | EV annual per district |
| `electric_vehicle_consumption_by_regional_id_temporal_cache_dir` / `_file` | `data/processed/electric_vehicles/electric_vehicle_consumption_by_regional_id_temporal/...` | `electric_vehicle_consumption_by_region_id_and_temporal_resolution` | EV 10-min per district/location |
| `year_for_regional_normalization` | `2023` | `normalize_region_ids_rows` | Target 400-district AGS vintage |
| `regional_id_changes_files` | `data/raw/regional/ags_lk_changes/changes_{year}to{year_next}.csv` | `normalize_region_ids_rows` | AGS change mapping |

Other relevant config keys: `ugr_genisis_year_start=2000`, `ugr_genisis_year_end=2020`, `first_year_existing_registration_data_kba=2017`, `last_year_existing_registration_data_kba=2024`, `first_year_existing_fuel_consumption_ugr=2014`, `last_year_existing_fuel_consumption_ugr=2022`, `base_year=2015`.

### 5.1 Input data map

| Input | Location | Used by |
|---|---|---|
| UGR national energy use (48 ranges, 2000–2020) | `data/raw/dimensionless/ugr_2000to2020.csv` | `get_ugr_data_ranges` |
| GENISIS → internal WZ mapping | `src/configs/genisis_wz_dict.csv` | `get_ugr_data_ranges` |
| Power decomposition factors (`Endenergieverbrauch Strom`) | `data/raw/dimensionless/decomposition_factors.xlsx` | `load_decomposition_factors_power` |
| Process-heat temperature shares | `data/raw/dimensionless/decomposition_factors.xlsx` | `load_decomposition_factors_temperature_industry` |
| Efficiency enhancement rates | `data/raw/temporal/Efficiency_Enhancement_Rates_Applications.xlsx` | `load_efficiency_rate`, `apply_efficiency_factor` |
| Activity drivers | `data/raw/temporal/Activity_drivers.xlsx` | `apply_activity_driver` |
| VDEW power SLPs | `data/raw/temporal/power_load_profiles/39_VDEW_Strom_Repräsentative_Profile_{profile}.xlsx` | `load_power_load_profile`, `get_CTS_power_slp` |
| Household consumption by size | OpenFFE spatial 55 | `get_power_consumption_by_HH_size` |
| Income per capita | OpenFFE API | `adjust_by_income` |
| JEVI manufacturing consumption | OpenFFE spatial 15 | `get_manufacturing_energy_consumption` |
| Employees (historical/future) | OpenFFE spatial 18 / 27 | `get_historical_employees`, `get_future_employees` |
| EV registrations / commercial shares | `data/raw/electric_vehicles/registered_evs_by_regional_id`, `share_of_commercial_vehicles_by_regional_id` | EV spatial branch |
| Average km / EV scenarios / UGR mobility | `data/raw/electric_vehicles/avg_km_by_car.csv`, `predicted_evs_s2.csv`, `ugr_85521-15_priv_households_energy_carrier_mobility.csv` | EV spatial branch |
| EV charging profiles | `data/raw/electric_vehicles/ev_charging_profiles_all`, `ev_charging_profiles_home` | EV temporal branch |
| Regional AGS changes | `data/raw/regional/ags_lk_changes/` | `normalize_region_ids_rows` |
| NUTS-3 shapefile | `data/raw/regional/nuts3_shapefile.csv` | Mapping/plots |

---

## 6. Cross-cutting behaviour

### 6.1 Caching strategy

- Every public pipeline checks its CSV cache unless `force_preprocessing=True`, logs whether it hit or missed, and writes the cache after successful computation.
- The cache key always includes `year`, `energy_carrier`, and (where needed) `sector` or EV scenario.
- Caches are the de-facto integration contract between pipeline stages: downstream stages read the previous stage's cache rather than re-running upstream code.
- `float_precision=10` reduces temporal CSV size (the docstring warns full-precision CTS gas would be several GB).

### 6.2 Validation gates

| Stage | Gate |
|---|---|
| Spatial consumption | Year/carrier/sector whitelists; no NaN; UGR total preserved within 1 %. |
| Applications | Sum of disaggregated values must equal the input sum; no NaN. |
| Temporal | Sum of time series must equal annual sum (`atol=1e-6`); no NaN; SLP columns must sum to 1; index alignment asserted for CTS. |
| Households | Total annual = total disaggregated (`np.isclose`). |
| EVs | No NaN; temporal sum = spatial sum; normalized profiles sum to 1. |

### 6.3 Region-id handling

- `fix_region_id` converts raw AGS values to an 8-digit string and drops the last three digits, producing the district-level `regional_id`.
- Historical inputs (e.g. 402 districts) are normalized to the 2023 vintage (400 districts) with `data/raw/regional/ags_lk_changes/changes_{year}to{year_next}.csv`.
- Households additionally merge Eisenach (`16056`) into Wartburgkreis (`16063`).

### 6.4 Time zones and calendars

- 15-min grids are built in UTC and converted to `Europe/Berlin` (`get_timezone("DE")`), yielding 35040 steps (35136 in leap years).
- Industry and CTS profiles use state-specific holidays from the `holidays` package; Dec 24 and Dec 31 are treated as Saturdays.
- EV profiles are 10-min and use `create_weekday_workday_holiday_mask`.

---

## 7. Assumptions, limitations and known issues

1. **Sector meaning is narrower than the project name.** In the code, `sector` ∈ {`cts`, `industry`}; private households are handled by a separate branch (`pipe_household_temporal` + `households.py`), and `get_consumption_data` never includes households.
2. **Self-generation** is fully wired for power/gas; the README explicitly marks gas/petrol handling as unfinished. The `self_generation` flag is documented as only implemented for power and industry.
3. **CTS spatial allocation is employee-based only.** It does not use JEVI district totals; only energy-intensive industry branches are calibrated to JEVI.
4. **JEVI availability** is 2003–2017; earlier/later years are clamped to 2003/2017. UGR ends in 2020; later years are projected with activity drivers. Future employees are clamped to 2035.
5. **Income weighting for households** is limited to 2016 data; later years reuse 2016 income.
6. **No standalone household spatial output/cache.** `temporal_disaggregation_households_slp` returns only the 15-min series; the annual spatial result lives in the OpenFFE table and is not persisted as a pipeline artifact.
7. **`by` and `scale_by_pop` are accepted but unused** in `temporal_disaggregation_households_slp`; the top-down population variant is not implemented.
8. **EV scenario scope differs:** KBA covers all charging locations; UGR covers home charging only, because UGR already represents household electricity.
9. **Temporal resolution differs:** 15 min for households/CTS/industry, 10 min for EVs. There is no common resampling step in the repository.
10. **Docstring/code drift:** `disaggregate_temporal_industry` documents `low=0.35` but `pipe_temporal` passes `low=0.5`; some docstrings say “10 min” for EV (correct) while others describe 15 min. `disaggregate_temporal` caps years at 2045 while `get_consumption_data` allows 2050.
11. **Fuel switch and hydrogen are out of scope** for this document; `pipe_heat` produces electricity loads from gas/petrol switching in a separate downstream path.
12. **Mermaid C4 diagrams are documentation, not a generated architecture model.** There is no Structurizr workspace in the repository; diagrams must be kept in sync manually.

---

## 8. Traceability matrix

| Output | Spatial function(s) | Temporal function | Resolution | Cache |
|---|---|---|---|---|
| Industry power, annual, district | `get_consumption_data` → `calculate_iteratively_industry_regional_consumption` | — | annual | `data/output/consumption/consumption_data/con_{year}_power.csv` |
| CTS power, annual, district | `get_consumption_data` → employee allocation | — | annual | same file |
| Industry power, application-level | `disagg_applications_efficiency_factor` | — | annual | `con_eff_{year}_industry_power.csv` |
| CTS power, application-level | `disagg_applications_efficiency_factor` | — | annual | `con_eff_{year}_cts_power.csv` |
| Industry power, 15-min, district×WZ | — | `disaggregate_temporal` → `disaggregate_temporal_industry` | 15 min | `con_disagg_temp_{year}_industry_power.csv` |
| CTS power, 15-min, district×WZ | — | `disaggregate_temporal` → `disaggregate_temporal_power_CTS` | 15 min | `con_disagg_temp_{year}_cts_power.csv` |
| Household power, 15-min, district | `households_power_consumption` (API) | `temporal_disaggregation_households_slp` | 15 min | not cached by pipeline |
| EV power, annual, district | `electric_vehicle_consumption_by_regional_id` | — | annual | `processed/electric_vehicles/.../{year}_{szenario}_{s2}.csv` |
| EV power, 10-min, district×location | `electric_vehicle_consumption_by_regional_id` | `electric_vehicle_consumption_by_region_id_and_temporal_resolution` | 10 min | `processed/electric_vehicles/..._temporal/...` |

---

## 9. Where to start reading the code

| Goal | File | Function |
|---|---|---|
| Understand national→district allocation | `src/data_processing/consumption.py` | `calculate_iteratively_industry_regional_consumption` |
| Understand application split | `src/data_processing/application.py` | `dissaggregate_for_applications` |
| Understand efficiency projection | `src/data_processing/effects.py` | `apply_efficiency_factor` |
| Understand industry load profiles | `src/data_processing/temporal.py` | `get_shift_load_profiles_by_state_and_year` |
| Understand CTS SLPs | `src/data_processing/temporal.py` | `get_CTS_power_slp`, `disaggregate_temporal_power_CTS` |
| Understand household series | `src/pipeline/pipe_household_temporal.py` | `temporal_disaggregation_households_slp` |
| Understand EV branch | `src/pipeline/pipe_ev_regional_consumption.py`, `src/pipeline/pipe_ev_temporal.py` | main functions |
| Run a single stage | `src/execution/execution_*.py` | `main` |
