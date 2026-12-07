# Power Input Data Inventory — Static Files and OpenData Tables

| Item | Value |
|---|---|
| Scope | Inputs read on the **electricity (`power`)** path: CTS, industry, private households, electric vehicles |
| Excludes | Gas-only / petrol-only files (except where noted as auxiliary), generated caches, plotting-only files |
| Verified against | `main` @ `008d8f7` |
| Source of truth | `src/data_access/local_reader.py`, `src/data_access/api_reader.py`, `src/pipeline/pipe_consumption.py`, `src/pipeline/pipe_temporal.py`, `src/pipeline/pipe_household_temporal.py`, `src/pipeline/pipe_ev_*` |
| Related docs | [C4 power disaggregation](c4-power-disaggregation.md), [consumption](consumption.md), [temporal](temporal.md), [household](household.md) |

**Conventions**

- `Rows × cols` is the shape **as read by the loader**, not necessarily the raw file shape.
- `dtype` is the pandas dtype observed in this repository; raw Excel cells may be stored differently (e.g. all `object` because of multi-row headers).
- `object` usually means string, mixed numeric/string, or a column containing `"-"` placeholders.
- Units are stated explicitly; the model internally works in **MWh** for energy and **persons** for employees.

---

## 1. Static Excel / CSV files used for power

### 1.1 Summary

| # | File / pattern | Format | Rows × cols (raw) | Power role |
|---|---|---|---|---|
| 1 | `data/raw/dimensionless/ugr_2000to2020.csv` | CSV, `;`, BOM | 13,377 × 21 | National annual power consumption per 48 UGR production ranges |
| 2 | `src/configs/genisis_wz_dict.csv` | CSV, `,` | 48 × 2 | Maps GENISIS/CPA codes to the 48 internal ranges |
| 3 | `data/raw/temporal/Activity_drivers.xlsx` | XLSX, 4 used sheets | 37 × 30 / 37 × 59 | Future activity drivers: employees and consumption |
| 4 | `data/raw/dimensionless/decomposition_factors.xlsx` | XLSX, 3 used sheets | 88 × 11; 29 × 5; 88 × 8 | Power application shares and process-heat temperature shares (gas sheet auxiliary) |
| 5 | `data/raw/temporal/Efficiency_Enhancement_Rates_Applications.xlsx` | XLSX, 2 used sheets | 2 × 10; 29 × 3 | Efficiency enhancement rates for CTS power and industry power |
| 6 | `data/raw/temporal/power_load_profiles/39_VDEW_Strom_Repräsentative_Profile_{profile}.xlsx` | XLSX, 11 files | 99 × 10 each | VDEW standard load profiles (H0, L0–L2, G0–G6) |
| 7 | `data/raw/regional/ags_lk_changes/changes_{year}to{year_next}.csv` | CSV, `,` | 1–29 × 2 | AGS district-id change mapping for normalization to 2023 |
| 8 | `data/raw/dimensionless/energiebilanz/bilanz{yy}d.xlsx` | XLSX, sheet `nat` | 71 × 35 | Auxiliary: gas industry self-consumption (read during power runs) |
| 9 | `data/raw/electric_vehicles/registered_evs_by_regional_id/registered_evs_{year}.csv` | CSV, `,` | 400 × 2 | Historical EV stock per district |
| 10 | `data/raw/electric_vehicles/share_of_commercial_vehicles_by_regional_id/share_of_commercial_vehicles_{year}.csv` | CSV, `;` | 400 × 2 | Commercial EV share per district |
| 11 | `data/raw/electric_vehicles/avg_km_by_car.csv` | CSV, `,` | 5 × 2 | Average annual km per EV |
| 12 | `data/raw/electric_vehicles/predicted_evs_s2.csv` | CSV, `,` | 5 × 4 | KBA_2 future EV stock scenarios |
| 13 | `data/raw/electric_vehicles/ugr_85521-15_priv_households_energy_carrier_mobility.csv` | CSV, `;` | 243 × 9 | UGR mobility energy consumption by carrier |
| 14 | `data/raw/electric_vehicles/ev_charging_profiles_all/ev_charging_profile_{type}_{day_type}.csv` | CSV, `;` | 145 × 4 each | EV charging profiles, all locations |
| 15 | `data/raw/electric_vehicles/ev_charging_profiles_home/ev_charging_profile_total_{day_type}.csv` | CSV, `;` | 145 × 4 each | EV charging profiles, home only |

Supporting/reference files that are **not on the power calculation path** (used for plotting, temperature/heat, or regional lookups) are listed separately in §1.9.

---

### 1.2 `ugr_2000to2020.csv`

**Path:** `data/raw/dimensionless/ugr_2000to2020.csv`
**Format:** semicolon-separated CSV, UTF-8 with BOM, decimal point. `-` denotes a missing value.
**Source:** GENESIS 85121-0002, “Verwendung von Energie”, snapshot 2000–2020.
**Used by:** `get_ugr_data_ranges()` in `src/data_processing/consumption.py`.

| Column | Raw dtype | Description |
|---|---|---|
| `statistics_code` | `int64` | GENESIS statistic id, always `85121` |
| `statistics_label` | `object` | Statistic name (“Energiegesamtrechnung”) |
| `time_code` | `object` | Time granularity code (`JAHR`) |
| `time_label` | `object` | Time granularity label (`Jahr`) |
| `time` | `int64` | **Used.** Year, 2000–2020 |
| `1_variable_code` | `object` | Region variable code (`DINSG`) |
| `1_variable_label` | `object` | Region variable label |
| `1_variable_attribute_code` | `object` | Region code (`DG` = Germany) |
| `1_variable_attribute_label` | `object` | Region label |
| `2_variable_code` | `object` | Production-range variable code (`CP08U3`) |
| `2_variable_label` | `object` | Production-range variable label |
| `2_variable_attribute_code` | `object` | **Used.** CPA08 production-range code (mapped via `genisis_wz_dict.csv`) |
| `2_variable_attribute_label` | `object` | Production-range label |
| `3_variable_code` | `object` | Energy-carrier variable code (`ENRG04`) |
| `3_variable_label` | `object` | Energy-carrier variable label |
| `3_variable_attribute_code` | `object` | **Used.** Carrier code: `EKT-02` power, `GAS-01` gas, petroleum codes |
| `3_variable_attribute_label` | `object` | Carrier label |
| `value` | `object` | **Used.** Numeric value or `"-"`; converted to float, `-` → 0 |
| `value_unit` | `object` | Unit (`TJ`) |
| `value_variable_code` | `object` | Value variable code (`ENR001`) |
| `value_variable_label` | `object` | Value variable label (“Verwendung von Energie”) |

**Loader behaviour:** drops the unused descriptive columns, filters `time == year`, maps `2_variable_attribute_code` to `industry_code_ranges`, keeps the three carrier codes, pivots to 48 ranges × 3 carriers, and converts `TJ` to `MWh` by `value × 1000 / 3.6`.

---

### 1.3 `genisis_wz_dict.csv`

**Path:** `src/configs/genisis_wz_dict.csv`
**Format:** comma-separated CSV.
**Used by:** `load_genisis_wz_sector_mapping_file()` → `get_ugr_data_ranges()`.

| Column | Raw dtype | Description |
|---|---|---|
| `industry_code_ranges` | `object` | Internal 48-range label, e.g. `1`, `7-9`, `37-39`, `90-99` |
| `genisis_industry_code` | `object` | GENISIS/CPA08 code, e.g. `CPA08-01`, `CPA08-J` |

Shape: 48 × 2. One row per UGR production range.

---

### 1.4 `Activity_drivers.xlsx`

**Path:** `data/raw/temporal/Activity_drivers.xlsx`
**Format:** XLSX, one table per sheet. The first data row holds `year` plus numeric WZ codes, so the loader uses `skiprows=1` to make that row the header and then `set_index("year")`.
**Used by:** `load_activity_driver_employees()` (`src/data_access/local_reader.py`, for future employees) and `load_activity_driver_consumption()` (for future consumption in `apply_activity_driver`).

| Sheet | Raw shape | Loaded shape | Columns | dtype | Meaning |
|---|---|---|---|---|---|
| `drivers_industry_emp` | 37 × 30 | 36 × 29 | WZ 5–33 | `float64` | Employee activity driver, industry |
| `drivers_cts_emp` | 37 × 59 | 36 × 58 | WZ 1, 2, 3, 36–99 | `float64` | Employee activity driver, CTS |
| `drivers_industry_gva` | 37 × 30 | 36 × 29 | WZ 5–33 | `float64` | Gross value added driver, industry |
| `drivers_cts_area` | 37 × 59 | 36 × 58 | WZ 1, 2, 3, 36–99 | `float64` | Area/value driver, CTS |
| `Namen WZ` | 87 × 2 | 87 × 2 | WZ code (`int64`), German name (`object`) | mixed | Lookup table only |

**Loaded schema (all four data sheets):**

| Column | dtype | Description |
|---|---|---|
| `year` (index) | `int64` | 2015–2050 |
| `<WZ>` (29 or 58 columns) | `float64` | Driver value; not yet normalized |

**Loader behaviour:** employees are normalized by their 2030 value; consumption drivers are joined and `NaN` filled with `0.0`. The industry and CTS sheets are joined on `year` before use.

---

### 1.5 `decomposition_factors.xlsx`

**Path:** `data/raw/dimensionless/decomposition_factors.xlsx`
**Format:** XLSX, one table per sheet.
**Used by:** `load_decomposition_factors_power()`, `load_decomposition_factors_temperature_industry()`, `load_decomposition_factors_gas()` (auxiliary for gas self-generation factor).

#### Sheet `Endenergieverbrauch Strom` (power)

Shape 88 × 11; one row per WZ.

| Column | Raw dtype | Description |
|---|---|---|
| `WZ` | `int64` | Industry sector code 1–99 (88 rows) |
| `Beleuchtung` | `float64` | Share of lighting |
| `IKT` | `float64` | Share of information and communication technology |
| `Klimakälte` | `float64` | Share of space cooling |
| `Prozesskälte` | `float64` | Share of process cooling |
| `Mechanische Energie` | `float64` | Share of mechanical energy |
| `Prozesswärme` | `float64` | Share of process heat (later split into temperature bands) |
| `Raumwärme` | `float64` | Share of space heating |
| `Warmwasser` | `float64` | Share of hot water |
| `Strom Netzbezug` | `float64` | Share of grid electricity |
| `Strom Eigenerzeugung` | `float64` | Share of self-generated electricity |

**Notes:** WZ 35 is fully `NaN`; the loader sets `Strom Eigenerzeugung` to `0` and then fills remaining `NaN` with `1`. `Strom Netzbezug` and `Strom Eigenerzeugung` are dropped before the application split.

#### Sheet `Prozesswärme_Temperaturniveaus` (power industry)

Shape 29 × 5; WZ 5–33.

| Column | Raw dtype | Description |
|---|---|---|
| `WZ` | `int64` | Industry sector 5–33 |
| `Prozesswärme <100°C` | `float64` | Share of process heat below 100 °C |
| `Prozesswärme 100°C-200°C` | `float64` | Share 100–200 °C |
| `Prozesswärme 200°C-500°C` | `float64` | Share 200–500 °C |
| `Prozesswärme >500°C` | `float64` | Share above 500 °C |

**Notes:** these shares multiply the `Prozesswärme` column for industry, creating four application columns. For CTS, this sheet is not used.

#### Sheet `Endenergieverbrauch Gas` (auxiliary)

Shape 88 × 8. Columns: `WZ` (`int64`), `Anteil Erdgas am Verbrauch aller Gase`, `Energetischer Erdgasverbrauch`, `Nichtenergetische Nutzung`, `Mechanische Energie`, `Prozesswärme`, `Raumwärme`, `Warmwasser` (all `float64`). It is read during power runs to derive the gas self-generation factor, but the values do not allocate power.

---

### 1.6 `Efficiency_Enhancement_Rates_Applications.xlsx`

**Path:** `data/raw/temporal/Efficiency_Enhancement_Rates_Applications.xlsx`
**Format:** XLSX.
**Used by:** `load_efficiency_rate()` → `apply_efficiency_factor()`.

| Sheet | Raw shape | Used for | Columns |
|---|---|---|---|
| `eff_enhance_el_cts` | 2 × 10 | CTS power | `until year` (`int64`), `Beleuchtung`, `IKT`, `Klimakälte`, `Prozesskälte`, `Mechanische Energie`, `Prozesswärme`, `Raumwärme`, `Warmwasser`, `Nichtenergetische Nutzung` (`float64`; last column `int64` because all zeros) |
| `eff_enhance_industry` | 29 × 3 | Industry power | `WZ` (`int64`), `2035` (`float64`), `2045` (`float64`) |
| `eff_enhance_gas_cts` | 2 × 6 | Auxiliary (gas CTS) | `until year`, `Mechanische Energie`, `Prozesswärme`, `Raumwärme`, `Warmwasser`, `Nichtenergetische Nutzung` |

**Loaded schema**

- CTS power: index `until_year` (`int64`, values 2035 and 2050), columns are the nine application names (`float64`).
- Industry power: transposed to index `until_year`/year (2035, 2045) × 29 WZ columns (`float64`).

**Note:** the CTS sheet has a `2050` row, while the industry sheet has `2045`. The code applies the first row from 2019 up to and including 2035, and the second row for later years..

---

### 1.7 VDEW power load profiles

**Path pattern:** `data/raw/temporal/power_load_profiles/39_VDEW_Strom_Repräsentative_Profile_{profile}.xlsx`
**Profiles present:** `H0`, `L0`, `L1`, `L2`, `G0`, `G1`, `G2`, `G3`, `G4`, `G5`, `G6` (11 files).
**Format:** XLSX with a 3-row header and 96 quarter-hour data rows; raw shape 99 × 10.
**Used by:** `load_power_load_profile()` → `get_CTS_power_slp()`; `H0` also drives the household temporal profile.

Raw structure:

| Header level | Content |
|---|---|
| Row 0 | Profile name (`H0`/`G3`/…), then seasons: Winter, Sommer, Übergangszeit (each spanning 3 columns) |
| Row 1 | Day types: `Samstag`, `Sonntag`, `Werktag` per season |
| Rows 2–97 | Time (`00:15:00` … `24:00:00`) and the 9 load values |

Loader-equivalent schema (after renaming columns and slicing 96 rows):

| Column | dtype | Description |
|---|---|---|
| `Hour` | `object` / time | Quarter-hour timestamp |
| `SA_WIZ` | `float64` | Saturday, winter |
| `SU_WIZ` | `float64` | Sunday, winter |
| `WD_WIZ` | `float64` | Workday, winter |
| `SA_SOZ` | `float64` | Saturday, summer |
| `SU_SOZ` | `float64` | Sunday, summer |
| `WD_SOZ` | `float64` | Workday, summer |
| `SA_UEZ` | `float64` | Saturday, transition period |
| `SU_UEZ` | `float64` | Sunday, transition period |
| `WD_UEZ` | `float64` | Workday, transition period |

**Note:** the sheet is a *daily* profile; `get_CTS_power_slp()` maps it onto the full year using state holidays, weekday/weekend and season masks, then normalizes each column to sum to 1.

---

### 1.8 Regional AGS change files

**Path pattern:** `data/raw/regional/ags_lk_changes/changes_{year}to{year_next}.csv`
**Format:** comma-separated CSV.
**Used by:** `normalize_region_ids_rows()` / `normalize_region_ids_columns()` in `src/data_processing/normalization.py`.

| Column | dtype | Description |
|---|---|---|
| `old_ags_lk` | `int64` | Old district AGS id |
| `new_ags_lk` | `int64` | New district AGS id after the reform |

**Files and sizes**

| File | Rows |
|---|---|
| `changes_2006to2007.csv` | 28 |
| `changes_2007to2008.csv` | 29 |
| `changes_2008to2009.csv` | 2 |
| `changes_2010to2011.csv` | 16 |
| `changes_2015to2016.csv` | 2 |
| `changes_2020to2021.csv` | 1 |

The target vintage is 2023 (400 districts). Example: `16056 → 16063` (Eisenach → Wartburgkreis).

---

### 1.9 Auxiliary: German energy balance (`energiebilanz`)

**Path pattern:** `data/raw/dimensionless/energiebilanz/bilanz{yy}d.xlsx`, e.g. `bilanz18d.xlsx`
**Files:** 2007–2019 (`07`…`19`), 13 files.
**Sheet:** `nat`.
**Format:** XLSX with a multi-row, merged German header; raw shape 71 × 35 and many `object` columns.
**Used by:** `get_total_gas_industry_self_consuption()` (called from `calculate_self_generation()` in the power path).

Only two columns are used after renaming:

| Effective column | dtype | Description |
|---|---|---|
| `Zeile` | `float64`/`object` | Row id; row `12` is “Industriewärmekraftwerke (nur für Strom)” |
| `Erdgas in Mio kWh` | `float64` | Natural gas used for industrial self-generation, **Mio kWh** (= GWh); multiplied by 1000 → MWh |

**Relevance to power:** the extracted value feeds the gas self-generation factor; it does not change the power total directly. It is read whenever `get_consumption_data(year, "power")` is computed without a cache.

---

### 1.10 EV — historical registrations

**Path pattern:** `data/raw/electric_vehicles/registered_evs_by_regional_id/registered_evs_{year}.csv`
**Years present:** 2016–2024; the model uses 2017–2024 and clamps outside years.
**Format:** comma-separated CSV. `regional_id` has leading zeros; `number_of_registered_evs` uses `.` as a **thousands separator**.
**Used by:** `load_registered_electric_vehicles_by_regional_id()` → `historical_electric_vehicle_consumption()`.

| Column | Raw dtype | Parsed dtype | Description |
|---|---|---|---|
| `regional_id` | `object` | `int64` (index) | District id, e.g. `08111` |
| `number_of_registered_evs` | `object` | `int64` | Registered EVs; `17.944` → `17944` after removing `.` |

**Note:** the `2016` file has 401 data rows; the 2017–2024 files have 400 data rows.

---

### 1.11 EV — commercial vehicle share

**Path pattern:** `data/raw/electric_vehicles/share_of_commercial_vehicles_by_regional_id/share_of_commercial_vehicles_{year}.csv`
**Years present:** 2017–2024.
**Format:** semicolon-separated CSV.
**Used by:** `load_share_of_commercial_vehicles_by_regional_id()`.

| Column | dtype | Description |
|---|---|---|
| `regional_id` | `object` → `int64` | District id (leading zero lost on cast) |
| `share_of_commercial_vehicles` | `float64` | Share in `[0, 1]`; private share = `1 − this` |

---

### 1.12 EV — average mileage

**Path:** `data/raw/electric_vehicles/avg_km_by_car.csv`
**Format:** comma-separated CSV. Shape 5 × 2.
**Used by:** `load_avg_km_by_car()` → `calculate_avg_km_by_car()`; years outside 2018–2022 are clamped to the nearest available year.

| Column | dtype | Description |
|---|---|---|
| `year` | `int64` | 2018–2022 |
| `avg_km_per_ev` | `float64` raw → `int64` in loader | Average annual km per EV |

---

### 1.13 EV — KBA_2 scenarios

**Path:** `data/raw/electric_vehicles/predicted_evs_s2.csv`
**Format:** comma-separated CSV. Shape 5 × 4.
**Used by:** `load_future_ev_stock_s2()` → `s2_future_ev_stock()` → `future_2_electric_vehicle_consumption()`.

| Column | dtype | Description |
|---|---|---|
| `year` | `int64` | 2025, 2030, 2035, 2040, 2045 |
| `trend` | `int64` | EV stock, trend scenario |
| `ambit` | `int64` | EV stock, ambitious scenario |
| `regio` | `int64` | EV stock, regional scenario |

Values are absolute EV counts (not millions), interpolated linearly between the five anchor years.

---

### 1.14 EV — UGR mobility consumption

**Path:** `data/raw/electric_vehicles/ugr_85521-15_priv_households_energy_carrier_mobility.csv`
**Format:** semicolon-separated CSV. Shape 243 × 9.
**Source:** UGR 85521-15, “Energieverbrauch im Straßenverkehr, Energieträger in tiefer Gliederung”, 2014–2022.
**Used by:** `load_historical_vehicle_consumption_ugr_by_energy_carrier()` → `get_historical_vehicle_consumption_ugr_by_energy_carrier()`.

| Column | dtype | Description |
|---|---|---|
| `Statistik` | `object` | Statistic name (“Verkehr und Umwelt”) |
| `Gebiet` | `object` | Territory (“Deutschland insgesamt”) |
| `Tabelle` | `object` | Table title |
| `Rechenstand` | `float64` | Data status, e.g. `9.2024` |
| `Merkmal_1` | `object` | Economic group; the model filters `Private Haushalte` |
| `Merkmal_2` | `object` | Energy carrier: `Benzin`, `Bioethanol`, `Diesel`, `Biodiesel`, `Erdgas`, `Flüssiggas (Autogas)`, `Biogas (Biomethan)`, `Strom` |
| `Einheit` | `object` | Unit (`TJ`) |
| `Jahr` | `int64` | Year 2014–2022 |
| `Wert` | `float64` | Consumption; converted `TJ → MWh` by `× 1000 / 3.6` |

The model pivots this to one row per year and columns `petrol[mwh]`, `bioethanol[mwh]`, `diesel[mwh]`, `biodiesel[mwh]`, `natural_gas[mwh]`, `liquefied_petroleum_gas[mwh]`, `biogas[mwh]`, `power[mwh]`.

---

### 1.15 EV — charging profiles

**Paths**

- `data/raw/electric_vehicles/ev_charging_profiles_all/ev_charging_profile_{type}_{day_type}.csv`
- `data/raw/electric_vehicles/ev_charging_profiles_home/ev_charging_profile_total_{day_type}.csv`

**Files:** 14 “all” files (`total`, `ht1`–`ht6` × `workday`/`weekend`) and 2 “home” files (`total` × `workday`/`weekend`).
**Format:** semicolon-separated CSV, 10-minute resolution, 145 rows including header (144 steps/day).
**Used by:** `load_ev_charging_profile()` → `get_normalized_daily_ev_charging_profile_all/home()` → `get_normalized_yearly_ev_charging_profile()`.

| Column | dtype | Description |
|---|---|---|
| `time` | `object` | `HH:MM:SS`, 00:00–23:50 |
| `home_charging[kw/car]` | `float64` | Normalized home charging power per car |
| `work_charging[kw/car]` | `float64` / `int64` (home files: all zero) | Work charging power per car |
| `public_charging[kw/car]` | `float64` / `int64` (home files: all zero) | Public charging power per car |

**Note:** the current pipeline only requests `type="total"`. Files for `ht1`–`ht6` exist, but the loader would look for `..._h1_...` (without `t`) for those types, so only `total` is usable as-is. The loader drops the last (145th) row and normalizes the profile to sum to 1.

---

### 1.16 Supporting / non-critical files (not used for power allocation)

| File | Shape | Why it is not in the power path |
|---|---|---|
| `data/raw/regional/ags_lk_changes/landkreise_2023.csv` | 400 × 2 (`regional_id` `int64`, `name` `object`) | Reference list of 400 districts; used by `get_all_regional_ids()` for temperature/heat and plotting helpers, not by power spatial/temporal allocation |
| `data/raw/regional/nuts3_shapefile.csv` | 401 × 5 (`idx` int, `id_ags` int, `gen` str, `geom_as_text` str, `fl_km2` float) | Map plotting and heat/COP logic only |
| `data/raw/dimensionless/decompositionfactors_petrol_general_2023.csv` | — | Petrol only |
| `data/raw/dimensionless/decomposition_factors_process_heat.csv` | 29 × 6 | Petrol process-heat path only |
| `data/raw/temporal/gas_load_profiles/*.xls` | — | Gas temporal path only |
| `data/raw/heat/*` | — | Fuel-switch/heat path only |
| `data/raw/temporal/ERA_temperature/*.nc` | — | Heat/temperature path only |

Generated artifacts under `data/processed`, `data/output` and `src/utils/thesis_outputs` are **not** inputs; they are caches or thesis outputs.

---

## 2. OpenData (OpenFFE) tables used for power

**Base URL:** `https://api.opendata.ffe.de/`
**Endpoint pattern:** `demandregio/demandregio_spatial?id_spatial={id}&year={year}[&internal_id_1={id}]`
**Cache:** `data/api_cache/open_ffe/demandregio_demandregio_spatial_id_spatial_{id}_year_{year}.json`
**Client:** `src/data_access/openffe_client.py`; `parse_response()` expands the `internal_id` array into `internal_id[0]`, `internal_id[1]`, …

### 2.1 Common response schema

Every cached response has top-level keys `id_spatial`, `title`, `oep_metadata`, `ffe_metadata`, `data`. Each element of `data` has:

| JSON field | JSON type | Parsed column | dtype | Description |
|---|---|---|---|---|
| `id_spatial` | int | `id_spatial` | `int64` | Table id |
| `id_region_type` | int | `id_region_type` | `int64` | Region type; observed value `4` = district |
| `id_region` | int | `id_region` | `int64` | Raw AGS id, e.g. `1001000` |
| `year` | int | `year` | `int64` | Data year |
| `internal_id` | array[int] | `internal_id[0]`, `internal_id[1]`, … | `int64`/`float64` (may contain `None`) | Table-specific dimension codes |
| `value` | float | `value` | `float64` | Measurement; unit is table-specific |

The model calls `fix_region_id()` on `id_region` (8-digit string, last 3 digits removed) and `normalize_region_ids_rows()` to reach 400 districts.

### 2.2 Table 15 — JEVI manufacturing energy use by district

| Item | Value |
|---|---|
| `id_spatial` | `15` |
| Title | “Energieverwendung in der Industrie je LK” (JEVI) |
| Endpoint | `demandregio/demandregio_spatial?id_spatial=15&year={year}` |
| Years | 2003–2017; outside range the model clamps to 2003/2017 |
| Rows/year | 3,208–3,296 |
| Unit | **GJ** (code renames to `consumption[GJ]`, then `/ 3.6` → MWh) |
| Used by | `get_manufacturing_energy_consumption()` → `get_regional_energy_consumption()` |

| Column | dtype | Description |
|---|---|---|
| `id_spatial` | `int64` | Always 15 |
| `id_region_type` | `int64` | 4 = district |
| `id_region` | `int64` | District AGS |
| `year` | `int64` | 2003–2017 |
| `internal_id[0]` | `int64` | Energy type: `1` total, `2` power, `3` heat, `4` gas, `5` coal, `6` heating oil, `7` renewables, `8` other |
| `internal_id[1]` | `int64` | Quality flag: `0` actual, `1` estimated |
| `value` | `float64` | Consumption in GJ |

**Power relevance:** the model pivots `internal_id[0] == 2` into `power[MWh]` and uses that column as the regional (district) constraint in the iterative industry fit. **Caution:** comments in the code disagree about whether `2` or `4` is power; the actual pivot maps `2 → power[MWh]` and `4 → gas[MWh]`.

### 2.3 Table 18 — historical employees by district and WZ

| Item | Value |
|---|---|
| `id_spatial` | `18` |
| Title | Historical employees (“Sozialversicherungspflichtig Beschäftigte”) |
| Endpoint | `demandregio/demandregio_spatial?id_spatial=18&year={year}` |
| Years | 2000–2018; years < 2008 reuse 2008 |
| Rows/year | 72,180 |
| Unit | persons |
| Used by | `get_historical_employees()` → `get_historical_employees_by_industry_sector_and_regional_id()` |

| Column | dtype | Description |
|---|---|---|
| `id_spatial` | `int64` | Always 18 |
| `id_region_type` | `int64` | 4 = district |
| `id_region` | `int64` | District AGS |
| `year` | `int64` | 2000–2018 |
| `internal_id[0]` | `int64` | Observation month; the model keeps `9` (September) |
| `internal_id[1]` | `int64` | Industry sector (WZ); negative values are dropped |
| `internal_id[2]` | `int64` | Quality flag (`0`/`1`); not filtered by the model |
| `value` | `float64` | Number of employees |

**Power relevance:** provides the 88 × 400 employee matrix used to resolve UGR ranges and to distribute CTS and non-energy-intensive industry power.

### 2.4 Table 27 — future employees by district and WZ

| Item | Value |
|---|---|
| `id_spatial` | `27` |
| Title | “Synthese: Soz. Beschäftigte je LK nach WZ und Jahr, Szenario Basis” |
| Endpoint | `demandregio/demandregio_spatial?id_spatial=27&year={year}` |
| Years | 2012–2035; the model uses 2018–2035 and clamps ≥2030 to 2030 |
| Rows/year | 35,288 |
| Unit | persons |
| Used by | `get_future_employees()` → `get_future_employees_by_industry_sector_and_regional_id()` |

| Column | dtype | Description |
|---|---|---|
| `id_spatial` | `int64` | Always 27 |
| `id_region_type` | `int64` | 4 = district |
| `id_region` | `int64` | District AGS |
| `year` | `int64` | 2012–2035 |
| `internal_id[0]` | `int64` | Industry sector (WZ); only one element, no month/quality |
| `value` | `float64` | Number of employees |

**Power relevance:** future employee allocation key; after 2030 it is further scaled by `Activity_drivers.xlsx`.

### 2.5 Table 55 — household electricity by household size

| Item | Value |
|---|---|
| `id_spatial` | `55` |
| Title | “Stromverbrauch der Haushalte nach Haushaltsgröße, 1990…2060” |
| Endpoint | `demandregio/demandregio_spatial?id_spatial=55&year={year}` |
| Years | 1990–2060 |
| Rows/year | 2,005 (= 5 household categories × 401 districts) |
| Unit | **kWh/a** (loader divides by 1000 → MWh/a) |
| Used by | `get_power_consumption_by_HH_size()` → `households_power_consumption()` |

| Column | dtype | Description |
|---|---|---|
| `id_spatial` | `int64` | Always 55 |
| `id_region_type` | `int64` | 4 = district |
| `id_region` | `int64` | District AGS |
| `year` | `int64` | 1990–2060 |
| `internal_id[0]` | `int64` | Household category: `1` total, `2` 1-person, `3` 2-person, `4` 3-person, `5` 4+-person |
| `internal_id[1]` | `int64` | Scenario: `0` up to 2017; `1`/`2`/`3` from 2018 (model uses `2`, G2L2W2) |
| `value` | `float64` | Annual electricity consumption in kWh/a |

**Power relevance:** the only spatial source for private-household electricity; the model keeps categories 2–5, drops category 1, and sums across sizes.

### 2.6 Table 45 — disposable income per capita

| Item | Value |
|---|---|
| `id_spatial` | `45` |
| Title | “Verfügbares Einkommen” |
| Endpoint | `demandregio/demandregio_spatial?id_spatial=45&year={year}&internal_id_1=2` |
| Years | 1995–2021; household weighting clamps years > 2016 to 2016 |
| Rows/year | 401 |
| Unit | EUR per capita |
| Used by | `get_income_per_capita()` → `adjust_by_income()` (optional household weighting) |

| Column | dtype | Description |
|---|---|---|
| `id_spatial` | `int64` | Always 45 |
| `id_region_type` | `int64` | 4 = district |
| `id_region` | `int64` | District AGS |
| `year` | `int64` | 1995–2021 |
| `internal_id[0]` | `int64` | Indicator: query fixes `2` = income per capita |
| `value` | `float64` | Disposable income per capita in EUR |

**Power relevance:** optional (`weight_by_income=True`) scaling of the household spatial distribution; not used in the default path.

---

## 3. Parsing quirks worth knowing

| File / table | Quirk | Handling |
|---|---|---|
| `ugr_2000to2020.csv` | UTF-8 BOM in the first header; missing values are `"-"` | `pd.read_csv(..., delimiter=";")`; `value.replace("-", 0)` |
| UGR | Values are **TJ**, code comments sometimes say GWh | `value * 1000 / 3.6` → MWh |
| `Activity_drivers.xlsx` | First row holds `year` plus numeric WZ codes as column names | `skiprows=1`, then `set_index("year")` |
| `decomposition_factors.xlsx` | WZ 35 is all `NaN`; `Prozesswärme` needs temperature split | Fill `Strom Eigenerzeugung` with 0, rest with 1; multiply temperature shares |
| VDEW profiles | Three header rows; 96 data rows; values are not normalized | Rename columns, slice `[2:98]`, normalize to sum 1 |
| `registered_evs_*.csv` | `.` is a **thousands separator**, `regional_id` has leading zeros | `dtype=str`, remove `.`, cast to `int64` |
| `share_of_commercial_vehicles_*.csv` | Semicolon-separated | `sep=";"` |
| EV charging profiles | 145 rows; last row is one step too long; 10-minute steps | `.iloc[:-1]`, normalize to sum 1 |
| `energiebilanz` | Multi-row German header; 35 columns | Drop 3 rows, rename `Unnamed: 1`/`Naturgase`, read row 12 |
| Table 15 | Code comments disagree on `internal_id[0]` mapping | Trust the pivot: `2 = power`, `4 = gas` |
| Table 18 | `internal_id` length 3 (month, WZ, quality) | Filter `internal_id[0] == 9`; drop negative WZ |
| Table 27 | `internal_id` length 1 (WZ) | Pivot on `internal_id[0]` |
| Table 55 | `internal_id` length 2 (household size, scenario) | Filter scenario 2 after 2017; drop size 1 (total) |
| Table 45 | `internal_id` length 1 (indicator) | Query with `internal_id_1=2` |

---

## 4. Not inputs: generated caches

These are produced by the pipelines and read on subsequent runs; they are **not** static model inputs:

- `data/processed/ugr/ugr_preprocessed_{year}.csv`
- `data/processed/employees/employees_preprocessed_{year}.csv`
- `data/processed/temporal/shift_load_profiles_by_year/shift_load_profiles_{year}.csv`
- `data/processed/electric_vehicles/...` (EV spatial/temporal caches, including `s3_future_ev_consumption.csv`)
- `data/output/consumption/consumption_data/con_{year}_power.csv`
- `data/output/applications/disagg_applications_efficiency_factor/con_eff_{year}_{sector}_power.csv`
- `data/output/temporal/consumption_disaggregate_temporal/con_disagg_temp_{year}_{sector}_power.csv`

A complete cache/path reference is in the [C4 document, §5](c4-power-disaggregation.md#5-cache-and-configuration-reference).
