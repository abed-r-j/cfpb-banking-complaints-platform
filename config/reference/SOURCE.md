# Reference data: sources and provenance

## `state_population.csv` (contextual source)

Resident population of the 50 states, the District of Columbia and Puerto Rico, one row per area and
year, 2012 to 2025 (52 areas x 14 years = 728 rows). It is used for one thing only: complaints per
100,000 residents. It is a population denominator, **not** a bank-customer denominator.

| | |
|---|---|
| Publisher | US Census Bureau, Population Estimates Program (PEP) |
| Licence | Public domain (work of the US Government, 17 U.S.C. 105) |
| Retrieved | 2026-11-28 (UTC), by `python -m scripts.fetch_state_population`, default `python-requests` User-Agent |
| Join key | `state` = two-letter USPS code, equal to `state` in the curated complaints and `code` in `state_codes.csv`; plus `year` |
| Measure | `population` = resident population estimate on 1 July of `year` (`reference_date`) |

### Files downloaded

| Vintage | Years taken | URL | Last-Modified (server) | Bytes | SHA-256 |
|---|---|---|---|---|---|
| Vintage 2020 (2010 Census base) | 2012-2019 | <https://www2.census.gov/programs-surveys/popest/datasets/2010-2020/state/totals/nst-est2020-alldata.csv> | 2021-05-04 | 81,740 | `6e1289c0041f42b4238dd4e4fe7975b25816a7a40de9a5b70581821e6659c75c` |
| Vintage 2025 (2020 Census base) | 2020-2025 | <https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/state/totals/NST-EST2025-ALLDATA.csv> | 2026-01-27 | 53,555 | `92188e29cb0a67dcf95afa7d6c47359409782f086478b70ea4128eb70e223ca9` |
| Vintage 2021 (validation only) | none | <https://www2.census.gov/programs-surveys/popest/datasets/2020-2021/state/totals/NST-EST2021-alldata.csv> | 2021-12-21 | 12,349 | `282028bec9f7d340fe83af72c9d9ffe6dfeb5383a5ee3c9788233a4000dbee13` |

Rows with `SUMLEV = 040` are kept (states, DC, Puerto Rico); the column `POPESTIMATE<year>` becomes
`population`. The `vintage` column of every output row says which file the value came from. The
machine-readable record of this retrieval is `state_population_provenance.json`.

### Columns

`state`, `state_name`, `state_fips`, `year`, `population`, `reference_date`, `vintage`.

### Quality checks (run by the script; it refuses to write the file if one fails)

| Check | Result on 2026-11-28 |
|---|---|
| 52 areas for every year | pass |
| No duplicate (`state`, `year`) | pass |
| Every population is positive | pass |
| 2020 Census control: the 1 April 2020 estimates base of Vintage 2021, summed over the 50 states and DC, equals the published 2020 Census count of 331,449,281 | pass (331,449,281) |

Control totals of the output (50 states + DC; Puerto Rico separately):

| Year | 50 states + DC | Puerto Rico | Vintage |
|---|---|---|---|
| 2012 | 313,877,662 | 3,634,488 | 2020 |
| 2013 | 316,059,947 | 3,593,077 | 2020 |
| 2014 | 318,386,329 | 3,534,874 | 2020 |
| 2015 | 320,738,994 | 3,473,232 | 2020 |
| 2016 | 323,071,755 | 3,406,672 | 2020 |
| 2017 | 325,122,128 | 3,325,284 | 2020 |
| 2018 | 326,838,199 | 3,193,344 | 2020 |
| 2019 | 328,329,953 | 3,193,553 | 2020 |
| 2020 | 331,578,104 | 3,281,591 | 2025 |
| 2021 | 332,100,166 | 3,262,731 | 2025 |
| 2022 | 333,996,304 | 3,220,148 | 2025 |
| 2023 | 336,755,052 | 3,203,794 | 2025 |
| 2024 | 340,003,797 | 3,202,521 | 2025 |
| 2025 | 341,784,857 | 3,184,835 | 2025 |

### Limitations to state wherever the rate is shown

- **Series break between 2019 and 2020.** The years up to 2019 are postcensal estimates built on the
  2010 Census; 2020 onwards are built on the 2020 Census. The national step from 2019 to 2020
  (+3.2 million) is mostly this change of base, not real growth. Revised intercensal state totals
  for 2010-2019 were not used.
- **No 2026 value.** Vintage 2026 had not been published on the retrieval date. A rate for 2026
  complaints has to reuse the 2025 population and say so; 2026 is also a partial year of complaints.
- **Coverage.** Only the 50 states, DC and Puerto Rico have annual estimates. The other territories
  (VI, GU, MP, AS), the freely associated states (FM, MH, PW) and the military codes (AE, AP, AA)
  have no row, so they get no per-capita rate.
- **The Census Data API was not used**: on the retrieval date `api.census.gov` answered requests
  without an API key with a "Missing Key" page, so the public flat files above were used instead.

## `state_codes.csv`

Hand-compiled list of the two-letter codes that can appear in the CFPB `State` field
(`code`, `name`, `category`): the 50 states (`state`), the District of Columbia (`dc`), the five
inhabited territories PR, VI, GU, MP, AS (`territory`), the three freely associated states FM, MH, PW
(`other`) and the three military "states" AE, AP, AA (`military`): 62 codes. These are the USPS
abbreviations. Any other source value, including the literal `UNITED STATES MINOR OUTLYING ISLANDS`
that occurs in the data, is not a code: the curated `state` is null and `state_category` is `invalid`.
The names of the 52 areas with population data match the `NAME` column of the Census files exactly
(the population script joins on them).
