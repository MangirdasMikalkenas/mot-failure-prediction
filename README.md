# MOT failure prediction
 
Predicting whether a car will fail its next MOT, using the full UK test history (DVSA anonymised MOT data, 2016–2024).
 
> **Status:** in progress. Data ingestion is done; cleaning and modelling are next.
 
## Data
 
- ~14 GB raw: 18 archives, three file-naming schemes, Deflate64 zips, two CSV quoting styles
- After ingestion: **~383M test results** and **~739M defect records**, stored as Parquet partitioned by year
 
## Pipeline so far
 
`src/mot/ingest/` turns the raw archives into Parquet with DuckDB:
 
- Streams each file in chunks under a 5 GB memory limit
- Compares rows written with each file's line count and stops on unexplained loss
- Saves unreadable lines to `*_rejects.csv` for review (only a handful, all in 2016)
- Checks the schema to catch a wrongly guessed delimiter
- Writes `.tmp` files and renames them only after the checks pass
- Marks finished years with `_DONE`, so a re-run resumes where it stopped
 
## Quick start
 
Requires [uv](https://docs.astral.sh/uv/) and Python 3.12.
 
```bash
uv sync
uv run pre-commit install
 
# put the raw DVSA files in data/raw/, then:
uv run python -m mot.ingest.check_data_install   # check all files are present
uv run python -m mot.ingest.convert_to_parquet   # -> data/parquet/<table>/year=YYYY/
```
 
Years, sampling rate, seed and splits live in [`configs/tunable.toml`](configs/tunable.toml).
 
## Evaluation setup
 
Time-based split, so the model only predicts future tests from past ones:
 
| Train | Validate | Test |
|---|---|---|
| 2019–2022 | 2023 | 2024 |
 
## Roadmap
 
- [x] Ingestion: raw archives → validated Parquet
- [ ] Cleaning: column types, cars and light vans only, standardised make/model, implausible mileage flags; explain why 2024 has 67M results vs 38–42M in other years
- [ ] Vehicle histories: link each car's tests into past outcomes, defects and mileage
- [ ] First analysis: fail rate by age and mileage, make/model ranking with beta-binomial shrinkage, do last year's advisories predict this year's failures?
- [ ] Models: age-based baselines → logistic regression → LightGBM, scored on 2024 with log loss, calibration and paired bootstrap tests
- [ ] Per-component models (brakes, tyres, suspension, lamps)
- [ ] pytest suite in CI: leakage test, data contracts, planted bugs
 
## Stack
 
Python 3.12 · DuckDB · Polars · scikit-learn · LightGBM · statsmodels · Parquet · uv · Ruff · pre-commit
 
