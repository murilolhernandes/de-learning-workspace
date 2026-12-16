# Progress

Tick a box only when its tests pass. At the end of each week, answer the 3 self-test questions in that week's README.

## Databricks sprint (do this first, then apply around Dec 14)
- [x] Day 1: Spark tutorial in Databricks (`databricks/day01_spark_tutorial.py`, all checks PASS)
- [x] Day 2: Schemas, joins, windows, Python and SQL (`databricks/day02_joins_windows.py`, all checks PASS)
- [x] Day 3: Delta in Unity Catalog: MERGE, time travel, schema evolution (`databricks/day03_delta_uc.py`, all checks PASS)
- [x] Day 4: Bronze/silver/gold with Auto Loader (`databricks/day04_medallion_autoloader.py`, all checks PASS)
- [ ] Day 5: Data quality with pipeline expectations, governance
- [ ] Day 6: Lakeflow Jobs and one dashboard
- [ ] Day 7: Mock interview, application sent
- [ ] Self-test quiz passed

## Week 1: Interview sprint
- [x] ex01 PySpark core (`tests/test_w01_pyspark_core.py`)
- [x] ex02 Delta basics (`tests/test_w01_delta_basics.py`)
- [x] ex03 SQL windows (`tests/test_w01_sql_windows.py`)
- [ ] 20-minute mock interview done
- [ ] Learning-plan page written in `interview/behavioral_notes.md`
- [ ] Self-test quiz passed

## Week 2: PySpark and Delta depth I
- [x] Joins (broadcast, anti)
- [x] Windows, nulls and dates
- [x] Delta MERGE upsert
- [ ] Self-test quiz passed

## Week 3: PySpark and Delta depth II
- [x] Schema enforcement and evolution
- [x] Partitioning, shuffles, caching
- [x] Replace a UDF with built-ins
- [x] Unit tests for DataFrame functions
- [ ] Self-test quiz passed

## Week 4: Modeling and quality
- [x] Star schema written up
- [x] Medallion layer rules written
- [x] Quality checks in `quality.py`
- [x] Lineage notes
- [ ] Self-test quiz passed

## Week 5: Terraform and CI
- [x] Terraform concepts and CI commands (`tests/test_w05_terraform.py`)
- [ ] GitHub Actions workflow green
- [ ] Makefile targets explained
- [ ] Self-test quiz passed

## Week 6: Orchestration
- [x] Workflow runner (`tests/test_w06_orchestration.py`): order, retries, skip downstream
- [ ] API ingestion (`tests/test_w06_api_ingest.py`): retries, pagination, raw bronze rows, incremental watermark
- [ ] Concepts explained (jobs, tasks, retries, schedules)
- [ ] Self-test quiz passed

## Weeks 7-8: Capstone (outline only, you design the tests)
- [ ] Raw to bronze to silver to gold
- [ ] Daily sales + weather feature table
- [ ] Tests and CI passing
- [ ] One simple chart
- [ ] README with tradeoffs

## Weeks 9-10: Polish
- [ ] Technical mock interview
- [ ] Behavioral mock interview
- [ ] Resume bullets with posting keywords
- [ ] (Optional) Databricks Data Engineer Associate prep
