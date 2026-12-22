.PHONY: install run run-offline test serve docs clean

install:
	pip install -r requirements.txt

run:            ## live data from the Open-Meteo APIs (last 7 days available)
	python flows/elt_flow.py --days 7

run-offline:    ## generated sample data, no internet needed
	python flows/elt_flow.py --days 14 --offline

test:
	pytest -q

serve:          ## Prefect deployment, runs daily at 02:00 UTC
	python flows/elt_flow.py --serve

docs:           ## dbt docs with lineage graph
	cd dbt_project && DBT_PROFILES_DIR=. WAREHOUSE_PATH=../data/warehouse.duckdb dbt docs generate && \
	DBT_PROFILES_DIR=. dbt docs serve

clean:
	rm -rf data reports dbt_project/target dbt_project/logs
