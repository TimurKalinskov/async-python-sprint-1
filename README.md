# Ranking cities by daytime weather

Which city has the warmest days, and how much of that time is dry? This command-line project compares 15 cities using saved Yandex Weather forecasts. It prints the three highest-ranked destinations and writes a CSV with the daily values behind each rank.

The project explores how to split one workload between threads and processes. The network stage waits for several downloads at once. The calculation stage runs Python code in four worker processes. A single process then ranks the cities and writes the report.

## Try it locally

Use Python 3.10 or later from the repository root. The program uses the standard library. The `X | None` annotations in [tasks.py](tasks.py) require a newer interpreter than the 3.9 minimum checked in [utils.py](utils.py).

```sh
python -X utf8 forecasting.py
```

The input URLs in [utils.py](utils.py) point to course snapshots on Yandex Object Storage. They need internet access but no API key. Treat the results as a reproducible exercise in data processing. They do not describe today's weather.

The program prints the winning cities in Russian and overwrites `result.csv` in the working directory. A run against the configured snapshots produced the following results.

| Rank | City | Mean daytime temperature | Mean dry hours per day |
| ---: | --- | ---: | ---: |
| 1 | Абу-Даби (Abu Dhabi) | 34 °C | 9 |
| 2 | Каир (Cairo) | 33 °C | 11 |
| 3 | Пекин (Beijing) | 32 °C | 10 |

Abu Dhabi ranks above Cairo despite having fewer dry hours. Temperature is the primary sort key. Dry hours break a temperature tie. If both values match, the stable sort keeps input order and assigns separate ranks. The console shows at most three cities, even when more cities tie.

## Follow one forecast through the pipeline

1. [forecasting.py](forecasting.py) passes `CITIES` to `DataAggregationTask` and measures elapsed time. The mapping keys are city codes. `get_url_by_city_name` looks up each URL in the global mapping.
2. `DataFetchingTask` uses `ThreadPoolExecutor.map` to call [YandexWeatherAPI](external/client.py). The client reads UTF-8 JSON with `urllib.request`. Each result pairs a city code with its response.
3. `DataCalculationTask` uses `multiprocessing.Pool(processes=4)`. For each day it reads `forecasts[].hours[]` and selects hours **09 through 19 inclusive**, up to eleven observations. It averages `temp` over the available observations and counts the conditions `clear`, `partly-cloudy`, `cloudy` and `overcast` as dry.
4. Daily temperatures are rounded to whole degrees. The period summary averages those rounded daily values and daily dry-hour counts, then rounds again. Each included day carries the same weight. A day without any in-range observations is skipped.
5. `DataAggregationTask` replaces city codes with display names. `DataAnalyzingTask` sorts the summaries and writes two rows per city. The first carries temperatures and rank. The second carries dry-hour counts. `Среднее` means average and `Рейтинг` means rank. The file preserves city input order, so sort by the rank column to find the winners.

## Reproduce the calculation offline

The bundled [sample response](examples/response.json) is enough to check the arithmetic without downloading the other cities. Run this in a Python shell started from the repository root.

```python
import json
from pathlib import Path
from tasks import DataCalculationTask

sample = json.loads(Path("examples/response.json").read_text(encoding="utf-8"))
result = DataCalculationTask([]).get_forecast_data(("EXAMPLE", sample))
print(result["data"])
```

Expected values are `(temperature, dry hours)`.

| 18-05 | 19-05 | 20-05 | Среднее |
| --- | --- | --- | --- |
| (13, 11) | (11, 5) | (11, 11) | (12, 9) |

For a more precise single-city report, run the separate [reference analyzer](external/analyzer.py).

```sh
python -X utf8 external/analyzer.py -i examples/response.json -o output.json
```

It reports 13.091 °C on the first day. The main pipeline stores 13 °C. See the [example output](examples/output.json) and [condition vocabulary](examples/conditions.txt). The multi-city program computes its own values without launching this script.

## Current limits and next checks

- The CSV header takes dates from the city with the most fields. Cities can cover different periods. A blank cell means missing data, and a date unique to a different city may never become a column.
- [api_test.py](api_test.py) checks interpreter compatibility and fetches Moscow. It is a live connectivity probe. There is no automated regression suite for the ranking.
- A failed download can stop the run. The client raises a general exception while the fetch task catches `YandexAPIException`. Requests have no explicit timeout or retry policy.
- Useful next tests would cover partial days, exact ties, failed downloads and disjoint date ranges. Building the header from the union of dates would make missing days easier to spot.

[Original Sprint 1 assignment in Russian](https://github.com/TimurKalinskov/async-python-sprint-1/blob/6984948ac3208b00a11b89d2ef080788417f9ce2/README.md)
