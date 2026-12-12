# Working with Quant Terminal

Follow the [installation and demo](../README.md#run-the-demo) first. Run the commands below from the **repository root**, the directory containing `pyproject.toml`. The folder named `quant-terminal` inside it contains the app.

## Inspect a saved run

An *episode* holds timestamped observations, such as bids, asks, fees and settlement notices. A *run* applies a set of orders to one episode. Running the same orders twice creates two run IDs.

```sh
python quant-terminal/terminal.py lab runs
python quant-terminal/terminal.py lab verify --id synthetic-closed-ledger-v1
python quant-terminal/terminal.py lab storage
```

Copy a `lab-…` ID from the first command and replace `RUN_ID` below.

```sh
python quant-terminal/terminal.py lab runs --id RUN_ID
python quant-terminal/terminal.py lab reproduce --id RUN_ID
```

Reproduction reads the saved inputs, repeats the calculation and compares result hashes. A matching hash tells you the calculation is repeatable. The quality of the original observation is a separate question.

In [Prediction Lab](http://127.0.0.1:8787/lab.html), select the same run to see its ledger. **Simulated actions and rejections** shows the quantities filled at each level and explains rejected orders. **Cash and token ledger** shows when a payout became spendable. In the demo the outcome is known at 20 seconds and the cash arrives at 30 seconds.

### Change one assumption

Make a copy of [late-order.json](examples/late-order.json) in the repository root and call it `fast-order.json`. Change `arrival_ns` to `2000000000`. Leave the decision time at `1000000000` and the maximum quote age at two seconds. Times in this example are nanoseconds from the start of the episode.

```sh
python quant-terminal/terminal.py lab replay \
  --episode synthetic-closed-ledger-v1 --spec fast-order.json
```

The order now arrives one second after the observation. It spends $2.76 including fees, holds six shares through settlement and ends with **$13.24**. The original demo sold two shares before settlement, which explains the different balance. Both examples use the same invented outcome. Keep the original files in `output` unchanged so their checksums still match.

## Working with recorded data

For an announcement study, the scheduled release time, the publisher’s timestamp and the time the collector first saw a release can all differ. Record which one starts the clock. A scheduled time alone cannot establish when someone could first read the headline.

| Question | Code to start with | Main limitation |
| --- | --- | --- |
| Could an order have crossed the book after 5, 10, 30 or 60 seconds? | [Book reconstruction](terminal/prediction_lab/event_books.py) and [execution](terminal/prediction_lab/event_execution.py) | Missing snapshots and stale depth can invalidate an apparently attractive price. |
| Would a resting order have filled? | [Fill simulation](terminal/prediction_lab/fill_simulator.py) | Public trades do not reveal the exact queue position of a hypothetical order. |
| Could liquidity rewards cover a hedge? | [Reward simulation](terminal/prediction_lab/reward_simulator.py) | The result depends on reward eligibility, competing quotes and executable hedge size. |
| Do several contracts really guarantee a payout? | [Contract rules](terminal/prediction_lab/relationships.py) and [basket replay](terminal/prediction_lab/relationship_replay.py) | A missing leg or a different void rule changes the payout. |

### Historical order books

This optional command requests six hourly files for the [three-announcement study](research/pendulum-delay-20261127/events/events.json) from the [Pendulum archive](https://archive.pendulumflow.com/). It requires network access. The [fetch specification](research/pendulum-delay-20261127/fetch-spec.json) caps the download at 256 MB. File availability depends on the archive.

```sh
python quant-terminal/terminal.py lab pendulum fetch \
  --id macro-sample \
  --spec quant-terminal/research/pendulum-delay-20261127/fetch-spec.json
```

The importer verifies the market roster and saves a new bundle under `quant-terminal/output/prediction-pendulum/bundles/`. Give each download a new ID. The files describe exchange activity. They cannot supply a missing release receipt or prove how quickly a news feed delivered a headline.

The [original basket study](research/relationship-lab-20261129/spec.json) also depends on a specific reconstructed dataset, verified source files and rule snapshots. Its [audit summary](research/relationship-lab-20261129/review/ACTUAL_RUN_AUDIT.json) is included for inspection. Recreating the full historical study requires the matching original files. The command above only downloads the market data.

## Dashboard modes

- `python quant-terminal/terminal.py serve --offline` starts a read-only web interface on this machine. The watchlist may be empty on a clean install. Open the prediction lab to view the demo.
- `python quant-terminal/terminal.py serve` enables public data refreshes, local job processing and paper portfolios. Open [Markets](http://127.0.0.1:8787/). Only run strategy code you trust.
- Use `--port 8799` if port 8787 is busy and change the address in your browser. Stop the foreground server with **Ctrl+C**.

The dashboard stores its database in `quant-terminal/state/` and research outputs in `quant-terminal/output/`. These directories are ignored by Git. Back up any recordings and runs you need before removing a checkout.

## Daily ETF research

The ETF workflow is independent of the prediction lab. `fetch` uses yfinance to download daily development data into `data/raw/` and checks the hashes of existing files before reusing them. The [default configuration](../configs/baseline.json) evaluates 2015–2023 and reserves 2024–2025.

```sh
etf-pairs fetch
etf-pairs audit
etf-pairs run --run-id first-baseline
etf-pairs report --run-id first-baseline
```

Open `reports/first-baseline/report.html`. The underlying files are in `experiments/runs/first-baseline/`. Choose a new run ID to keep the first result intact.

For the six primary model variants, run the comparison after the data audit.

```sh
etf-pairs compare --primary-only --run-id first-comparison
etf-pairs comparison-report --run-id first-comparison
```

See the [data audit](../docs/data-source.md) and [adaptive model protocol](../docs/adaptive-protocol.md) for the assumptions. The optional [LEAN and Qlib integration](docs/ENGINE.md) runs separate single-ETF experiments. Neither engine is required for the examples above.
