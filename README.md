# Quant Terminal

If you saw a headline five seconds late, could you still have traded at the price on the chart?

Quant Terminal is a local Python app for testing that question on Polymarket. It replays the order book, checks what was available when an order arrived, and records exactly how many shares could have filled at each price. You can inspect the result in a browser or rerun it from the command line.

The project also includes a separate [ETF pairs backtester](#etf-pairs). All orders are simulated. The examples run without an account, API key or paid data feed.

## Run the demo

Use Python 3.11 or newer on macOS or Linux. Run these commands in a terminal.

```sh
git clone https://github.com/gms07-cell/quant-terminal.git
cd quant-terminal
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[terminal,archive,test]'
python quant-terminal/terminal.py lab demo
python quant-terminal/terminal.py serve --offline
```

Open [Prediction Lab](http://127.0.0.1:8787/lab.html). Under **Offline replay runs**, click the run ID and expand **Ending cash, tokens and locked receivables**. You should see **$11.82** in cash and no open positions.

Here’s how to check it by hand. The example uses invented prices and a fee of one cent per share traded.

| Action | Cash change | Balance |
| --- | ---: | ---: |
| Start | | $10.00 |
| Buy six YES shares. Only three are available at 40¢, so the other three cost 50¢ each. | −$2.76 | $7.24 |
| Sell two shares at 30¢. | +$0.58 | $7.82 |
| Redeem the four remaining shares when the payout becomes available. | +$4.00 | $11.82 |

Press **Ctrl+C** to stop the server. Offline mode reads local results without polling market data or starting background jobs.

## Try a late order

Use the same book, but let a single buy order arrive five seconds after the last update. The [order specification](quant-terminal/examples/late-order.json) allows quotes up to two seconds old.

```sh
python quant-terminal/terminal.py lab replay \
  --episode synthetic-closed-ledger-v1 \
  --spec quant-terminal/examples/late-order.json
```

Look for `future_or_stale_book` in the output. The order is rejected and the balance stays at **$10.00**. A chart can still show 40¢ long after the last reliable observation.

## What happened on real data?

One [historical study](quant-terminal/research/relationship-lab-20261129/review/ACTUAL_RUN_AUDIT.json) looked at 21 markets around three US announcements covering interest rates, jobs and inflation. It tested 217 combinations of contracts at delays of 5, 10, 30 and 60 seconds, varying the order and spacing of the trades.

Of 3,472 timing cases, 3,456 lacked a valid book for at least one leg. The remaining 16 failed the study’s assumed minimum order size. **Zero baskets reached simulated execution.** That leaves profitability unanswered. It also shows why the backtester records rejected trades alongside fills.

The repository includes the study definitions, a small set of test inputs and the audit summary. The original recordings and full market archives are excluded. [The research guide](quant-terminal/README.md) explains the data requirements and how to reproduce a saved run.

## ETF pairs

The [ETF package](src/etf_pairs) compares a fixed pairs strategy with adaptive hedge ratios and regime filters. It uses daily prices and distributions. Start with the [research design](docs/research-design.md) or follow the [ETF commands](quant-terminal/README.md#daily-etf-research).

## Tests

```sh
python -m pytest -q -rs
node --test quant-terminal/tests/*.mjs
```

Node.js is only needed for the browser code tests. Python reports skips for integrations that require local market history, retained recordings or optional native engines. Some tests start a temporary server on `127.0.0.1`.
