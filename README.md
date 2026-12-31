# Quant Terminal

Replay a Polymarket order against the quotes available when it arrives. Change the delay, order size or price limit to see which shares fill, what they cost and why an order might be rejected.

The app runs locally in Python. All trades are simulated. The demo uses invented prices and needs no account or API key. There is also a separate [ETF pairs backtester](#etf-pairs).

## Run the demo

Python 3.11 or newer on macOS or Linux.

```sh
git clone https://github.com/gms07-cell/quant-terminal.git
cd quant-terminal
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[terminal,archive,test]'
python quant-terminal/terminal.py lab demo
python quant-terminal/terminal.py serve --offline
```

Open [Prediction Lab](http://127.0.0.1:8787/lab.html), select the run under **Offline replay runs** and expand **Ending cash, tokens and locked receivables**. The ending balance should be **$11.82** with no open positions.

The demo charges one cent per share traded. Only three shares are available at 40¢, so half the buy order fills at 50¢.

| Trade | Cash change | Balance |
| --- | ---: | ---: |
| Opening balance | | $10.00 |
| Buy 3 YES at 40¢ and 3 at 50¢ | −$2.76 | $7.24 |
| Sell 2 at 30¢ | +$0.58 | $7.82 |
| Redeem the remaining 4 at $1 | +$4.00 | $11.82 |

Press **Ctrl+C** to stop the server. Offline mode reads local results without polling market data.

## Delay the order by five seconds

The [late order](quant-terminal/examples/late-order.json) arrives five seconds after the last book update. Its maximum quote age is two seconds.

```sh
python quant-terminal/terminal.py lab replay \
  --episode synthetic-closed-ledger-v1 \
  --spec quant-terminal/examples/late-order.json
```

The simulator rejects the order with `future_or_stale_book`. The balance stays at $10.00.

## Historical replay

I tested 217 combinations of contracts across 21 markets around US interest rate, employment and inflation announcements. The runs varied the order and spacing of trades at delays of 5, 10, 30 and 60 seconds.

Of the [3,472 cases](quant-terminal/research/relationship-lab-20261129/review/ACTUAL_RUN_AUDIT.json), 3,456 lacked a valid order book for at least one leg. The remaining 16 failed the minimum order size check. No basket reached simulated execution, so the study couldn't establish whether the strategy was profitable.

The [research guide](quant-terminal/README.md) explains how to replay a saved run. The repository includes study definitions, sample inputs and the audit summary. The original recordings and full archives are excluded.

## ETF pairs

The [ETF backtester](src/etf_pairs) compares fixed and adaptive hedge ratios using daily prices and distributions. The [research design](docs/research-design.md) describes the regime filters. The [command guide](quant-terminal/README.md#daily-etf-research) covers the individual runs.

## Tests

```sh
python -m pytest -q -rs
node --test quant-terminal/tests/*.mjs
```

Only the browser tests require Node.js. Some Python tests start a temporary local server. Tests that need unavailable market history, recordings or optional native engines report a skip.
