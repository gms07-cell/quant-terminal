// Local deterministic adapter for split-normalised daily ETF observations.
// The engine, orders, positions, fee deduction and portfolio valuation are LEAN.
using System.Globalization;
using Newtonsoft.Json;
using QuantConnect;
using QuantConnect.Algorithm;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Orders;
using QuantConnect.Orders.Fees;
using QuantConnect.Orders.Fills;
using QuantConnect.Securities;

namespace QuantTerminal;

public class TerminalAlgorithm : QCAlgorithm
{
    private Symbol _symbol;
    private TerminalBar _pending;
    private DateTime _start, _end;
    private decimal _cost, _peak, _totalCost;
    private string _output, _signalDate, _reason;
    private readonly List<object> _fills = new();
    private int _rows, _fillCount;

    public override void Initialize()
    {
        _start = DateTime.Parse(Config.Get("terminal-start"), CultureInfo.InvariantCulture);
        _end = DateTime.Parse(Config.Get("terminal-end"), CultureInfo.InvariantCulture);
        SetStartDate(DateTime.Parse(Config.Get("terminal-input-start"), CultureInfo.InvariantCulture));
        SetEndDate(_end);
        SetTimeZone(TimeZones.NewYork);
        _peak = decimal.Parse(Config.Get("terminal-capital"), CultureInfo.InvariantCulture);
        SetCash(_peak);
        _cost = decimal.Parse(Config.Get("terminal-cost-bps"), CultureInfo.InvariantCulture) / 10000m;
        _output = Config.Get("terminal-output");
        var security = AddData<TerminalBar>(Config.Get("terminal-symbol"), Resolution.Daily,
            TimeZones.NewYork, fillForward: false, leverage: 1m);
        _symbol = security.Symbol;
        security.SetFeeModel(new TerminalFee(_cost));
        security.SetFillModel(new ImmediateFillModel());
        security.SetBuyingPowerModel(new SecurityMarginModel(1m));
        SetBenchmark(_ => 1m); // matched benchmark is a separate, identically costed LEAN run
        Settings.FreePortfolioValuePercentage = 0m;
    }

    public override void OnData(Slice slice)
    {
        if (!slice.ContainsKey(_symbol) || slice[_symbol] is not TerminalBar bar) return;
        if (_pending != null && bar.Time.Date <= _pending.Time.Date)
            throw new InvalidOperationException("Non-chronological daily data");
        if (bar.Time.Date < _start) { _pending = bar; return; }
        _fills.Clear();
        var dividendCash = Portfolio[_symbol].Quantity * bar.Distribution;
        // Parent data use split-normalised shares; distributions are in the same units.
        // Credit the ex-date entitlement once before any same-close fills.
        Portfolio.CashBook["USD"].AddAmount(dividendCash);
        var before = Portfolio.TotalPortfolioValue;
        var target = _pending?.Signal ?? 0m;
        _signalDate = _pending?.Time.ToString("yyyy-MM-dd");
        _reason = _pending == null ? "No prior available decision; remain in cash" : _pending.Explanation;
        if (_pending != null && (_pending.AvailableUtc > UtcTime || _pending.InputUtc > _pending.AvailableUtc ||
            _pending.TrainingUtc > _pending.AvailableUtc))
            throw new InvalidOperationException("Prediction was unavailable at the execution time");
        if (target < 0m || target > 1m) throw new InvalidOperationException("Long/cash weights must be within [0,1]");
        if (bar.Time.Date == _end) { target = 0; _reason = "Precommitted final-session liquidation"; }
        var held = Portfolio[_symbol].Quantity;
        // The target is a fraction of pre-trade equity. Reserve fees only for
        // additional shares: an existing full-long holding incurs no buy fee.
        // Reserving a fee for the whole target would spuriously sell holdings
        // after a cash-exhausting purchase, even with unchanged prices/signals.
        var desired = Math.Floor(before * target / bar.Value);
        if (desired > held)
        {
            var affordable = held + Math.Floor(Math.Max(0m, Portfolio.Cash) / (bar.Value * (1m + _cost)));
            desired = Math.Min(desired, affordable);
        }
        var quantity = desired - held;
        object[] orders = Array.Empty<object>();
        if (quantity != 0m)
        {
            var ticket = MarketOrder(_symbol, quantity, asynchronous: false, tag: _reason);
            orders = new object[] { new { id=ticket.OrderId, symbol=_symbol.Value, quantity,
                signal_date=_signalDate, submitted_at=UtcTime.ToString("O"), status=ticket.Status.ToString(), reason=_reason } };
            if (ticket.Status != OrderStatus.Filled)
                throw new InvalidOperationException($"Expected a deterministic close fill; order {ticket.OrderId} is {ticket.Status}");
        }
        var equity = Portfolio.TotalPortfolioValue;
        if (Portfolio.Cash < -0.00001m || Portfolio[_symbol].Quantity < 0m)
            throw new InvalidOperationException("Long/cash account borrowed or shorted");
        _peak = Math.Max(_peak, equity);
        var pos = new Dictionary<string, object> { [_symbol.Value] = new {
            quantity=Portfolio[_symbol].Quantity, price=bar.Value,
            market_value=Portfolio[_symbol].HoldingsValue,
            weight=equity == 0 ? 0 : Portfolio[_symbol].HoldingsValue/equity } };
        var row = new { date=bar.Time.ToString("yyyy-MM-dd"), observed_at=UtcTime.ToString("O"),
            equity, cash=Portfolio.Cash, drawdown=equity/_peak-1m, positions=pos,
            price=bar.Value, volume=bar.Volume, target, dividend=dividendCash, total_cost=_totalCost,
            signals=new[] {new { symbol=_symbol.Value, weight=bar.Signal, prediction=bar.Prediction,
                input_asof=bar.InputUtc.ToString("O"), available_at=bar.AvailableUtc.ToString("O"),
                trained_through=bar.TrainingUtc.ToString("O"), model_hash=bar.ModelHash }},
            execution_signal_date=_signalDate, orders, fills=_fills.ToArray(), explanation=_reason,
            next_decision=bar.Explanation };
        File.AppendAllText(Path.Combine(_output, "timeline.jsonl"), JsonConvert.SerializeObject(row)+"\n");
        _pending=bar;
        _rows++;
    }

    public override void OnOrderEvent(OrderEvent evt)
    {
        if (evt.Status != OrderStatus.Filled) return;
        _totalCost += evt.OrderFee.Value.Amount;
        _fillCount++;
        var fill = new { id=evt.OrderId, date=Time.ToString("yyyy-MM-dd"), filled_at=evt.UtcTime.ToString("O"),
            symbol=_symbol.Value, signal_date=_signalDate, side=evt.FillQuantity > 0 ? "buy" : "sell",
            quantity=evt.FillQuantity, price=evt.FillPrice, notional=Math.Abs(evt.FillQuantity*evt.FillPrice),
            cost=evt.OrderFee.Value.Amount, reason=_reason, engine="LEAN" };
        _fills.Add(fill);
        File.AppendAllText(Path.Combine(_output,"trades.jsonl"),JsonConvert.SerializeObject(fill)+"\n");
    }

    public override void OnEndOfAlgorithm()
    {
        if (_rows == 0) throw new InvalidOperationException("LEAN consumed no evaluation observations");
        File.WriteAllText(Path.Combine(_output,"engine-complete.json"), JsonConvert.SerializeObject(new {
            rows=_rows, fills=_fillCount, final_equity=Portfolio.TotalPortfolioValue,
            final_cash=Portfolio.Cash, final_quantity=Portfolio[_symbol].Quantity, total_cost=_totalCost,
            engine="QuantConnect LEAN", completed=true }));
    }
}

public class TerminalFee(decimal rate) : FeeModel
{
    public override OrderFee GetOrderFee(OrderFeeParameters parameters) =>
        new(new CashAmount(Math.Abs(parameters.Order.Quantity * parameters.Security.Price)*rate,"USD"));
}

public class TerminalBar : BaseData
{
    public override DateTime EndTime { get; set; }
    public decimal Distribution, Signal, Prediction, Volume;
    public DateTime InputUtc, AvailableUtc, TrainingUtc;
    public string ModelHash, Explanation;
    public override SubscriptionDataSource GetSource(SubscriptionDataConfig config, DateTime date, bool isLiveMode)
    {
        if (isLiveMode) throw new InvalidOperationException("This is a backtest-only adapter");
        return new SubscriptionDataSource(Config.Get("terminal-input"), SubscriptionTransportMedium.LocalFile);
    }
    public override BaseData Reader(SubscriptionDataConfig config, string line, DateTime date, bool isLiveMode)
    {
        if (line.StartsWith("date,")) return null;
        var p=line.Split(',');
        var t=DateTime.ParseExact(p[0],"yyyy-MM-dd",CultureInfo.InvariantCulture).AddHours(16);
        decimal D(int n) => decimal.Parse(p[n],NumberStyles.Float,CultureInfo.InvariantCulture);
        DateTime T(int n) => DateTime.Parse(p[n],CultureInfo.InvariantCulture,DateTimeStyles.AdjustToUniversal|DateTimeStyles.AssumeUniversal);
        return new TerminalBar {Symbol=config.Symbol,Time=t,EndTime=t,Value=D(1),Distribution=D(2),
            Volume=D(3),Signal=D(4),Prediction=D(5),InputUtc=T(6),AvailableUtc=T(7),TrainingUtc=T(8),
            ModelHash=p[9],Explanation=p[10]};
    }
}
