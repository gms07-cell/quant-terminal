"""Actual Qlib DatasetH/processor/LGBModel annual walk-forward training.

Target: next holding-session total return, R[t+1,t+2], matching next-close fills.
The final two feature observations are purged at train/validation and
validation/test boundaries. All normalisation is fitted on training only.
"""
import hashlib
import json
import sys
from pathlib import Path
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import qlib
from qlib.constant import REG_US
from qlib.contrib.model.gbdt import LGBModel
from qlib.data.dataset import DatasetH
from qlib.data.dataset.handler import DataHandlerLP
from qlib.data.dataset.loader import StaticDataLoader
from qlib.data.dataset.processor import ZScoreNorm, Fillna, DropnaLabel
from qlib.workflow import R

data, config, destination = map(Path, sys.argv[1:4])
spec = json.loads(config.read_text())
frame = pd.read_csv(data, index_col=0, parse_dates=True)
destination.mkdir(parents=True, exist_ok=True)
provider = destination / "empty-provider"
provider.mkdir(exist_ok=True)
qlib.init(provider_uri=str(provider), region=REG_US,
          exp_manager={"class": "MLflowExpManager", "module_path": "qlib.workflow.expm",
                       "kwargs": {"uri": (destination / "mlruns").as_uri(), "default_exp_name": "terminal"}})
tr = frame.total_return
r = tr.pct_change()
features = pd.DataFrame({"momentum_5":tr.pct_change(5), "momentum_20":tr.pct_change(20),
                         "momentum_60":tr.pct_change(60), "volatility_20":r.rolling(20).std(),
                         "volume_ratio":frame.volume/frame.volume.rolling(20).mean()-1}, index=frame.index)
label = tr.shift(-2)/tr.shift(-1)-1
all_data = pd.concat({"feature":features, "label":label.to_frame("next_holding_return")}, axis=1).iloc[60:]
all_data.index = pd.MultiIndex.from_arrays([all_data.index, [spec["universe"][0]]*len(all_data)], names=["datetime","instrument"])
dates = frame.index
start, end = pd.Timestamp(spec["evaluation"]["start"]), pd.Timestamp(spec["evaluation"]["end"])
predictions, folds = [], []
for year in range(start.year, end.year+1):
    eval_dates = dates[(dates >= max(start, pd.Timestamp(year,1,1))) & (dates <= min(end,pd.Timestamp(year,12,31)))]
    if not len(eval_dates):
        continue
    first_idx = dates.get_loc(eval_dates[0])
    # Include previous close: its signal executes at the first evaluation close.
    test_start = dates[first_idx-1]
    test_end = eval_dates[-1]
    valid_start = pd.Timestamp(year-1,1,1)
    train_last = dates[dates < valid_start][-3]
    valid_last = dates[dates < test_start][-3]
    train_start = dates[60]
    if train_last <= train_start or valid_last <= valid_start:
        raise ValueError("At least two years of training history and one validation year are required")
    processor = ZScoreNorm(str(train_start.date()), str(train_last.date()), fields_group="feature")
    handler = DataHandlerLP(data_loader=StaticDataLoader(all_data), infer_processors=[processor,Fillna(fields_group="feature")],
                            learn_processors=[DropnaLabel()], process_type=DataHandlerLP.PTYPE_A)
    dataset = DatasetH(handler=handler, segments={"train":(train_start,train_last),
                       "valid":(valid_start,valid_last), "test":(test_start,test_end)})
    with R.start(experiment_name=f"walk-forward-{year}"):
        model = LGBModel(loss="mse", num_boost_round=40, early_stopping_rounds=8,
                          learning_rate=.03, num_leaves=7, min_data_in_leaf=40,
                          max_depth=3, feature_fraction=1.0, bagging_fraction=1.0,
                          num_threads=1, seed=1729, deterministic=True, force_col_wise=True)
        model.fit(dataset, verbose_eval=0)
        pred = model.predict(dataset)
    model_path = destination / f"model-{year}.txt"
    model.model.save_model(str(model_path))
    digest = hashlib.sha256(model_path.read_bytes()).hexdigest()
    # Validation label for t ends at t+2; this is the actual last outcome used.
    trained_through = dates[dates.get_loc(valid_last)+2]
    for (day, symbol), value in pred.items():
        predictions.append({"date":str(day.date()), "weight":float(value > 0), "prediction":float(value),
                            "explanation":"Qlib forecast positive: long" if value > 0 else "Qlib forecast nonpositive: cash",
                            "trained_through":str(trained_through.date()), "model_hash":digest})
    means = np.asarray(processor.mean_train).tolist()
    stds = np.asarray(processor.std_train).tolist()
    fold = {"year":year,"train":[str(train_start.date()),str(train_last.date())],
            "validation":[str(valid_start.date()),str(valid_last.date())],
            "prediction":[str(test_start.date()),str(test_end.date())],
            "trained_through":str(trained_through.date()), "purged_sessions":2,
            "features":list(features.columns),"normalisation_mean":means,"normalisation_std":stds,
            "model_sha256":digest,"best_iteration":model.model.best_iteration,
            "prediction_count":len(pred),"train_only_preprocessing":True}
    folds.append(fold)
pd.DataFrame(predictions).drop_duplicates("date",keep="first").sort_values("date").to_csv(destination/"predictions.csv",index=False)
(destination/"training.json").write_text(json.dumps({"library":"Qlib","version":qlib.__version__,
    "created_at":datetime.now(timezone.utc).isoformat(),"folds":folds,
    "features":list(features.columns),"label":"total_return[t+2]/total_return[t+1]-1",
    "parameters":{"num_boost_round":40,"early_stopping_rounds":8,"learning_rate":.03,"num_leaves":7,"seed":1729},
    "paper_supported":False,"paper_blocker":"Model inference and model-refresh policy are not yet deployed to forward paper accounts"},indent=2))
