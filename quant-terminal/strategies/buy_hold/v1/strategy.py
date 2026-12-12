"""Frozen rule: remain fully invested, subject to affordable whole-share sizing."""
def build_signals(frame, parameters):
    import pandas as pd
    return pd.DataFrame({"weight": 1.0, "prediction": 1.0,
                         "explanation": "Maintain full long exposure"}, index=frame.index)
