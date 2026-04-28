import pandas as pd
from pathlib import Path
from scripts.utils.config import PIPELINE_RUNS


def log_pipeline_run(
run_id,
status,
bronze_rows=0,
silver_rows=0,
gold_rows=0
):

    row=pd.DataFrame([{
        "pipeline_run_id":run_id,
        "status":status,
        "bronze_rows":bronze_rows,
        "silver_rows":silver_rows,
        "gold_rows":gold_rows
    }])

    if Path(PIPELINE_RUNS).exists():
        old=pd.read_csv(PIPELINE_RUNS)
        row=pd.concat([old,row])

    row.to_csv(PIPELINE_RUNS,index=False)