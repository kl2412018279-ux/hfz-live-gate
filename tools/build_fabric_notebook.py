import json
import os
src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lakehouse", "hfz_lakehouse.py")).read()
md = lambda t: {"cell_type": "markdown", "metadata": {}, "source": t.splitlines(True)}
code = lambda t, tags=None: {"cell_type": "code", "metadata": ({"tags": tags} if tags else {}), "execution_count": None, "outputs": [], "source": t.splitlines(True)}
nb = {"nbformat": 4, "nbformat_minor": 5,
      "metadata": {"kernelspec": {"name": "synapse_pyspark", "display_name": "PySpark"}, "language_info": {"name": "python"}},
      "cells": [
        md("# NB_HFZ_Lakehouse\nBronze → Silver → Gold → Data quality for HFZ Live Gate (fictional data).\n\n"
           "**Before running:** attach the lakehouse **HFZ_Gate_Lakehouse** as the default lakehouse (left panel → Lakehouses).\n"
           "Landing files go in `Files/landing`. Tables are written to `Tables/`.\n\n"
           "Cell 3 is generated from `lakehouse/hfz_lakehouse.py` in GitHub, so the laptop and Fabric run the same code."),
        code("# Parameters (a Data Pipeline can override these)\nfreshness_hours = 24", ["parameters"]),
        code(src),
        code("lake = Lake(spark, root=\"\", fmt=\"delta\")   # \"\" = the default lakehouse\nresult = run_pipeline(lake, freshness_hours=freshness_hours)\nprint(result[\"silver\"])"),
        code("display(spark.read.format(\"delta\").load(\"Tables/dq_results\").orderBy(\"checked_at\", ascending=False).limit(20))"),
      ]}
os.makedirs(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "fabric"), exist_ok=True)
out = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "fabric", "NB_HFZ_Lakehouse.ipynb")
json.dump(nb, open(out, "w"), indent=1)
print("ok")
