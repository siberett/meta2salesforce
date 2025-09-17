import pandas as pd
from pandas.tseries.offsets import DateOffset

def normalize_closedate(df, col):
    def parse_date(val):
        if pd.isna(val) or str(val).strip() == "":
            return pd.Timestamp.today().normalize() + DateOffset(months=2)

        val = str(val).strip()
        parts = val.split("/")
        try:
            if len(parts) == 2:  # MM/YYYY
                return pd.to_datetime(f"01/{val}", dayfirst=True)
            elif len(parts) == 3:  # DD/MM/YYYY
                return pd.to_datetime(val, dayfirst=True)
        except Exception:
            return pd.Timestamp.today().normalize() + DateOffset(months=2)

    df[col] = df[col].apply(parse_date)

    # 👇 Forzar que sea datetime64 antes de aplicar .dt
    df[col] = pd.to_datetime(df[col], errors="coerce")

    df[col] = df[col].dt.strftime("%Y-%m-%d")
    return df[col]
