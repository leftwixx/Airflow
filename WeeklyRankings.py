from datetime import date
from datetime import datetime, timedelta
import pandas as pd
import pygsheets
import os.path
import time

def last_friday_numbers(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday
    last_friday_date = reference_date - timedelta(days=offset)
    return last_friday_date.strftime('%-m/%-d/%Y')

client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
spreadsht = client.open("Coverage List Worksheet")
worksht = spreadsht.worksheet("title", "Most Recent")

df = worksht.get_as_df() 
df = df.astype(str)

column = df["QTD 3Q25"] #update the column
ticker = df['Ticker']

newlist = list(zip(ticker, column))[:28]

sorted_data = sorted(newlist, key=lambda x: float(x[1].strip('%')), reverse=True)
print(sorted_data)

for i in range(len(sorted_data)):
    sorted_data[i] = sorted_data[i][0] + ", " + sorted_data[i][1]

worksht = spreadsht.worksheet("title", "Weekly Rankings")
df = worksht.get_as_df() 
df = df.astype(str)

df.insert(loc=0, column=last_friday_numbers(), value=sorted_data)

worksht.set_dataframe(df,(1,1))
