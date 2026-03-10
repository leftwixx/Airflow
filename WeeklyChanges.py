import yfinance as yf
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine
import pygsheets


def last_friday(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday
    last_friday_date = reference_date - timedelta(days=offset)
    return last_friday_date.strftime('%Y-%m-%d')

def last_friday_numbers(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday
    last_friday_date = reference_date - timedelta(days=offset)
    return last_friday_date.strftime('%m/%d/%Y')

def get_column_letter(n: int) -> str:
    result = ""
    while n > 0:
        n, remainder = divmod(n - 1, 26)
        result = chr(65 + remainder) + result
    return result

def next_week(week_str: str) -> str:
    prefix, num_str = week_str.split("_")
    next_num = int(num_str) + 1
    return f"{prefix}_{next_num}"

last_friday = str(last_friday())
print(last_friday)


client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
spreadsht = client.open("Coverage List Worksheet")
worksht = spreadsht.worksheet("title", "Most Recent")

all_tickers = []
for i in range(2, 66): #change the range to match the number of tickers in the worksheet
    all_tickers.append(worksht.get_value("B" + str(i)).replace("-", "."))
    print(all_tickers[-1])

print(all_tickers)

all_prices = []


for ticker in all_tickers:
    try:
        data = yf.download([ticker], period='5d', auto_adjust=False)
        try:
            print(ticker)
            print(round(data.loc[last_friday, 'Close'].iloc[0], 2))
            all_prices.append(round(data.loc[last_friday, 'Close'].iloc[0], 2))
        except:
            try:
                print(round(data['Close'].iloc[-1], 2))
                all_prices.append(round(data['Close'].iloc[-1].item(), 2))
                print(data['Close'].iloc[-1].item())
            except:
                print("No Ticker")
                all_prices.append("")
    except:
        print("No Data")
        all_prices.append("")

print(all_prices)

client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
spreadsht = client.open("testing")
worksht = spreadsht.worksheet("title", "Sheet1")


column_names = worksht.get_row(1)
position = column_names.index("-")
new_week = next_week(column_names[position + 1])
print(new_week)

worksht.insert_cols(col=position + 1, number=1)
worksht.insert_cols(col=position, number=1)

start_position = position
end_position = position + 2

df = pd.DataFrame()
df[last_friday_numbers()] = pd.Series(all_prices)
print(df)

new_column_letter = get_column_letter(start_position + 1)
old_column_letter = get_column_letter(start_position)


formula = '=ARRAYFORMULA((' + new_column_letter + '2:' + new_column_letter + '65 - ' + old_column_letter + '2:' + old_column_letter + '65) / ' + old_column_letter + '2:' + old_column_letter + '65)'
print(formula)
df2 = pd.DataFrame({new_week: [formula]})
print(df2)

worksht.set_dataframe(df,(1,start_position + 1)) #before the -
worksht.set_dataframe(df2,(1,end_position + 1)) # after the -

#Add conditional coloring
color_column_letter = get_column_letter(end_position + 1)
color_column_number = end_position + 1


requests = [
    {
    "addConditionalFormatRule": {
        "rule": {
            "ranges": [{
                "sheetId": worksht.id,
                "startRowIndex": 0,
                "endRowIndex": 1000,
                "startColumnIndex": color_column_number - 1,
                "endColumnIndex": color_column_number
            }],
            "booleanRule": {
                "condition": {
                    "type": "NUMBER_GREATER_THAN_EQ",
                    "values": [{"userEnteredValue": "=" + color_column_letter + "$27+0.05"}]
                },
                "format": {
                    "backgroundColor": {"red": 0, "green": 1, "blue": 0.8} # light green
                }
            }
        },
        "index": 0
    }
},
    {
    "addConditionalFormatRule": {
        "rule": {
            "ranges": [{
                "sheetId": worksht.id,
                "startRowIndex": 0,
                "endRowIndex": 1000,
                "startColumnIndex": color_column_number - 1,
                "endColumnIndex": color_column_number
            }],
            "booleanRule": {
                "condition": {
                    "type": "NUMBER_GREATER_THAN_EQ",
                    "values": [{"userEnteredValue": "=" + color_column_letter + "$27+0.1"}]
                },
                "format": {
                    "backgroundColor": {"red": 0, "green": 0.8, "blue": 1} # light blue
                }
            }
        },
        "index": 0
    }
},
    {
    "addConditionalFormatRule": {
        "rule": {
            "ranges": [{
                "sheetId": worksht.id,
                "startRowIndex": 0,
                "endRowIndex": 1000,
                "startColumnIndex": color_column_number - 1,
                "endColumnIndex": color_column_number
            }],
            "booleanRule": {
                "condition": {
                    "type": "NUMBER_LESS_THAN_EQ",
                    "values": [{"userEnteredValue": "=" + color_column_letter + "$27-0.05"}]
                },
                "format": {
                    "backgroundColor": {"red": 1, "green": 0.75, "blue": 0.55} # light orange
                }
            }
        },
        "index": 0
    }
},
    {
    "addConditionalFormatRule": {
        "rule": {
            "ranges": [{
                "sheetId": worksht.id,
                "startRowIndex": 0,
                "endRowIndex": 1000,
                "startColumnIndex": color_column_number - 1,
                "endColumnIndex": color_column_number
            }],
            "booleanRule": {
                "condition": {
                    "type": "NUMBER_LESS_THAN_EQ",
                    "values": [{"userEnteredValue": "=" + color_column_letter + "$27-0.1"}]
                },
                "format": {
                    "backgroundColor": {"red": 1, "green": 0, "blue": 0} # red
                }
            }
        },
        "index": 0
    }
},
    {
    "addConditionalFormatRule": {
        "rule": {
            "ranges": [{
                "sheetId": worksht.id,
                "startRowIndex": 0,
                "endRowIndex": 1000,
                "startColumnIndex": color_column_number - 1,
                "endColumnIndex": color_column_number
            }],
            "booleanRule": {
                "condition": {
                    "type": "CUSTOM_FORMULA",
                    "values": [{"userEnteredValue": "=AND(" + color_column_letter + "1 > " + color_column_letter + "$27-0.05, " + color_column_letter + "1 < " + color_column_letter + "$27+0.05)"}]
                },
                "format": {
                    "backgroundColor": {"red": 1, "green": 1, "blue": 1} # white
                }
            }
        },
        "index": 0
    }
}
]

worksht.client.sheet.batch_update(spreadsht.id, requests)
