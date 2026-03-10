from airflow import DAG
#from airflow.providers.http.hooks.http import HttpHook
#from airflow.providers.mysql.operators.mysql import MySqlHook
from airflow.decorators import task
import requests
import json
import pygsheets
import yfinance as yf
from datetime import datetime, timedelta
import pandas as pd
#from twilio.rest import Client


MYSQL_CONN_ID = 'mysql_default'
API_CONN_ID = 'stock_api'

default_args = {
    'owner':'airflow',
}

def last_friday(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday, 3 = Thursday, 2 = Wednesday
    last_friday_date = reference_date - timedelta(days=offset)
    return last_friday_date.strftime('%Y-%m-%d')

def last_friday_numbers(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday, 3 = Thursday, 2 = Wednesday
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

def get_worksheet(name):
    client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
    spreadsht = client.open("Coverage List Worksheet")
    worksht = spreadsht.worksheet("title", name)
    return spreadsht, worksht


with DAG(dag_id='WeeklyStockData',
    default_args=default_args,
    start_date=datetime.now() - timedelta(days=1),
    schedule='15 21 * * 5',  # Every Friday at 13:15 PST , min hour date .15 20 = 13:15 not daylight savings. 15 21 = 14:15 daylight savings
    catchup=False,) as dags:

    @task()
    def fetch_tickers():
        _, worksht = get_worksheet("Most Recent")

        all_tickers = []
        values = worksht.get_values('B2', 'B66', include_tailing_empty=False) #change to correct range

        for row in values:
            ticker = row[0].strip().replace('-', '.') if row else ''
            all_tickers.append(ticker)
            print(ticker)

        print(all_tickers)
        return all_tickers
    
    @task()
    def fetch_prices(all_tickers):
        all_prices = []
        friday = str(last_friday())
        for ticker in all_tickers:
            try:
                data = yf.download([ticker], period='5d', auto_adjust=False)
                print(round(data.loc[friday, 'Close'].iloc[0], 2))
                all_prices.append(round(data.loc[friday, 'Close'].iloc[0], 2))
            except:
                try:
                    print(round(data['Close'].iloc[-1], 2))
                    all_prices.append(round(float(data['Close'].iloc[-1].item()), 2))
                except:
                    print("No Ticker")
                    all_prices.append("")
        
        return all_prices
    
    @task()
    def update_spreadsheet(all_prices):
        _, worksht = get_worksheet("Most Recent")
        df = pd.DataFrame()

        df[last_friday_numbers()] = pd.Series(all_prices)
        print(df)
        worksht.set_dataframe(df,(1,22)) #add everytime a new quarter happens, 22 is Q1 2026

    @task()
    def weekly_changes(all_prices):
        _, worksht = get_worksheet("Weekly Changes")

        column_names = worksht.get_row(1)
        position = column_names.index("-")
        new_week = next_week(column_names[position + 1])

        worksht.insert_cols(col=position + 1, number=1)
        worksht.insert_cols(col=position, number=1)
        start_position = position
        end_position = position + 2

        df = pd.DataFrame()
        df[last_friday_numbers()] = pd.Series(all_prices)
        print(df)

        new_column_letter = get_column_letter(start_position + 1)
        old_column_letter = get_column_letter(start_position)


        formula = '=ARRAYFORMULA((' + new_column_letter + '2:' + new_column_letter + '70 - ' + old_column_letter + '2:' + old_column_letter + '70) / ' + old_column_letter + '2:' + old_column_letter + '70)'
        print(formula)
        df2 = pd.DataFrame({new_week: [formula]})
        print(df2)

        worksht.set_dataframe(df,(1,start_position + 1)) #before the -
        worksht.set_dataframe(df2,(1,end_position + 1)) # after the -

        return get_column_letter(end_position + 1), end_position + 1


    @task()
    def add_coloring(letter_number):
        spreadsht, worksht = get_worksheet("Weekly Changes")
        color_column_letter, color_column_number = letter_number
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
        }
        ]

        worksht.client.sheet.batch_update(spreadsht.id, requests)

    @task()
    def sort_Quarter_to_Date_rankings(all_tickers, all_prices):
        _, worksht = get_worksheet("Most Recent")
        df = worksht.get_as_df() 
        df = df.astype(str)

        ticker = all_tickers[:28]

        last_quarter = df['12/31/2025'].tolist() #update the date every quarter
        this_week = all_prices[:28]
        cleaned_column = []
        for value in last_quarter[:28]:  # Limit to the first 28 entries
            if value != "":
                cleaned_column.append(float(value.replace("$", "").replace(",", "")))
            else:
                cleaned_column.append(None)


        change_percentages = []
        for val1, val2 in zip(cleaned_column, this_week):
            if val1 is not None and val2 is not None and val1 != 0:
                change = ((val2 - val1) / abs(val1)) * 100
                change_percentages.append(f"{change:.2f}%")
            else:
                change_percentages.append("N/A")

        print(change_percentages)
        newlist = list(zip(ticker, change_percentages))

        sorted_data = sorted(newlist, key=lambda x: float(x[1].strip('%')), reverse=True)
        print(sorted_data)
        return sorted_data

    @task()
    def add_Quarter_to_Date_rankings(sorted_data):
        data = sorted_data
        for i in range(len(data)):
            data[i] = data[i][0] + ", " + data[i][1]

        _, worksht = get_worksheet("Quarter To Date Ranking")
        df = worksht.get_as_df() 
        df = df.astype(str)

        #df.insert(loc=0, column=last_friday_numbers(), value=data) # insert at the beginning
        df[last_friday_numbers()] = data #insert at the end

        worksht.set_dataframe(df,(1,1))

    @task()
    def sort_Year_to_Date_rankings(all_tickers, all_prices):
        _, worksht = get_worksheet("Most Recent")
        df = worksht.get_as_df() 
        df = df.astype(str)

        ticker = all_tickers[:28]

        last_year = df['12/31/2025'].tolist() #update the date every year
        this_week = all_prices[:28]
        cleaned_column = []
        for value in last_year[:28]:  # Limit to the first 28 entries
            if value != "":
                cleaned_column.append(float(value.replace("$", "").replace(",", "")))
            else:
                cleaned_column.append(None)


        change_percentages = []
        for val1, val2 in zip(cleaned_column, this_week):
            if val1 is not None and val2 is not None and val1 != 0:
                change = ((val2 - val1) / abs(val1)) * 100
                change_percentages.append(f"{change:.2f}%")
            else:
                change_percentages.append("N/A")

        print(change_percentages)
        newlist = list(zip(ticker, change_percentages))

        sorted_data = sorted(newlist, key=lambda x: float(x[1].strip('%')), reverse=True)
        print(sorted_data)
        return sorted_data

    @task()
    def add_Year_to_Date_rankings(sorted_data):
        data = sorted_data
        for i in range(len(data)):
            data[i] = data[i][0] + ", " + data[i][1]

        _, worksht = get_worksheet("Year To Date Ranking")
        df = worksht.get_as_df() 
        df = df.astype(str)

        #df.insert(loc=0, column=last_friday_numbers(), value=data) # insert at the beginning
        df[last_friday_numbers()] = data #insert at the end

        worksht.set_dataframe(df,(1,1))




    #DAG execution flow
    all_tickers = fetch_tickers()
    all_prices = fetch_prices(all_tickers)
    update_spreadsheet(all_prices)
    letter_number = weekly_changes(all_prices)
    #add_coloring(letter_number)
    sorted_data_quarter = sort_Quarter_to_Date_rankings(all_tickers, all_prices)
    add_Quarter_to_Date_rankings(sorted_data_quarter)
    sorted_data_year = sort_Year_to_Date_rankings(all_tickers, all_prices)
    add_Year_to_Date_rankings(sorted_data_year)