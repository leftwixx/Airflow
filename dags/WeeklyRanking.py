from airflow import DAG
from airflow.decorators import task
import requests
import json
import pygsheets
import yfinance as yf
from datetime import datetime, timedelta
import pandas as pd


MYSQL_CONN_ID = 'mysql_default'
API_CONN_ID = 'stock_api'

default_args = {
    'owner':'airflow',
}

def last_friday_numbers(reference_date=None):
    if reference_date is None:
        reference_date = datetime.today()
    offset = (reference_date.weekday() - 4) % 7  # 4 = Friday
    last_friday_date = reference_date - timedelta(days=offset)
    return last_friday_date.strftime('%-m/%-d/%Y')


with DAG(dag_id='WeeklyRanking',
    default_args=default_args,
    start_date=datetime.now() - timedelta(days=1),
    schedule='15 20 * * 5',  # Every Friday at 13:15 PST
    catchup=False,) as dags:

    @task()
    def fetch_data():
        client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
        spreadsht = client.open("Coverage List Worksheet")
        worksht = spreadsht.worksheet("title", "Most Recent")

        df = worksht.get_as_df() 
        df = df.astype(str)

        column = df["QTD 4Q25"] #update the column every quarter
        ticker = df['Ticker']

        newlist = list(zip(ticker, column))[:28] 

        sorted_data = sorted(newlist, key=lambda x: float(x[1].strip('%')), reverse=True)
        print(sorted_data)
        return sorted_data
    
    
    @task()
    def add_rankings(sorted_data):
        data = sorted_data
        for i in range(len(data)):
            data[i] = data[i][0] + ", " + data[i][1]

        client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
        spreadsht = client.open("Coverage List Worksheet")
        worksht = spreadsht.worksheet("title", "Quarter To Date Ranking")
        df = worksht.get_as_df() 
        df = df.astype(str)

        #df.insert(loc=0, column=last_friday_numbers(), value=data) # insert at the beginning
        df[last_friday_numbers()] = data #insert at the end

        worksht.set_dataframe(df,(1,1))


    #DAG execution flow
    sorted_data = fetch_data()
    add_rankings(sorted_data)