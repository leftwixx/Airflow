from airflow import DAG
#from airflow.providers.http.hooks.http import HttpHook
#from airflow.providers.mysql.hooks.mysql import MySqlHook
#from airflow.operators.python import PythonOperator
from airflow.decorators import task
import requests
import json
import pygsheets
import yfinance as yf
from datetime import datetime, timedelta
import pandas as pd
import mysql.connector
from sqlalchemy import create_engine
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options
from selenium import webdriver
import time
import logging



MYSQL_CONN_ID = 'mysql_default'
API_CONN_ID = 'sales_api'

default_args = {
    'owner':'airflow',
}


with DAG(dag_id='MonthlySalesData3',
    default_args=default_args,
    start_date=datetime.now() - timedelta(days=1),
    schedule='30 15 1-12 * *',  # The first 2-12 days of a month at 3:30 am PST
    catchup=False,) as dags:

    @task()
    def fetch_data():
        client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
        spreadsht = client.open("2023-2025 Market Sheet")
        worksht = spreadsht.worksheet("title", "Master")

        df = worksht.get_as_df() 
        df = df.astype(str)
        print(df)

        months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
        years = ['22', '23', '24', '25'] #add the year to this list
        dates = ['Ticker'] + ['Company'] + [j+i for i in years for j in months]

        return df, dates
    
    @task()
    def setup_tickers_and_revenue(fetch_data):
        df, dates = fetch_data
        month = datetime.now().month
        year = datetime.now().year

        previousmonth = (year - 2022) * 12 + month
        print(previousmonth)
        print(dates[previousmonth])

        get_data_month = month - 1
        if get_data_month == 0:
            get_data_month = 12

        get_data_year = year
        if month == 1:
            get_data_year = year - 1

        ticker_column = df['Ticker']
        ticker_list = []
        print(ticker_column)
        for x in ticker_column:
            ticker_list.append(x)
        print(ticker_list)
        get_column = df[dates[previousmonth]]
        revenue_list = []
        print(get_column)
        for x in get_column:
            revenue_list.append(x)
        print(revenue_list)
        return ticker_list, revenue_list, get_data_month, get_data_year, previousmonth, dates, df, 0
    
    @task()
    def get_data(setup_data):
        ticker_list, revenue_list, get_data_month, get_data_year, previousmonth, dates, df, iterator = setup_data
        counter = 0
        chromedriver_path = "/usr/bin/chromedriver"
        chromium_path = "/usr/bin/chromium"
        service = Service(executable_path=chromedriver_path)
        options = Options()
        options.binary_location = chromium_path
        options.add_argument("--headless")          # Run in headless mode
        options.add_argument("--no-sandbox")        # Bypass OS security model (needed in Docker/servers)
        options.add_argument("--disable-dev-shm-usage")  # Avoid memory issues
        driver = webdriver.Chrome(service=service, options=options)

        stopped = True
        for x in ticker_list[iterator:]:
            logging.info(f"Processing {iterator+1}/{len(ticker_list)}: {x}")
            if(revenue_list[iterator] != ''):
                print(x +" has value " + revenue_list[iterator])

            if revenue_list[iterator] == '-' or revenue_list[iterator] == '0':
                stopped = True
                while stopped:
                    try:
                        driver.get("https://emops.twse.com.tw/server-java/t05st10_ifrs_e?id=&key=&TYPEK=all&step=31&co_id=" + str(x) + "&YEAR=" + str(get_data_year) + "&MONTH=" + str(get_data_month))
                        driver.implicitly_wait(2)
                        time.sleep(2)
                        revenue_list[iterator] = driver.find_element(By.XPATH, "//*[@id=\"company_e\"]/table/tbody/tr[3]/td[2]").text
                        print("New Value: " + revenue_list[iterator])
                        
                        if(revenue_list[iterator] != ''):
                            stopped = False
                    except:
                        try:
                            if driver.find_element(By.CLASS_NAME, "textError").text == "No match data was found." or driver.find_element(By.CLASS_NAME, "textError").text == "No match company was found.":
                                print("No Data")
                                stopped = False
                        except:
                            print("Too Fast")
                            stopped = True
                    time.sleep(0.5) 
            iterator += 1
            counter += 1
            if counter == 20:
                driver.close()
                return ticker_list, revenue_list, get_data_month, get_data_year, previousmonth, dates, df, iterator
            print("")


        driver.close()

        print(revenue_list)
        return ticker_list, revenue_list, get_data_month, get_data_year, previousmonth, dates, df, iterator
    
    @task()
    def create_dataframe(fetch_data):
        ticker_list, revenue_list, get_data_month, get_data_year, previousmonth, dates, df, iterator  = fetch_data
        df2 = pd.DataFrame({dates[previousmonth]: revenue_list})
        print(df2)
        df[dates[previousmonth]] = df2[dates[previousmonth]]
        print(df)
        return df

    @task()
    def update_spreadsheet(df):
        APPLELINK = "https://drive.google.com/file/d/1z-jntSfURj6EvBvpx6RPi4NrdLET94RK/view?usp=sharing"
        NVIDIALINK = "https://drive.google.com/file/d/1ShomKbIomxMUcx9cwKVL0xc-fysK665p/view?usp=sharing"

        companies_column = df.get('Company').tolist()
        #print(companies_column)

        for x in range(1,50):
            df.replace(companies_column[x], "=HYPERLINK(\"" + APPLELINK + "\",\"" + companies_column[x] + "\")", inplace = True)

        for x in range(255,274):
            df.replace(companies_column[x], "=HYPERLINK(\"" + NVIDIALINK + "\",\"" + companies_column[x] + "\")", inplace = True)


        client = pygsheets.authorize(service_account_file="market-search-2023-48a880c79a7c.json")
        spreadsht = client.open("2023-2025 Market Sheet")
        worksht = spreadsht.worksheet("title", "Master")
        worksht.set_dataframe(df,(1,1))

    #DAG execution flow
    fetch_data = fetch_data()
    setup_data = setup_tickers_and_revenue(fetch_data)
    new_setup_data = get_data(setup_data)
    for i in range(0,16):
        new_setup_data = get_data(new_setup_data)
    df = create_dataframe(new_setup_data)
    update_spreadsheet(df)