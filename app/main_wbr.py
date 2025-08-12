from __future__ import with_statement
import sys
import os
import json
# import turtle
# from turtle import st
from oauth2client.service_account import ServiceAccountCredentials
import psycopg2
import pandas as pd
import trino
import numpy as np
import time
import logging
from datetime import timedelta, datetime
import datetime as dt
import requests
import signal
import time
import json
import numpy as np
from ssl import SSLContext
import gspread_dataframe
import gspread
import os
import logging
from functools import reduce
import requests
import codecs
import sys
import pytz
from sklearn.preprocessing import StandardScaler

#sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))
sys.path.insert(1,'utils')

# try:
#     import utils.Functions.Starburst as st
#     print(st._file_)
# except ImportError as e:
#     print("Module not found. Error:", e)

import Functions.Starburst as st
import Functions.Queries as paco
import helpFunctions as hf

logger = logging.getLogger()
logger.setLevel(logging.INFO)

begin = time.time()

class TimeoutException(Exception): pass

with open('utils/credentials.json') as json_file:
    credentials = json.load(json_file)
    for secret_name, secret_value in credentials.items():
        if secret_value == '':
            credentials[secret_name] = os.environ[secret_name]

def time_limit(seconds):
    def signal_handler(signum, frame):
        raise TimeoutException("Time out!")
    signal.signal(signal.SIGALRM, signal_handler)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)

########################################################################################################################################
# SPREADHSEETS
########################################################################################################################################

try:

    scope = ['https://www.googleapis.com/auth/spreadsheets', "https://www.googleapis.com/auth/drive"]
    creds =  ServiceAccountCredentials.from_json_keyfile_dict(
            hf.open_secret("/secrets", "supply_growth_sheets")['supplygrowth-3pl-report'], scope
        ) 
    client = gspread.authorize(creds)
    url_dash = 'https://docs.google.com/spreadsheets/d/1pqd_0cNgA2j4bZNkJTfeCM81lHOJ5qomtMrGwHXh6rY/'
    

    

except TimeoutException:
    raise TimeoutException("Problem opening spreadsheets and/or with credentials")


# Create a StandardScaler object
scaler = StandardScaler()

def standardize_data(df):

    df['avg_weekly_hours_worked_perc'] = scaler.fit_transform(df['avg_weekly_hours_worked'].values.reshape(-1, 1))
    df['avg_weekly_hours_worked_perc']= (df['avg_weekly_hours_worked_perc'] - df['avg_weekly_hours_worked_perc'].min()) / (df['avg_weekly_hours_worked_perc'].max() - df['avg_weekly_hours_worked_perc'].min())

    if (df['avg_weekly_tenure'] == 0).all():
        df['avg_weekly_tenure_perc'] = 0.5
    else:
        df['avg_weekly_tenure_perc'] = scaler.fit_transform(df['avg_weekly_tenure'].values.reshape(-1, 1))
        df['avg_weekly_tenure_perc']= (df['avg_weekly_tenure_perc'] - df['avg_weekly_tenure_perc'].min()) / (df['avg_weekly_tenure_perc'].max() - df['avg_weekly_tenure_perc'].min())

    if (df['weekly_balance'].sum() > 0):
        df['weekly_balance_perc'] = scaler.fit_transform(df['weekly_balance'].values.reshape(-1, 1))
        df['weekly_balance_perc'] = 1 - ((df['weekly_balance_perc'] - df['weekly_balance_perc'].min()) / (df['weekly_balance_perc'].max() - df['weekly_balance_perc'].min()))
    else:
        df['weekly_balance_perc'] = 1

    total_orders = df['total_orders_completed'].sum()
    df['order_percentage'] = df['total_orders_completed'] / total_orders
    df['order_percentage'] = df['order_percentage'].round(2)
    return df

weights = {
    'avg_weekly_planned_vs_worked': 0.25,
    'acceptance_rate_individual': 0.2,
    'avg_weekly_hours_worked': 0.15,
    'order_percentage': 0.15,
    'avg_weekly_tenure': 0.1,
    'onb_to_cfo_conversion': 0.1,
    'weekly_balance': 0.05
}

def courier_score(row):
    
    # Distribute the weight of onb_to_cfo_conversion and orders_percentage proportionally
    total_weight = sum(weights.values()) - weights['onb_to_cfo_conversion'] - weights['order_percentage']
    adjusted_weights = {k: v / total_weight * (total_weight + weights['onb_to_cfo_conversion'] + weights['order_percentage']) for k, v in weights.items() if k != 'onb_to_cfo_conversion' and k!= 'order_percentage'}
    adjusted_weights['onb_to_cfo_conversion'] = 0  # Ensure it has no weight
    adjusted_weights['order_percentage'] = 0

    score = (
        adjusted_weights['avg_weekly_planned_vs_worked'] * row['avg_weekly_planned_vs_worked'] +
        adjusted_weights['acceptance_rate_individual'] * row['acceptance_rate_individual'] +
        adjusted_weights['avg_weekly_hours_worked'] * row['avg_weekly_hours_worked_perc'] +
        adjusted_weights['avg_weekly_tenure'] * row['avg_weekly_tenure_perc'] +
        adjusted_weights['weekly_balance'] * row['weekly_balance_perc']
    )  

    score = score * 10 
    
    return score  


def calculate_scores_couriers(df):

    df_standardized = standardize_data(df)  # Apply standardization to all KPI columns

    df_standardized['score'] = df_standardized.apply(courier_score, axis=1)
    score = 'score'
    columns = df_standardized.columns.tolist() 
    columns.remove(score)  
    columns.insert(3, score)
    df_standardized = df_standardized[columns]


    df_standardized = df_standardized.sort_values(['country_code', 'score'], ascending=[True, False])
    df_standardized['ranking_couriers'] = df_standardized.groupby('country_code').cumcount() + 1


    return df_standardized

def main(): 

    with open('app/queries/kpis_country_couriers.sql', 'r') as file:
        query_couriers = file.read()
    with open('app/queries/kpis_country_weekly.sql', 'r') as file:
        query_weekly = file.read()

    starburst_secret = json.loads(os.environ['starburst'])
    with st.trino_client_techops_jenkins(starburst_secret) as conn:
        df_kpis_country_weekly = pd.read_sql_query(query_weekly, conn) 
        df_query_kpis_couriers = pd.read_sql_query(query_couriers, conn) 
    
    df_kpis_country_weekly['week_date'] = pd.to_datetime(df_kpis_country_weekly['week_date'], format='%Y-%m-%d').dt.date
    df_kpis_country_weekly.replace([np.inf, -np.inf], np.nan, inplace=True)
    df_query_kpis_couriers['week_date'] = pd.to_datetime(df_query_kpis_couriers['week_date'], format='%Y-%m-%d').dt.date
    df_query_kpis_couriers.replace([np.inf, -np.inf], np.nan, inplace=True)

    df_query_kpis_couriers = calculate_scores_couriers(df_query_kpis_couriers)

    hf.update_gsheet(url_dash,'DUMP3PL',df_kpis_country_weekly,n_columns=df_kpis_country_weekly.shape[1])

    hf.update_gsheet(url_dash,'couriers',df_query_kpis_couriers, n_columns=df_query_kpis_couriers.shape[1])

try:
    main()
    end = time.time()
    print(str(dt.datetime.now()) + "DATA PASTED IN DUMPS IN" + str(end - begin) + " sec.")

except Exception as e:
    print(e)
    hf.send_slack_notification("Leaderboard", str(e), ':sob:')
    raise Exception("Problem running main!")