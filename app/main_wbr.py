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
    url_fpr_dump = 'https://docs.google.com/spreadsheets/d/1NtAbWpe1syrs7z-EY9RDkZNILz1JyoY1ZmRZHQukC64/'
    url_fpr_calendar = 'https://docs.google.com/spreadsheets/d/1RDznoV_SM-ZlQ5dNPE2KYaHy0tWYsaFGPVZ3vy_cRT0/'
    url_fpr_dump_rs = 'https://docs.google.com/spreadsheets/d/1PgVBjFlEl5eoTfKcxc9TFJOwlHy5HSuA9Tqnn81h5YM/'
    url_fpr_trans_ro = 'https://docs.google.com/spreadsheets/d/1nc1l-eu2BYm2lVWyEHIvMaItcN2dlLJpD0LslBF5kTI/'
    url_fpr_dump_eca_afr = 'https://docs.google.com/spreadsheets/d/1MvGq3enMseusT9DcZTdzm_EiMZ6g5Ix6HfNECQb0y54/'
    url_fpr_dump_pl = 'https://docs.google.com/spreadsheets/d/1dX14tfL4pP-PaGPSRabAx8OqVKUeddjwv0B4d2sUHiI/'

    # Select the KPIs columns
    kpi_columns = ['avg_weekly_hours_worked', 'avg_weekly_tenure']

    

except TimeoutException:
    raise TimeoutException("Problem opening spreadsheets and/or with credentials")

def calculate_score(row):
    pl_weights = {
        'avg_weekly_planned_vs_worked': 0.10,
        'acceptance_rate_individual': 0.15,
        'avg_weekly_hours_worked': 0.15,
        'order_percentage': 0.20,
        'avg_weekly_tenure': 0.15,
        'onb_to_cfo_conversion': 0.15,
        'weekly_balance': 0.10
    }
    default_weights = {
        'avg_weekly_planned_vs_worked': 0.25,
        'acceptance_rate_individual': 0.2,
        'avg_weekly_hours_worked': 0.15,
        'order_percentage': 0.15,
        'avg_weekly_tenure': 0.1,
        'onb_to_cfo_conversion': 0.1,
        'weekly_balance': 0.05
    }
    if row['country_code'] == 'PL':
        weights = pl_weights
        # For PL, calculate the score directly using its weights.
        # Use .fillna(0) to treat null onb_to_cfo_conversion as 0 for score calculation in PL.
        score = (
            weights['avg_weekly_planned_vs_worked'] * row['avg_weekly_planned_vs_worked'] +
            weights['acceptance_rate_individual'] * row['acceptance_rate_individual'] +
            weights['avg_weekly_hours_worked'] * row['avg_weekly_hours_worked_perc'] +
            weights['order_percentage'] * row['order_percentage'] +
            weights['avg_weekly_tenure'] * row['avg_weekly_tenure_perc'] +
            weights['onb_to_cfo_conversion'] * row['onb_to_cfo_conversion'] +
            weights['weekly_balance'] * row['weekly_balance_perc']
        )
    else:
        weights = default_weights
        if pd.isnull(row['onb_to_cfo_conversion']):
            total_weight = sum(weights.values()) - weights['onb_to_cfo_conversion']
            adjusted_weights = {k: v / total_weight * (total_weight + weights['onb_to_cfo_conversion']) for k, v in weights.items() if k != 'onb_to_cfo_conversion'}
            adjusted_weights['onb_to_cfo_conversion'] = 0
            score = (
                adjusted_weights['avg_weekly_planned_vs_worked'] * row['avg_weekly_planned_vs_worked'] +
                adjusted_weights['acceptance_rate_individual'] * row['acceptance_rate_individual'] +
                adjusted_weights['avg_weekly_hours_worked'] * row['avg_weekly_hours_worked_perc'] +
                adjusted_weights['order_percentage'] * row['order_percentage'] +
                adjusted_weights['avg_weekly_tenure'] * row['avg_weekly_tenure_perc'] +
                adjusted_weights['weekly_balance'] * row['weekly_balance_perc']
            )
        else:
            score = (
                weights['avg_weekly_planned_vs_worked'] * row['avg_weekly_planned_vs_worked'] +
                weights['acceptance_rate_individual'] * row['acceptance_rate_individual'] +
                weights['avg_weekly_hours_worked'] * row['avg_weekly_hours_worked_perc'] +
                weights['order_percentage'] * row['order_percentage'] +
                weights['avg_weekly_tenure'] * row['avg_weekly_tenure_perc'] +
                weights['onb_to_cfo_conversion'] * row['onb_to_cfo_conversion'] +
                weights['weekly_balance'] * row['weekly_balance_perc']
            )
    return score

# Select the KPIs columns
kpi_columns = ['avg_weekly_hours_worked', 'avg_weekly_tenure']

# Create a StandardScaler object
scaler = StandardScaler()

def standardize_data(df, columns):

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

def calculate_scores(df, kpi_columns):
    # Parte 1: Filtrar ciudades con un único company_name
    city_counts = df.groupby('city_code')['company_name'].nunique()
    single_company_cities = city_counts[city_counts == 1].index
    multiple_company_cities = city_counts[city_counts > 1].index
    
    df_single_company = pd.DataFrame()
    if not single_company_cities.empty:
        df_single_company = df[df['city_code'].isin(single_company_cities)]
        df_single_company['score'] = 1
        df_single_company['ranking_leaderboard'] = 1  # Todas las filas tendrán el mismo score y ranking
    
    # Parte 2: Aplicar el cálculo de score existente para el resto de las ciudades
    df_multiple_companies = pd.DataFrame()
    if not multiple_company_cities.empty:

        df_multiple_companies = df[df['city_code'].isin(multiple_company_cities)]
        df_combined = pd.DataFrame()
        for city_code in multiple_company_cities:
            df_city = df_multiple_companies[df_multiple_companies['city_code'] == city_code]
            df_standardized_city = standardize_data(df_city, kpi_columns)
            df_combined = pd.concat([df_combined, df_standardized_city], ignore_index=True)

        df_combined['score'] = df_combined.apply(calculate_score, axis=1)
        df_ordered = df_combined.sort_values(['city_code', 'score'], ascending=[True, False])
        df_ordered['ranking_leaderboard'] = df_ordered.groupby('city_code').cumcount() + 1

        # Combinar los DataFrames
        df_combined = pd.concat([df_single_company, df_ordered], ignore_index=True)
    else:
        df_combined = df_single_company
    
    return df_combined

def main(): 

    ## Dates
    current_date = datetime.today().date()
    monday_of_current_week = current_date - timedelta(days=current_date.weekday())
    monday_of_last_week = monday_of_current_week - timedelta(weeks=1)
    monday_of_two_weeks_ago = monday_of_current_week - timedelta(weeks=2)

    with open('app/queries_leaderboard/kpis.sql', 'r') as file:
        query_leaderboard = file.read()

    starburst_secret = json.loads(os.environ['starburst'])
    with st.trino_client_techops_jenkins(starburst_secret) as conn:
        df_query_kpis = pd.read_sql_query(query_leaderboard, conn) 

    df_query_kpis['onb_to_cfo_conversion'] = df_query_kpis['onb_to_cfo_conversion'].fillna(0)
    
    df_query_kpis['week_date'] = pd.to_datetime(df_query_kpis['week_date'], format='%Y-%m-%d').dt.date
    
    #adj for romania 
    df_query_kpis = df_query_kpis[~((df_query_kpis['country_code'] == 'RO') & (df_query_kpis['active_fleet'] < 10))]
    
    
    df_query_kpis_last_week = df_query_kpis[df_query_kpis['week_date'] == monday_of_last_week]
    df_query_kpis_two_weeks_ago = df_query_kpis[df_query_kpis['week_date'] == monday_of_two_weeks_ago]

    df_query_kpis_last_week_scores = calculate_scores(df_query_kpis_last_week, kpi_columns)
    df_query_kpis_two_weeks_scores = calculate_scores(df_query_kpis_two_weeks_ago, kpi_columns)

    df_leaderboard = pd.concat([df_query_kpis_last_week_scores, df_query_kpis_two_weeks_scores], ignore_index=True)
    df_leaderboard.replace([np.inf, -np.inf], np.nan, inplace=True)  

    mapping3pl_spreadsheet = hf.client.open_by_url(url_fpr_dump) # open the spreadhseet
    mapping_tab = '3pl_mapping' # select the tab
    df_mapping_3pl= hf.read_from_gsheet(mapping3pl_spreadsheet, mapping_tab) #read the tab
    time.sleep(30)
    df_mapping_3pl = df_mapping_3pl[['3pl name','email','referral link','country']] #seleziona le colonne interessate
    df_mapping_3pl = df_mapping_3pl.rename(columns={'3pl name':'company_name','email':'3pl_email','referral link':'3pl_referral_link','country':'country_code'})

    df_leaderboard = df_leaderboard.merge(df_mapping_3pl, on=['company_name','country_code'], how='left')

    hf.update_gsheet(url_fpr_calendar,'DUMP_LEADERBOARD_CITIES',df_leaderboard[~df_leaderboard.country_code.isin(['RO', 'RS'])],n_columns=df_leaderboard.shape[1])
    time.sleep(45)
    hf.update_gsheet(url_fpr_dump_rs,'DUMP_LEADERBOARD_CITIES',df_leaderboard[df_leaderboard.country_code == 'RS'], n_columns=df_leaderboard.shape[1])
    time.sleep(60)
    hf.update_gsheet(url_fpr_trans_ro,'DUMP_LEADERBOARD_CITIES', df_leaderboard[df_leaderboard.country_code == 'RO'], n_columns=df_leaderboard.shape[1])
    time.sleep(60)
    hf.update_gsheet(url_fpr_dump_pl,'DUMP_LEADERBOARD_CITIES', df_leaderboard[df_leaderboard.country_code == 'PL'], n_columns=df_leaderboard.shape[1])
    time.sleep(45)
    hf.update_gsheet(url_fpr_dump_eca_afr,'DUMP_LEADERBOARD_CITIES',df_leaderboard[df_leaderboard.country_code.isin(['AM', 'KE', 'UG', 'TN', 'KZ', 'NG', 'KG'])],n_columns=df_leaderboard.shape[1])
    
    ### RTO

    df_leaderboard_rto = df_leaderboard[['city_code', 'city_name', 'country_code', 'company_name', 'week_date', 'ranking_leaderboard']]

    url_rto = 'https://docs.google.com/spreadsheets/d/1RxbkAvWsFmsjRPc2UFAoUkaLqUmHM8z-xchTIaT07aw/'
    hf.update_gsheet(url_rto,'LEADERBOARD_DUMP',df_leaderboard_rto, n_columns=df_leaderboard_rto.shape[1])

try:
    main()
    end = time.time()
    print(str(dt.datetime.now()) + "DATA PASTED IN DUMPS IN" + str(end - begin) + " sec.")

except Exception as e:
    print(e)
    hf.send_slack_notification("Leaderboard", str(e), ':sob:')
    raise Exception("Problem running main!")