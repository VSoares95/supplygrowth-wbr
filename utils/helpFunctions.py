import pandas as pd
from sqlalchemy import create_engine
import json
import gspread
import gspread_dataframe
from oauth2client.service_account import ServiceAccountCredentials
from gspread_dataframe import get_as_dataframe, set_with_dataframe
import numpy as np
import time
import concurrent.futures
from io import StringIO
import os
import sys
from pathlib import Path
import requests
import psycopg2
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from contextlib import contextmanager
import datetime as dt
import itertools
from itertools import chain
import random
import trino
import mysql.connector
import pymysql

import slack
from slack import WebClient
from ssl import SSLContext
import json

general_dir = os.getcwd()[0:os.getcwd().find('supplygrowth-growthpedia')+len('supplygrowth-growthpedia')]
local_cred_dir = os.path.join(general_dir, 'Credentials')
sys.path.insert(0, local_cred_dir)

# utils_dir = os.path.join(general_dir, 'utils')
# sys.path.insert(0, utils_dir)

####################################################################################################################
# GET CREDENTIALS
####################################################################################################################

def open_secret(path: str, env_var_name: str) -> dict:

    realpath = os.path.realpath(os.path.join(os.getcwd(), path))
    if os.path.isfile(realpath):
        with open(path) as json_file:
            return json.load(json_file)
    else:
        return json.loads(os.environ[env_var_name])

### If running on Jenkins
try:
    with open('utils/credentials.json') as json_file:
        credentials = json.load(json_file)
        for secret_name, secret_value in credentials.items():
            if secret_value == '':
                credentials[secret_name] = os.environ[secret_name]

    try:
        scope = ['https://www.googleapis.com/auth/spreadsheets', "https://www.googleapis.com/auth/drive"]
        creds = ServiceAccountCredentials.from_json_keyfile_dict(json.loads(os.environ["ALBERT_BOT"]), scope)
        client = gspread.authorize(creds)

    except TimeoutException:
        raise TimeoutException("Problem opening gspread credentials")

### If running locally
except:
    print('Running the script locally!')
    with  open(os.path.join(local_cred_dir, 'credentials.json')) as json_file:
        credentials = json.load(json_file)

    try:
        scope = ['https://www.googleapis.com/auth/spreadsheets', "https://www.googleapis.com/auth/drive"]
        creds = ServiceAccountCredentials.from_json_keyfile_name(os.path.join(local_cred_dir, 'credentials_gs.json'), scope)
        client = gspread.authorize(creds)

    except TimeoutException:
        raise TimeoutException("Problem opening gspread credentials")


####################################################################################################################
# SQL Functions
####################################################################################################################

## Creation of the connection

def create_connection():
    CONFIG = {
                        "host": "starburst.g8s-data-platform-prod.glovoint.com",
                        "port": 443,
                        "http_scheme": "https",
                        "auth": trino.auth.OAuth2Authentication(),
                        "timezone": "UTC"
                                }
    connection = trino.dbapi.connect(**CONFIG)

    return connection

## Closing the connection

def close_connection(connection):
    connection.close()

## READ QUERY FROM DATA SOURCE WITH QUERY FILE

def run_query(query_path, db = 'DWH', substitutions = {}, conn = None):
    
    ''' This Function creates the connection to the desired database (parameter) and returns a dataframe with the content of the query. '''
    db = db.upper()
    
    f= open(query_path,'r')
    query = f.read()
    f.close()

    for key in substitutions.keys():
        query = query.replace(key, substitutions[key]).replace("''","'")
    
    if db == 'DWH':
        connection = psycopg2.connect(database = credentials[db + '_DATABASE'],
                                      user = credentials['user_eff_bot'],
                                      password = credentials['password_eff_bot'],
                                      host = credentials[db + '_HOST'],
                                      port = credentials[db + '_PORT'])
        data=pd.read_sql(query,connection)
        connection.close()
        
    if db == 'TECHOPS':
        connection = mysql.connector.connect(host= credentials['OLD_' + db + '_HOST'], 
                                             database= credentials['OLD_' + db + '_DATABASE'], 
                                             user = credentials['OLD_' + db + '_USER'],
                                             passwd = credentials['OLD_' + db + '_PASSWORD'],
                                             port = credentials['OLD_' + db + '_PORT'])
        data=pd.read_sql(query,connection)
        connection.close()

    if db == 'LIVEDB':
        connection = pymysql.connect(host= credentials[db + '_HOST'], 
                                             database = credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_USER'],
                                             passwd = credentials[db + '_PASSWORD'],
                                             port = int(credentials[db + '_PORT']))
        data=pd.read_sql(query,connection)
        connection.close()
        
    if db == 'PACODB':
        connection = pymysql.connect(host= credentials[db + '_HOST'], 
                                             database = credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_USER'],
                                             passwd = credentials[db + '_PASSWORD'],
                                             port = int(credentials[db + '_PORT']))
        data=pd.read_sql(query,connection)
        connection.close()

    if db == 'BW':
        connection = mysql.connector.connect(host= credentials[db + '_HOST'], 
                                             database= credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_BOT_USER'],
                                             passwd = credentials[db + '_BOT_PASSWORD'],
                                             port = credentials[db + '_PORT'])
        data=pd.read_sql(query,connection)
        connection.close()

    if db == 'TRINO':
        '''Executes a SQL query from a file, returning the results as a pandas DataFrame.'''
        try:
            with open(query_path, 'r') as f:
                query = f.read()

            for key, value in substitutions.items():
                query = query.replace(key, value)

            cur = conn.cursor()
            try:
                cur.execute(query)
                data = cur.fetchall()
                columns = [desc[0] for desc in cur.description]
                return pd.DataFrame(data, columns=columns)
            finally:
                cur.close()
        except Exception as e:
            raise Exception(f"Query error: {str(e)}")
    
    return data


## READ QUERY FROM DATA SOURCE WITH STRING QUERY

def run_query_string(query_string, db = 'DWH'):
    
    ''' This Function creates the connection to the desired database (parameter) and returns a dataframe with the content of the query string. '''
    db = db.upper()
    
    if db == 'DWH':
        connection = psycopg2.connect(database = credentials[db + '_DATABASE'],
                                      user = credentials['user_eff_bot'],
                                      password = credentials['password_eff_bot'],
                                      host = credentials[db + '_HOST'],
                                      port = credentials[db + '_PORT'])
    if db == 'TECHOPS':
        connection = mysql.connector.connect(host = credentials[db + '_HOST'], 
                                             database = credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_USER'],
                                             passwd = credentials[db + '_PASSWORD'],
                                             port = credentials[db + '_PORT'])
        
    if db == 'LIVEDB':
        connection = pymysql.connect(host= credentials[db + '_HOST'], 
                                             database = credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_USER'],
                                             passwd = credentials[db + '_PASSWORD'],
                                             port = int(credentials[db + '_PORT']))
        
    if db == 'PACODB':
        connection = pymysql.connect(host= credentials[db + '_HOST'], 
                                             database = credentials[db + '_DATABASE'], 
                                             user = credentials[db + '_USER'],
                                             passwd = credentials[db + '_PASSWORD'],
                                             port = int(credentials[db + '_PORT']))
        
    if db == 'TRINO':
        CONFIG = {
                    "host": "starburst.g8s-data-platform-prod.glovoint.com",
                    "port": 443,
                    "http_scheme": "https",
                    "auth": trino.auth.OAuth2Authentication(),
                    "timezone": "UTC"
                            }
        connection = trino.dbapi.connect(**CONFIG)

    try:
        data=pd.read_sql(query_string,connection)
    except:
        connection.close()
        raise Exception(f"Query error")

    connection.close()
    return data


# DROP TABLE FROM TRINO

def drop_trino_table(table_name):
    # Set up the Trino connection
    CONFIG = {
                "host": "starburst.g8s-data-platform-prod.glovoint.com",
                "port": 443,
                "http_scheme": "https",
                "auth": trino.auth.OAuth2Authentication(),
                "timezone": "UTC"
                        }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    # Execute the SQL command to drop the table
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    connection.close()


# DROP LIST OF TABLES FROM TRINO (without opening a different connection for each table)

def drop_trino_table_list(table_names):
    # Set up the Trino connection
    CONFIG = {
                "host": "starburst.g8s-data-platform-prod.glovoint.com",
                "port": 443,
                "http_scheme": "https",
                "auth": trino.auth.OAuth2Authentication(),
                "timezone": "UTC"
                        }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    # Iterate over the list of table names and drop each table
    for table_name in table_names:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    connection.close()


# EXECUTE A QUERY STRING IN TRINO (used to populate sandbox tables)

def execute_trino_query(query_path):

    # Set up the Trino connection
    CONFIG = {
        "host": "starburst.g8s-data-platform-prod.glovoint.com",
        "port": 443,
        "http_scheme": "https",
        "auth": trino.auth.OAuth2Authentication(),
        "timezone": "UTC"
    }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    # Read query
    f= open(query_path,'r')
    query = f.read()
    f.close()

    # Execute query commands
    cursor.execute(query)

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    cursor.close()
    connection.close()


def execute_trino_string(query_string):

    # Set up the Trino connection
    CONFIG = {
        "host": "starburst.g8s-data-platform-prod.glovoint.com",
        "port": 443,
        "http_scheme": "https",
        "auth": trino.auth.OAuth2Authentication(),
        "timezone": "UTC"
    }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    # Execute query commands
    cursor.execute(query_string)

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    cursor.close()
    connection.close()


def create_sandbox_table(table_name,columns_and_types):

    # Set up the Trino connection
    CONFIG = {
        "host": "starburst.g8s-data-platform-prod.glovoint.com",
        "port": 443,
        "http_scheme": "https",
        "auth": trino.auth.OAuth2Authentication(),
        "timezone": "UTC"
    }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    columns = ', '.join([f"{col} {columns_and_types[col]}" for col in columns_and_types])

    create_table_query = f"CREATE TABLE IF NOT EXISTS {table_name} ({columns})"

    # Execute query commands
    cursor.execute(create_table_query)

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    cursor.close()
    connection.close()


def upload_dataframe_to_trino(df, table_name, chunk_size):

    # Set up the Trino connection
    CONFIG = {
        "host": "starburst.g8s-data-platform-prod.glovoint.com",
        "port": 443,
        "http_scheme": "https",
        "auth": trino.auth.OAuth2Authentication(),
        "timezone": "UTC"
    }
    connection = trino.dbapi.connect(**CONFIG)

    # Create a cursor object to execute SQL commands
    cursor = connection.cursor()

    # Load data from DataFrame into Trino table
    for i in range(0, len(df), chunk_size):

        chunk = df[i:i+chunk_size]

        # Replace NaN values with a default value (in this case, an empty string)
        chunk.replace({np.nan: ''}, inplace=True)

        cols = list(chunk.columns)
        #values = [str(tuple(x)) for x in chunk.to_numpy()]
        values = ['(\'' + ','.join(map(str, x)) + '\')' for x in chunk.to_numpy()]
        output = [s.replace('"', '') for s in values]

        load_query = f"INSERT INTO {table_name} ({', '.join(cols)}) VALUES {', '.join(output)}"

        print(load_query)

        cursor.execute(load_query)

    # Commit the changes to the database
    connection.commit()

    # Close the database connection
    cursor.close()
    connection.close()


####################################################################################################################
# Predefined Queries
####################################################################################################################

def glovo_cities(out=[''], gen2=True, past_days=30):

    out = str(out).strip('[]')
    query_cities =  f''' 
                        SELECT
                            geo.global_region AS region,
                            geo.country_code,
                            geo.city_code,
                            SUM(orders.orders_delivered_glovo) AS orders_l{past_days}d

                        FROM delta.central_geography_odp.cities_v2 AS geo
                            LEFT JOIN delta.courier_order_flow_odp.orders_delivered_city_day_level_components AS orders ON geo.city_code = orders.city_code

                        WHERE 1=1
                            AND geo.is_city_enabled = true
                            AND geo.is_city_active = true
                            AND geo.global_region <> ''
                            AND geo.country_code NOT IN ({out})
                            AND orders.aggregation_date >= DATE_ADD('DAY',-{past_days},CURRENT_DATE)
                            
                        GROUP BY 1,2,3
                        HAVING SUM(orders.orders_delivered_glovo) >{"=" if not gen2 else ""} 0
                    
                        ORDER BY 1 DESC, 2, 4 DESC
                    '''
    
    return run_query_string(query_cities, db='trino')


####################################################################################################################
# GSheets Functions
####################################################################################################################
def clear(credentials):

    # ID del Google Spreadsheet
    spreadsheet_id = '1hPgkuO15jJGfhYfMdGVV6CVn4UAObdPfPtK8DkYqsRY'  # Reemplaza con el ID de tu hoja de cálculo

    client = gspread.authorize(credentials)
    spreadsheet = client.open_by_key(spreadsheet_id)
    sheet_list = spreadsheet.worksheets()

    # Itera sobre cada pestaña y borra su contenido
    for sheet in sheet_list:
        # Borra el contenido de la pestaña actual
        sheet.clear()

    # Reduce el tamaño del Spreadsheet al mínimo
    spreadsheet.batch_update({
        "requests": [
            {
                "updateSpreadsheetProperties": {
                    "properties": {"title": spreadsheet.title},
                    "fields": "title"
                }
            }
        ]
    })

def post_sheet(id, sheet_name, credentials, df, clear):

    client = gspread.authorize(credentials)
    sheet = client.open_by_key(id)
    worksheet = sheet.worksheet(sheet_name)
    if clear:
        worksheet.clear()

    set_with_dataframe(worksheet, df)


def next_available_row(worksheet):
    str_list = list(filter(None, worksheet.col_values(1)))
    return (len(str_list) + 1)


def post_sheet_custom(id, sheet_name, credentials, df, row, col):

    client = gspread.authorize(credentials)
    sheet = client.open_by_key(id)
    worksheet = sheet.worksheet(sheet_name)
    set_with_dataframe(
        worksheet, df, row=row, col=col, include_column_header=True
    )


def post_sheet_custom_clear(id, sheet_name, credentials, df, row, col, clear_range):
    client = gspread.authorize(credentials)
    sheet = client.open_by_key(id)
    worksheet = sheet.worksheet(sheet_name)
    sheet.values_clear(sheet_name + "!" + clear_range)
    set_with_dataframe(
        worksheet, df, row=row, col=col, include_column_header=True
    )


def post_sheet_custom_last_row(id, sheet_name, credentials, df, col):
    client = gspread.authorize(credentials)
    sheet = client.open_by_key(id)
    worksheet = sheet.worksheet(sheet_name)
    row_to_paste = next_available_row(worksheet)
    worksheet.add_rows(df.shape[0])
    set_with_dataframe(
        worksheet,
        df,
        row=row_to_paste,
        col=col,
        include_column_header=False,
        resize=False
    )

    
def gs_creds():
    return client

## READ GSHEET FROM URL AND TAB -> DF

def get_gsheet(url, tab):
    spreadsheet = client.open_by_url(url)
    sheet = spreadsheet.worksheet(tab)
    df = pd.DataFrame(sheet.get_all_values())
    return df

def get_cells(url,tab, range):
    spreadsheet = client.open_by_url(url)
    sheet = spreadsheet.worksheet(tab)
    cell_list = sheet.range(range)
    values = [cell.value for cell in cell_list]
    df = pd.DataFrame(values)
    return df


## READ DATA (old)

def read_from_gsheet(file_name, tab_name):

    # Define the corresponding tab
    worksheet = file_name.worksheet(tab_name)

    # Get the data and store it as a DataFrame
    sheet_data = worksheet.get_all_values()
    df = pd.DataFrame(sheet_data[1:], columns=sheet_data[0])

    return df


## DELETE DATA

def clean_gsheet(file_name, tab_name, columns, row_new_data, col_new_data=1):
    try:

        worksheet = file_name.worksheet(tab_name)

        # Create an auxiliary dataframe (full of NaN's) to clean the worksheet
        last_row = len(worksheet.col_values(col_new_data))
        df_empty = pd.DataFrame(np.nan, index=range(1, last_row + 1), columns=range(col_new_data,col_new_data + columns))

        # Clean cells
        if row_new_data == 'End':
            worksheet.append_rows([['']])
            #pass  # If the new data will be appended at the end, we do not need to clear anything

        elif row_new_data == 'End+1':
            worksheet.append_rows([[''], ['']])
            #pass  # If the new data will be appended at the end, we do not need to clear anything

        elif row_new_data == 'First_row':
            first_row_available = 1
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available, col=col_new_data)

        elif row_new_data == 'Second_row':
            first_row_available = 2
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available, col=col_new_data)

        elif row_new_data == 'Third_row':
            first_row_available = 3
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available, col=col_new_data)

        if row_new_data != 'End' and row_new_data != 'End+1':
            print("Tab {} cleaned".format(tab_name))

    except Exception as e:
        raise Exception("Spreadsheet not cleaned!")


## SEND DATA

def send_to_gsheet(df, file_name, tab_name, row_new_data='End', col_new_data=1, headers=True):
    try:

       # Define the corresponding tab
        worksheet = file_name.worksheet(tab_name)

        # Specify the row where the DataFrame should be sent
        if row_new_data == 'End':
            first_row_available = len(worksheet.col_values(col_new_data)) + 1
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, col=col_new_data, include_column_header=False)
            print('Data sent to row #{}'.format(first_row_available - 1), 'of tab {}'.format(tab_name))

        elif row_new_data == 'End+1':
            first_row_available = len(worksheet.col_values(col_new_data)) + 2
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, col=col_new_data, include_column_header=False)
            print('Data sent to row #{}'.format(first_row_available - 2), 'of tab {}'.format(tab_name))

        elif row_new_data == 'First_row':
            gspread_dataframe.set_with_dataframe(worksheet, df, col=col_new_data, include_column_header=headers)
            print('Data sent to first row of sheet "{}"'.format(tab_name))

        elif row_new_data == 'Second_row':
            first_row_available = 2
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, col=col_new_data, include_column_header=headers)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        elif row_new_data == 'Third_row':
            first_row_available = 3
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, col=col_new_data, include_column_header=headers)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        elif row_new_data == 'Forth_row':
            first_row_available = 4
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, col=col_new_data, include_column_header=headers)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        else:
            raise Exception("Define in which row you want the new data to be stored!")

    except Exception as e:
        raise Exception("Spreadsheet not sent to GSheets!")

## SEND DATA

def value_to_gsheet(url, tab_id, value, cell):
    try:

       # Define the corresponding tab
        file_id = client.open_by_url(url)
        worksheet = file_id.worksheet(tab_id)

        # gspread_dataframe.set_with_dataframe(worksheet, value, row = new_row, col = new_col)
        worksheet.update(cell, value)
        print('Data sent to sheet "{}"'.format(tab_id))
        
    except Exception as e:
        raise Exception("Spreadsheet not sent to GSheets!")


## CLEAN + UPDATE SHEET

def update_gsheet(url, tab_id, df, row_data='First_row', col_data=1, headers = True, n_columns = 0):
    try:
        file_id = client.open_by_url(url)
        # Define number of columns to be removed

        # Clean spreadsheet
        clean_gsheet(file_name=file_id,
                     tab_name=tab_id,
                     columns=n_columns,
                     row_new_data=row_data,
                     col_new_data=col_data)

        # Send DataFrame to spreadsheet
        send_to_gsheet(df,
                       file_name=file_id,
                       tab_name=tab_id,
                       row_new_data=row_data,
                       col_new_data=col_data,
                       headers=headers)

    except Exception as e:
        raise Exception("Spreadsheet", file_id, "with tab", tab_id, "not updated!")
    else:
        pass
        # print("Spreadsheet", file_id, "Tab", tab_id, "updated")


####################################################################################################################
# ADMIN Functions
####################################################################################################################

class adminapi:
    def __init__(self, bot, stage = False):
        self.bot = bot
        self.last_update = dt.datetime.now()
        self.logins = 0
        self.token = ''
        self.stage = stage # To use with admin stage (admin test version)
        if self.bot == 'old_bot':
            self.id = credentials['CLIENT_ID_SUPPLYEXCELLENCE']
            self.pw = credentials['CLIENT_SECRET_SUPPLYEXCELLENCE']
        else:
            self.id = credentials['ADMINBOT_ID_' + self.bot.upper()]
            self.pw = credentials['ADMINBOT_PW_' + self.bot.upper()]
        self.check_token()


    def get(self, url):
        self.check_token()
        headers = {
            "Content-Type": "application/json",
            "Authorization": self.token
        }
        api_json = requests.get(url=url, headers=headers).json()
        return api_json


    def post(self, url, json):
        self.check_token()
        headers = {
            "Content-Type": "application/json",
            "Authorization": self.token
        }
        try:
            r = requests.request(
                "POST",
                url,
                headers=headers,
                json=json
            )
            r.raise_for_status()
            if r.status_code!=200:
                print("Not successful request:"+str(r.status_code))
            else:
                print(f"Updates succesfull!")
                print("")

        except Exception as e:
            raise Exception(
                "Something went wrong when trying to POST the new vals"
                f"Exception is: {e}",
            )
        
    
    def put(self, url, json):
        self.check_token()
        headers = {
            "Content-Type": "application/json",
            "Authorization": self.token
        }
        try:
            r = requests.put(
                url,
                headers=headers,
                json=json
            )
            r.raise_for_status()
            if r.status_code!=200:
                print("Not successful request:"+str(r.status_code))
            else:
                print(f"Updates succesfull!")
                print("")

        except Exception as e:
            raise Exception(
                "Something went wrong when trying to PUT the new vals"
                f"Exception is: {e}",
            )


    def check_token(self):
        now = dt.datetime.now()
        delta = (now - self.last_update).seconds/60
        if delta >= 5 * self.logins: #Update token every 5 min (+ Initial login)
            self.logins += 1
            self.get_token()
            self.last_update = dt.datetime.now()
            print(f'(!) Token updated [{self.bot}]')
        else:
            pass


    def get_token(self) -> str:
        url = "https://glovoapp.onelogin.com/oidc/2/token"

        payload = {
            "grant_type": "client_credentials",
            "client_id": self.id,
            "client_secret": self.pw,
        }
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        request_sso_token = requests.request(
            "POST",
            url,
            headers=headers,
            data=payload,
        ).json()

        sso_token = request_sso_token.get("access_token")

        if sso_token is None:
            raise Exception("Client_id and/or client_secret are wrongs.")

        # Define if the platform is Admin or Stage admin (for testing)
        if not self.stage: url = "https://adminapi.glovoapp.com/oauth/operator_token"
        elif self.stage: url = "https://stageapi.glovoapp.com/oauth/operator_token"

        payload = {
            "grantType": "client_credentials",
            "ssoToken": sso_token,
            "link_token": url,
        }
        headers = {"Content-Type": "application/json"}

        try:
            self.token = requests.request(
                "POST",
                url,
                headers=headers,
                json=payload,
            ).json().get("accessToken")

            if self.token is None or self.token == '':
                raise Exception("Client_id and/or client_secret are wrongs for AdminAPI.")

        except Exception as e:
            raise Exception(
                "Something went wrong when trying to authenticate to AdminAPI"
                f"Exception is: {e}",
            )
        

class np_encoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, np.integer):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj)
        if isinstance(obj, np.ndarray):
            return obj.tolist()
        return super(np_encoder, self).default(obj)


####################################################################################################################
# ADMIN Old Functions
####################################################################################################################

def getToken(client_id: str, client_secret: str) -> str:
    url = "https://glovoapp.onelogin.com/oidc/2/token"

    payload = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }
    headers = {"Content-Type": "application/x-www-form-urlencoded"}

    request_sso_token = requests.request(
        "POST",
        url,
        headers=headers,
        data=payload,
    ).json()

    sso_token = request_sso_token.get("access_token")

    if sso_token is None:
        raise Exception("Client_id and/or client_secret are wrongs.")

    url = "https://adminapi.glovoapp.com/oauth/operator_token"

    payload = {
        "grantType": "client_credentials",
        "ssoToken": sso_token,
        "link_token": "https://adminapi.glovoapp.com/oauth/operator_token",
    }
    headers = {"Content-Type": "application/json"}

    try:
        admin_token = requests.request(
            "POST",
            url,
            headers=headers,
            json=payload,
        ).json().get("accessToken")

        if admin_token is None or admin_token == '':
            raise Exception("Client_id and/or client_secret are wrongs for AdminAPI.")

        return admin_token

    except Exception as e:
        raise Exception(
            "Something went wrong when trying to authenticate to AdminAPI"
            f"Exception is: {e}",
        )


def get_new_token2(bot):  # generate a token to get accesses to admin
# def get_new_token(bot):  # generate a token to get accesses to admin
    start, admin_logins = 0, 0 #Get hf local variables
    now = dt.datetime.now()
    delta_min = (now - start).seconds/60
    try:  # Credentials
        if delta_min > 5 * admin_logins: #Update token every 5 min (+ Initial login)
            token = getToken(credentials['ADMINBOT_ID_'+bot.upper()], credentials['ADMINBOT_PW_'+bot.upper()])
            admin_logins += 1
            print('(!) Token updated')
        else:
            token = admin_token
    except Exception as e:
        print(e)
        raise Exception('Something went wrong, no new token generated. ' + str(e))
    return token


# def get_new_token_old(bot):  # generate a token to get accesses to admin
def get_new_token(bot):  # generate a token to get accesses to admin
    try:  # Credentials
        new_token = getToken(credentials['ADMINBOT_ID_'+bot.upper()], credentials['ADMINBOT_PW_'+bot.upper()])
        print('(!) Token updated')
    except Exception as e:
        print(e)
        raise Exception('Something went wrong, no new token generated. ' + str(e))
    return new_token


def admin_get(bot, url):
    token = get_new_token(bot)
    headers = {
        "Content-Type": "application/json",
        "Authorization": token
    }
    api_json = requests.get(url=url, headers=headers).json()

    return api_json


def admin_post(bot, url, json):
    token = get_new_token(bot)
    headers = {
        "Content-Type": "application/json",
        "Authorization": token
    }
    try:
        r = requests.request(
            "POST",
            url,
            headers=headers,
            json=json
        )
        r.raise_for_status()
        if r.status_code!=200:
            print("Not successful request:"+str(r.status_code))
        else:
            print(f"Updates succesfull!")
            print("")

    except Exception as e:
        raise Exception(
            "Something went wrong when trying to POST the new vals"
            f"Exception is: {e}",
        )


####################################################################################################################
# SLACK Functions
####################################################################################################################

def send_slack_notification(username,text,emoji): 
    sc = slack.WebClient(token=credentials['SLACK_GLOVO'],ssl=SSLContext())
    sc.chat_postMessage(channel=str('#growth-dash-automations'), 
                            username=username, 
                            icon_emoji=emoji, 
                            text=text)             
    
# Custom Slack Bot

class slackBot_raw:

    def __init__(self, name, icon, msg, blocks, channel):
        self.sc = WebClient(token=credentials['SLACK_GLOVO'],ssl=SSLContext())
        self.name = str.upper(name)
        self.icon = icon
        self.msg = msg
        self.blocks = blocks
        self.channel = channel

    def send(self):
            self.sc.chat_postMessage(channel=str(self.channel), 
                    username = self.name,
                    icon_emoji = self.icon,
                    text = self.msg,
                    blocks = json.dumps(self.blocks),
                    unfurl_media = False, unfurl_links = False)


class slackBot_custom:

    def __init__(self, name, icon, msg, text, jk_link, channel = '#team-processes-warnings'):
        self.jk_link = jk_link
        self.sc = WebClient(token=credentials['SLACK_GLOVO'],ssl=SSLContext())
        self.name = str.upper(name)
        self.icon = icon
        self.msg = msg
        self.channel = str(channel)
        self.blocks = 	[
                            {
                                "type": "section",
                                "text": {
                                    "type": "mrkdwn",
                                    "text": text
                                }
                            },
                            {
                                "type": "context",
                                "elements": [
                                    {
                                        "type": "mrkdwn",
                                        "text": ":jenkins_ci: Link <"+jk_link+"|*here*>."
                                    }
                                ]
                            }
                        ]

    def send(self):
            self.sc.chat_postMessage(channel = self.channel, 
                    username = self.name,
                    icon_emoji = self.icon,
                    text = self.msg,
                    blocks = json.dumps(self.blocks),
                    unfurl_media = False, unfurl_links = False)


# Predefined Slack Bot
 
class slackBot:

    def __init__(self, credentials, name, gs_link, jk_link, channel = '#team-processes-warnings'):
        self.jk_link = jk_link
        self.gs_link = gs_link
        self.sc = WebClient(token=credentials['SLACK_GLOVO'],ssl=SSLContext())
        self.name = str.upper(name)
        self.channel = str(channel)

    def config(self, case, text=""): 
        if case=="ok":
            self.fname=self.name+" win"
            self.icon=":planning-approves:"
            self.msg="[Bot] Good news!" 
            self.blocks=[
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": ":white_check_mark: Congrats, the update worked! Check the results <"+self.gs_link+"|*here*>."
                        }
                    },
                    {
                        "type": "context",
                        "elements": [
                            {
                                "type": "mrkdwn",
                                "text": "*Details:* "+text
                            }
                        ]
                    }
                ]

        elif case=="fail":
            self.fname=self.name+" fail"
            self.icon=":dark_side_of_planning:"        
            self.msg="[Bot] Bad news..."
            self.blocks = [
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": ":rotating_light: Ups, the update failed. Check the details <"+self.jk_link+"|*here*>."
                        }
                    },
                    {
                        "type": "context",
                        "elements": [
                            {
                                "type": "mrkdwn",
                                "text": "*Error note:* "+text
                            }
                        ]
                    }
                ]
        return self

    def send(self):
            self.sc.chat_postMessage(channel = self.channel, 
                    username=self.fname,
                    icon_emoji=self.icon,
                    text=self.msg,
                    blocks=json.dumps(self.blocks),
                    unfurl_media=False, unfurl_links=False)


####################################################################################################################
# Other Functions
####################################################################################################################

def coalesce(*args):
    return next(x for x in chain(args) if x is not None)

def set_header_from_first_row(df):
    header = df.iloc[0]
    df = df[1:]
    df.columns = header
    return df

def next_fc_dates():
    dates=[]
    today=dt.date.today()
    current_mon=today-dt.timedelta(days=today.weekday()) #current monday
    next_mon=current_mon+dt.timedelta(days=7) #next week's monday
    if today.weekday()<=2: 
        dates += [(current_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(3,7)] #Monday Update -> Next TFSS
    else: 
        dates += [(next_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(0,3)] #Thursday Update -> MTW next week
    return dates

def current_fc_dates():
    dates = []
    today = dt.date.today()
    current_mon = today-dt.timedelta(days=today.weekday()) #current monday
    if today.weekday() <= 2:
        dates += [(current_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(0,3)] #Monday Update -> Current MTW
    else: 
        dates += [(current_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(3,7)] #Thursday Update -> Current TFSS
    return dates

def prev_fc_dates():
    dates = []
    today = dt.date.today()
    current_mon = today-dt.timedelta(days=today.weekday()) #current monday
    prev_mon = current_mon+dt.timedelta(days=-7) #past week's monday
    if today.weekday()<=2:
        dates += [(prev_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(3,7)] #Monday Update -> Past TFSS
    else: 
        dates += [(current_mon + dt.timedelta(days = x)).strftime("%Y-%m-%d") for x in range(0,3)] #Thursday Update -> MTW current week
    return dates


####################################################################################################################
# OLD Functions
####################################################################################################################

def read_query_dwh(query_string, file_sql=None):
    try:
        # Define credentials to connect to DWH
        conn = psycopg2.connect(database=credentials['DWH_DATABASE'],
                                user=credentials['DWH_USER'],
                                password=credentials['DWH_PASSWORD'],
                                host=credentials['DWH_HOST'],
                                port=credentials['DWH_PORT'])

        # Open a cursor to perform database operations
        cur = conn.cursor()

        # Perform query
        df = pd.read_sql_query(query_string, conn)

        # Close communication with the database
        cur.close()
        conn.close()

    except Exception as e:
        raise Exception("Error getting data from DWH!")
    else:
        if file_sql:
            print("Query obtained from DWH the file: '{}'".format(file_sql))
        else:
            print("Query obtained from DWH")

    return df


def read_query_liveDB(query_string, file_sql=None):
    try:

        # Define credentials to connect to liveDB
        conn = pymysql.connect(host=credentials['LIVEDB_HOST'],
                               port=int(credentials['LIVEDB_PORT']),
                               user=credentials['LIVEDB_USER'],
                               password=credentials['LIVEDB_PASSWORD'],
                               database=credentials['LIVEDB_DATABASE'])

        # Open a cursor to perform database operations
        cur = conn.cursor()

        # Perform query
        df = pd.read_sql_query(query_string, conn)

        # Close communication with the database
        cur.close()
        conn.close()

    except Exception as e:
        raise Exception("Error getting data from liveDB!")
    else:
        if file_sql:
            print("Query obtained from liveDB the file: '{}'".format(file_sql))
        else:
            print("Query obtained from liveDB")

    return df


def get_query(folder, file_sql, database='DWH', query_parametrized=False, parameters_dict=None,
              allow_empty=False):
    try:

        # Set path to query
        path_to_query = os.path.join(folder, file_sql)

        # Read the query from the file
        with open(path_to_query, 'r') as f:
            query_stored = f.read()

        # Change parameters in query if needed
        if query_parametrized:
            for i in parameters_dict:
                query_stored = query_stored.replace(i, parameters_dict[i])

        # Select the database
        if database == 'DWH':
            # Create a df with the output of the query from DWH
            df = read_query_dwh(query_stored, file_sql)

        elif database == 'liveDB':
            # Create a df with the output of the query from liveDB
            df = read_query_liveDB(query_stored, file_sql)

        else:
            raise Exception('Select a valid database!')

    except Exception as e:
        raise Exception("Error getting query from ", database, "!")

    # Check if the dataframe is empty
    if not allow_empty:
        # Assert dataframe returned is not null
        assert df.shape[0] > 0, 'The returned DataFrame is empty'

    return df


def update_tab(path_to_queries, sql_file, row, col, sheet, sheet_tab, database):
    
    #try:
    #    spreadsheet = client.open_by_key(sheet)

    #except TimeoutException:
    #    slackBot.config(case='fail',text="Problem opening spreadsheet").send()
    #    raise TimeoutException("Problem opening spreadsheet") 
    
    try:
        df_raw = get_query(path_to_queries, sql_file, database=database)
        print(df_raw)
        update_gsheet(sheet, sheet_tab, df_raw, row, col)

    except Exception as e:
        raise Exception("Something went wrong for query {}".format(sql_file))


def update_tab_list(target, sql_file, row, col, database='DWH', parametrized=False):  

    try:
        query_result = get_query(PATH_QUERIES, sql_file, database=database, query_parametrized=parametrized)
    
    except Exception as e:
        raise Exception("Something went wrong for query {}".format(sql_file))  

    for file,tab in target:
        try:
            spreadsheet = client.open_by_key(file)

        except TimeoutException:
            slackBot.config(case='fail',text="Problem opening spreadsheet").send()
            raise TimeoutException("Problem opening spreadsheet")

        update_gsheet(spreadsheet, tab, query_result, row, col)
