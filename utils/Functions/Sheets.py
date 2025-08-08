import pandas as pd
import time
import gspread
from gspread_dataframe import set_with_dataframe
import json
from slack import WebClient



def get_sheet(id, sheet_name, credentials):

    try:
        client = gspread.authorize(credentials)
        sheet = client.open_by_key(id)
        data = sheet.worksheet(sheet_name).get_all_values()

        return pd.DataFrame(data, columns=data.pop(0))

    except Exception:

        time.sleep(1)

        try:
            client = gspread.authorize(credentials)
            sheet = client.open_by_key(id)
            data = sheet.worksheet(sheet_name).get_all_values()

            return pd.DataFrame(data, columns=data.pop(0))

        except Exception:

            return pd.DataFrame()



def post_sheet(id, sheet_name, credentials, df, clear):

    try:

        client = gspread.authorize(credentials)
        sheet = client.open_by_key(id)
        worksheet = sheet.worksheet(sheet_name)
        if clear:
            worksheet.clear()

        set_with_dataframe(worksheet, df)

    except Exception as e:
        print(e)

        raise Exception("Error while posting sheet!")


def post_sheet_custom(id, sheet_name, credentials, df,row,col,clear):
    try:
        client = gspread.authorize(credentials)
        sheet = client.open_by_key(id)
        worksheet = sheet.worksheet(sheet_name)
        if clear:
            worksheet.clear()
        set_with_dataframe(worksheet, df, row=row, col=col, include_column_header=True)
        
    except Exception as e:
        print(e)
        raise Exception("Error while posting custom sheet!")


def next_available_row(worksheet):
    str_list = list(filter(None, worksheet.col_values(1)))
    return (len(str_list) + 1)



def post_sheet_custom_last_row(id, sheet_name, credentials, df, col):
    try:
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
    except Exception as e:
        print(e)
        raise Exception("Error while posting custom sheet!")



def post_sheet_custom_date(id, sheet_name, credentials, df, row, col, clear):
    try:
        client = gspread.authorize(credentials)
        sheet = client.open_by_key(id)
        worksheet = sheet.worksheet(sheet_name)
        if clear:
            worksheet.clear()
        set_with_dataframe(
            worksheet, df, row=row, col=col, include_column_header=False
        )
    except Exception as e:
        print(e)

        raise Exception("Error while posting custom sheet!")


####################################################################################################################
# Helper functions
####################################################################################################################

## READ DATA



def read_from_gsheet(tab_name):

    # Define the corresponding tab
    worksheet = spreadsheet.worksheet(tab_name)

    # Get the data and store it as a DataFrame
    sheet_data = worksheet.get_all_values()
    df = pd.DataFrame(sheet_data[1:], columns=sheet_data[0])

    return df


def read_query_dwh(query_string, file_sql=None):
    try:
        # Define credentials to connect to DWH
        conn = psycopg2.connect(database=os.environ['DWH_DATABASE'],
                                user=os.environ['DWH_USER'],
                                password=os.environ['DWH_PASSWORD'],
                                host=os.environ['DWH_HOST'],
                                port=os.environ['DWH_PORT'])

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
        conn = pymysql.connect(host=os.environ['LIVEDB_HOST'],
                               port=int(os.environ['LIVEDB_PORT']),
                               user=os.environ['LIVEDB_USER'],
                               password=os.environ['LIVEDB_PASSWORD'],
                               database=os.environ['LIVEDB_DATABASE'])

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
        raise Exception("Error getting query from", database, "!")

    # Check if the dataframe is empty
    if not allow_empty:
        # Assert dataframe returned is not null
        assert df.shape[0] > 0, 'The returned DataFrame is empty'

    return df


## DELETE DATA

def clean_gsheet(tab_name, columns, row_new_data):
    try:

        worksheet = spreadsheet.worksheet(tab_name)

        # Create an auxiliary dataframe (full of NaN's) to clean the worksheet
        last_row = len(worksheet.col_values(1))
        df_empty = pd.DataFrame(np.nan, index=range(1, last_row + 1), columns=range(1, columns + 1))

        # Clean cells
        if row_new_data == 'End':
            pass  # If the new data will be appended at the end, we do not need to clear anything

        if row_new_data == 'First_row':
            first_row_available = 1
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available)

        elif row_new_data == 'Second_row':
            first_row_available = 2
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available)

        elif row_new_data == 'Third_row':
            first_row_available = 3
            gspread_dataframe.set_with_dataframe(worksheet, df_empty, row=first_row_available)

        if row_new_data != 'End':
            print("Tab {} cleaned".format(tab_name))

    except Exception as e:
        raise Exception("Spreadsheet not cleaned!")


## SEND DATA



def send_to_gsheet(df, tab_name, row_new_data='End'):
    try:

       # Define the corresponding tab
        worksheet = spreadsheet.worksheet(tab_name)

        # Specify the row where the DataFrame should be sent
        if row_new_data == 'End':
            first_row_available = len(worksheet.col_values(1)) + 1
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available, include_column_header=False)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        elif row_new_data == 'First_row':
            gspread_dataframe.set_with_dataframe(worksheet, df)
            print('Data sent to first row of sheet "{}"'.format(tab_name))

        elif row_new_data == 'Second_row':
            first_row_available = 2
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        elif row_new_data == 'Third_row':
            first_row_available = 3
            gspread_dataframe.set_with_dataframe(worksheet, df, row=first_row_available)
            print('Data sent to row #{}'.format(first_row_available), 'of tab {}'.format(tab_name))

        else:
            raise Exception("Define in which row you want the new data to be stored!")

    except Exception as e:
        raise Exception("Spreadsheet not sent to GSheets!")


## MOFIDY DATA


def update_gsheet(tab_id, df, row_data='First_row'):
    try:
        # Define number of columns to be removed
        n_columns = df.shape[1]

        # Clean spreadsheet
        clean_gsheet(tab_name=tab_id,
                     columns=n_columns,
                     row_new_data=row_data)

        # Send DataFrame to spreadsheet
        send_to_gsheet(df,
                       tab_name=tab_id,
                       row_new_data=row_data)

    except Exception as e:
        raise Exception("Spreadsheet with tab", tab_id, "not updated!")
    else:
        print("Tab", tab_id, "updated")



##############################
## Main's helper function

def update_tab(path_to_queries, sql_file, position, sheet_tab, database):
    try:
        df_raw = get_query(path_to_queries, sql_file, database=database)
        update_gsheet(sheet_tab, df_raw, position)

    except Exception as e:
        raise Exception("Something went wrong for query {}".format(sql_file))
    
