import psycopg2
import pymysql
import pandas as pd

########################################################################################################################################
# Create function query DWH
########################################################################################################################################

def get_query_redshift(credentials, query_name):
    try:

        cnx = psycopg2.connect(
                       dbname=credentials['DWH_DATABASE'],
                       host=credentials['DWH_HOST'],
                       port=credentials['DWH_PORT'],
                       user=credentials['DWH_USER'],
                       password=credentials['DWH_PASSWORD'])
        cursor = cnx.cursor()
        df_temp = pd.read_sql_query(query_name,cnx)
        cnx.close()
        cursor.close()

    except Exception as e:
        raise Exception("error in: " + query_name)
        #send_slack_notification("<!here> Error in query_data function", ":alert:")
        raise Exception("Error in query function!")
    return df_temp
########################################################################################################################################
# Create function query techopsdb
########################################################################################################################################

def get_query_mysql(credentials, query):

    try:

        # Open database connection
        db = pymysql.connect(host=credentials['host'],
                             port=int(credentials['port']),
                             user=credentials['username'],
                             password=credentials['password'],
                             database=credentials['dbname'])

        # prepare a cursor object using cursor() method
        cursor = db.cursor()

        # Get query to df
        df = pd.read_sql(query, db)

        # execute SQL query using execute() method.
        cursor.close

        # disconnect from server
        db.close()

    except Exception as e:
        raise Exception("error in: " + query)
        #send_slack_notification("<!here>  Error in get_query_mysql function", ":alert:")
        raise Exception("Error in get_query_mysql function!")
    return df

